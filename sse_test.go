package ssefanout

import (
	"context"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// user stands in for the key of a socket: it only has to be comparable and printable.
type user string

func (s user) String() string { return string(s) }

func parseUser(text string) (user, error) { return user(text), nil }

// recorder is a response: it keeps what a socket writes into it.
type recorder struct {
	mu   sync.Mutex
	data []byte
}

func (r *recorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.data = append(r.data, p...)
	return len(p), nil
}

func (r *recorder) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return string(r.data)
}

// body is what the response carries besides the heartbeats, which can land between any two writes.
func (r *recorder) body() string {
	return strings.ReplaceAll(r.String(), string(heartbeat), "")
}

// errWriter is a response whose client is gone: nothing can be written into it.
type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

// failAfter is a response that takes n writes and then reports the client gone.
type failAfter struct {
	recorder
	n int
}

func (f *failAfter) Write(p []byte) (int, error) {
	if f.n <= 0 {
		return 0, io.ErrClosedPipe
	}
	f.n--
	return f.recorder.Write(p)
}

// flushWriter is a response that can flush, like the one net/http hands a handler.
type flushWriter struct {
	recorder
	flushed atomic.Int64
}

func (f *flushWriter) Flush() { f.flushed.Add(1) }

// pod is one process: its own Redis connection, its own events, and the sockets it holds.
type pod struct {
	config     Config
	connection *RedisPubSub
	owner      OwnerRedis
	rdb        *redis.Client

	ctx     context.Context
	cancel  context.CancelFunc
	sockets []*Socket[user]
}

func newPod(t testing.TB, name, namespace string, config Config) *pod {
	t.Helper()
	if testing.Short() {
		t.Skip("network; redis;")
	}

	u := os.Getenv("REDIS_URL")
	if u == "" {
		u = "redis://localhost:6379"
	}
	options, err := redis.ParseURL(u)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(options)

	config.Pod = name
	config.Channel = namespace
	config = config.WithDefaults()

	ctx, cancel := context.WithCancel(context.Background())
	p := &pod{
		config: config,
		owner:  OwnerRedis{Config: config, DB: rdb},
		rdb:    rdb,
		ctx:    ctx,
		cancel: cancel,
	}

	connection := NewRedisPubSub(rdb)
	if err := connection.Start(ctx); err != nil {
		t.Fatal(err)
	}
	p.connection = connection

	// the sockets end first, then the client goes: nothing is still using it
	t.Cleanup(func() {
		cancel()
		for _, socket := range p.sockets {
			<-socket.Done()
		}
		_ = rdb.Close()
	})
	return p
}

// newNamespace is the channel namespace two processes of one test share.
func newNamespace(_ testing.TB) string {
	return "test:sse:" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// eventHub is one event of this process, followed.
func eventHub[T any](t testing.TB, p *pod, name string) *Hub[user, T] {
	t.Helper()

	hub := NewHub[user, T](p.config.WithEvent(name), p.connection, p.owner, parseUser)
	if err := hub.Start(p.ctx); err != nil {
		t.Fatal(err)
	}
	return hub
}

// socketOf is one client of this process: a response, the user it holds, and the events it carries.
func socketOf(t testing.TB, p *pod, who user, out io.Writer, hubs ...*Hub[user, string]) *Socket[user] {
	t.Helper()

	socket := NewSocket(p.config, p.connection, p.owner, who, out)
	for _, hub := range hubs {
		hub.Join(who, socket)
	}
	if err := socket.Subscribe(p.ctx); err != nil {
		t.Fatal(err)
	}
	p.sockets = append(p.sockets, socket)
	return socket
}

// broker is a raw Redis subscriber: it sees what actually crosses the wire.
func (p *pod) broker(t *testing.T, channels ...string) *redis.PubSub {
	t.Helper()

	broker := p.rdb.Subscribe(t.Context(), channels...)
	t.Cleanup(func() { _ = broker.Close() })
	if _, err := broker.Receive(t.Context()); err != nil {
		t.Fatal(err)
	}
	return broker
}

func waitFor(t *testing.T, r *recorder, want string) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if got := r.body(); got == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("got %q, want %q", r.body(), want)
}

func assertQuiet(t *testing.T, broker *redis.PubSub) {
	t.Helper()

	select {
	case m := <-broker.Channel():
		t.Error("something crossed the wire", m.Channel, string(m.Payload))
	case <-time.After(300 * time.Millisecond):
	}
}

func assertEnds(t *testing.T, s *Socket[user]) {
	t.Helper()

	select {
	case <-s.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the socket did not end")
	}
}

func assertAlive(t *testing.T, s *Socket[user]) {
	t.Helper()

	select {
	case <-s.Done():
		t.Fatal("the socket ended")
	case <-time.After(300 * time.Millisecond):
	}
}

// The socket of this process is written directly, and the copy still goes through the user's
// channel for the other processes.
func TestPublishReachesTheLocalSocket(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	out := &recorder{}
	sock := socketOf(t, p, "alice", out, messages)

	broker := p.broker(t, p.config.keyUserChannel("alice"))

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, out, "event: message\ndata: \"hello\"\n\n")

	select {
	case m := <-broker.Channel():
		if m.Channel != p.config.keyUserChannel("alice") {
			t.Error("the event went to", m.Channel)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the event did not cross the wire")
	}
	assertAlive(t, sock)
}

// The local socket is written once: the direct write and the copy from Redis are the same
// delivery, so the second one is skipped. Real Redis and its Pub/Sub carry the copy.
func TestPublishOverRedisWritesTheLocalSocketOnce(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	const frame = "event: message\ndata: \"hello\"\n\n"

	messages := eventHub[string](t, p, "message")
	out := &recorder{}
	socketOf(t, p, "alice", out, messages)
	broker := p.broker(t, p.config.keyUserChannel("alice"))

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	// the copy crossed the wire, so the socket had the chance to write it a second time
	select {
	case <-broker.Channel():
	case <-time.After(3 * time.Second):
		t.Fatal("the event did not cross the wire")
	}

	waitFor(t, out, frame)
	time.Sleep(300 * time.Millisecond)
	if got := out.body(); got != frame {
		t.Errorf("wrote %q, want exactly one frame", got)
	}
}

// Another process republishes the same envelope through Redis: the socket that already wrote its
// id does not write it a second time, whichever process it came from.
func TestPublishSkipsTheSameEnvelopeFromAnotherProcess(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	const frame = "event: message\ndata: \"hello\"\n\n"

	messages := eventHub[string](t, p, "message")
	out := &recorder{}
	socketOf(t, p, "alice", out, messages)
	broker := p.broker(t, p.config.keyUserChannel("alice"))

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	var envelope string
	select {
	case m := <-broker.Channel():
		envelope = m.Payload
	case <-time.After(3 * time.Second):
		t.Fatal("the envelope did not cross the wire")
	}
	waitFor(t, out, frame)

	// the other process sends the same envelope again, with the same id
	if err := p.rdb.Publish(ctx, p.config.keyUserChannel("alice"), envelope).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if got := out.body(); got != frame {
		t.Errorf("wrote %q, want one frame", got)
	}
}

// Another process holds the socket: the event goes to that user's channel, where only the holder
// listens, and the event channel stays quiet.
func TestPublishRoutesToTheOwningProcess(t *testing.T) {
	namespace := newNamespace(t)
	holder := newPod(t, "pod-a", namespace, Config{TTL: time.Minute, Renew: time.Second})
	publisher := newPod(t, "pod-b", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	out := &recorder{}
	socketOf(t, holder, "alice", out, eventHub[string](t, holder, "message"))
	messages := eventHub[string](t, publisher, "message")

	quiet := publisher.broker(t, publisher.config.WithEvent("message").eventChannel())

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, out, "event: message\ndata: \"hello\"\n\n")
	assertQuiet(t, quiet)
}

// Publishing does not consult the claim: a socket receives the user's events even when the old
// single-socket ownership record is gone.
func TestPublishDoesNotNeedTheClaim(t *testing.T) {
	namespace := newNamespace(t)
	holder := newPod(t, "pod-a", namespace, Config{TTL: time.Minute, Renew: time.Second})
	publisher := newPod(t, "pod-b", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	out := &recorder{}
	socketOf(t, holder, "alice", out, eventHub[string](t, holder, "message"))
	messages := eventHub[string](t, publisher, "message")

	if err := holder.rdb.Del(ctx, holder.owner.Key("alice")).Err(); err != nil {
		t.Fatal(err)
	}

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, out, "event: message\ndata: \"hello\"\n\n")
}

// Every connection of a user on one process receives the event, not just one of them.
func TestPublishReachesEverySocketOfAUserOnOneProcess(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	firstOut, secondOut := &recorder{}, &recorder{}
	first := socketOf(t, p, "alice", firstOut, messages)
	second := socketOf(t, p, "alice", secondOut, messages)

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	frame := "event: message\ndata: \"hello\"\n\n"
	waitFor(t, firstOut, frame)
	waitFor(t, secondOut, frame)
	assertAlive(t, first)
	assertAlive(t, second)
}

// One call, two users on different processes: both receive the event over Redis.
func TestPublishReachesUsersOnDifferentProcesses(t *testing.T) {
	namespace := newNamespace(t)
	here := newPod(t, "pod-a", namespace, Config{TTL: time.Minute, Renew: time.Second})
	there := newPod(t, "pod-b", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, here, "message")
	hereOut := &recorder{}
	socketOf(t, here, "alice", hereOut, messages)

	thereOut := &recorder{}
	socketOf(t, there, "bob", thereOut, eventHub[string](t, there, "message"))

	if err := messages.Publish(ctx, []user{"alice", "bob"}, "hello"); err != nil {
		t.Fatal(err)
	}

	frame := "event: message\ndata: \"hello\"\n\n"
	waitFor(t, hereOut, frame)
	waitFor(t, thereOut, frame)
}

// One user, two processes: every socket gets the event exactly once. This is the case a web tab
// and a phone create, and neither connection may take the other one down.
func TestPublishReachesEverySocketOfAUserAcrossProcesses(t *testing.T) {
	namespace := newNamespace(t)
	first := newPod(t, "pod-a", namespace, Config{TTL: time.Minute, Renew: time.Second})
	second := newPod(t, "pod-b", namespace, Config{TTL: time.Minute, Renew: time.Second})
	publisher := newPod(t, "pod-c", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	firstOut, secondOut := &recorder{}, &recorder{}
	firstSocket := socketOf(t, first, "alice", firstOut, eventHub[string](t, first, "message"))
	secondSocket := socketOf(t, second, "alice", secondOut, eventHub[string](t, second, "message"))
	messages := eventHub[string](t, publisher, "message")

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	frame := "event: message\ndata: \"hello\"\n\n"
	waitFor(t, firstOut, frame)
	waitFor(t, secondOut, frame)
	time.Sleep(300 * time.Millisecond)
	if firstOut.body() != frame || secondOut.body() != frame {
		t.Errorf("got %q and %q, want one frame each", firstOut.body(), secondOut.body())
	}
	assertAlive(t, firstSocket)
	assertAlive(t, secondSocket)
}

// A second connection for the same user does not displace the first one.
func TestSubscribingAgainKeepsTheFirstSocket(t *testing.T) {
	namespace := newNamespace(t)
	first := newPod(t, "pod-a", namespace, Config{TTL: time.Minute, Renew: time.Second})
	second := newPod(t, "pod-b", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	firstOut := &recorder{}
	firstSocket := socketOf(t, first, "alice", firstOut, eventHub[string](t, first, "message"))

	secondOut := &recorder{}
	secondSocket := socketOf(t, second, "alice", secondOut, eventHub[string](t, second, "message"))

	assertAlive(t, firstSocket)
	assertAlive(t, secondSocket)

	messages := eventHub[string](t, second, "message")
	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	frame := "event: message\ndata: \"hello\"\n\n"
	waitFor(t, firstOut, frame)
	waitFor(t, secondOut, frame)
}

// Both sockets carry every event of the user, not just the event whose channel was published last.
func TestEveryEventOfAUserReachesEverySocket(t *testing.T) {
	namespace := newNamespace(t)
	first := newPod(t, "pod-a", namespace, Config{TTL: time.Minute, Renew: time.Second})
	second := newPod(t, "pod-b", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, first, "message")
	tasks := eventHub[string](t, first, "task")
	firstOut, secondOut := &recorder{}, &recorder{}
	firstSocket := socketOf(t, first, "alice", firstOut, messages, tasks)
	secondSocket := socketOf(t, second, "alice", secondOut, eventHub[string](t, second, "message"), eventHub[string](t, second, "task"))

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	if err := tasks.Publish(ctx, []user{"alice"}, "work"); err != nil {
		t.Fatal(err)
	}

	messageFrame := "event: message\ndata: \"hello\"\n\n"
	taskFrame := "event: task\ndata: \"work\"\n\n"
	waitFor(t, firstOut, messageFrame+taskFrame)
	waitFor(t, secondOut, messageFrame+taskFrame)
	assertAlive(t, firstSocket)
	assertAlive(t, secondSocket)
}

// The response stays silent until the first frame or beat reaches it, and a proxy in front of it
// reads that silence as an origin that never answered: the first beat leaves before the first tick.
func TestSocketBeatsBeforeTheFirstTick(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Heartbeat: time.Hour})

	out := &recorder{}
	socketOf(t, p, "alice", out, eventHub[string](t, p, "message"))

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && !strings.Contains(out.String(), string(heartbeat)) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := strings.Count(out.String(), string(heartbeat)); got != 1 {
		t.Error("got", got, "heartbeats before the first tick, want one")
	}
}

// A response carries nothing until a frame or a beat reaches it, and a proxy in front of it reads
// that silence as an origin that never answered, so the first beat goes out at once and the rest
// keep coming on the heartbeat's own schedule rather than the claim's.
func TestSocketWritesTheHeartbeat(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Heartbeat: 50 * time.Millisecond})

	out := &recorder{}
	socketOf(t, p, "alice", out, eventHub[string](t, p, "message"))

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && strings.Count(out.String(), string(heartbeat)) < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := strings.Count(out.String(), string(heartbeat)); got < 2 {
		t.Error("got", got, "heartbeats, want one at once and one on the tick")
	}
}

// ownerThatPanics is an old single-socket owner that must never be consulted again.
type ownerThatPanics struct{}

func (ownerThatPanics) Claim(context.Context, string, SocketID) (SocketClaim, error) {
	panic("the socket claimed the user")
}

func (ownerThatPanics) Refresh(context.Context, string, SocketID) (bool, error) {
	panic("the socket refreshed a claim")
}

func (ownerThatPanics) Release(context.Context, string, SocketID) error {
	panic("the socket released a claim")
}

// A socket follows the user channel and never claims the user, so the ownership API is untouched.
func TestSocketDoesNotClaimTheUser(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: 200 * time.Millisecond, Heartbeat: time.Hour})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	out := &recorder{}
	sock := NewSocket(p.config, p.connection, ownerThatPanics{}, user("alice"), out)
	messages.Join(user("alice"), sock)
	if err := sock.Subscribe(p.ctx); err != nil {
		t.Fatal(err)
	}
	p.sockets = append(p.sockets, sock)

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, out, "event: message\ndata: \"hello\"\n\n")
	assertAlive(t, sock)
}

// An ownership record left by an older process is not a reason to stop the stream.
func TestAStaleClaimDoesNotEndTheSocket(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: 50 * time.Millisecond})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	out := &recorder{}
	sock := socketOf(t, p, "alice", out, messages)

	if _, err := p.owner.Claim(ctx, "alice", NewSocketID()); err != nil {
		t.Fatal(err)
	}

	assertAlive(t, sock)
	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, out, "event: message\ndata: \"hello\"\n\n")
	assertAlive(t, sock)
}

// Closing one connection of a user leaves the other connection receiving.
func TestOneSocketEndingKeepsTheOther(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")

	firstCtx, firstCancel := context.WithCancel(p.ctx)
	first := NewSocket(p.config, p.connection, p.owner, user("alice"), &recorder{})
	messages.Join(user("alice"), first)
	if err := first.Subscribe(firstCtx); err != nil {
		t.Fatal(err)
	}
	p.sockets = append(p.sockets, first)

	secondOut := &recorder{}
	second := socketOf(t, p, "alice", secondOut, messages)

	firstCancel()
	assertEnds(t, first)
	assertAlive(t, second)

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, secondOut, "event: message\ndata: \"hello\"\n\n")
}

// The client went away without closing the stream: the first write fails and the socket ends by
// itself, so the next connection does not have to wait for anything.
func TestSocketEndsWhenTheClientIsGone(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: 50 * time.Millisecond})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	sock := socketOf(t, p, "alice", errWriter{}, messages)

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	assertEnds(t, sock)
}

func TestSocketDropsFramesWhenTheClientStalls(t *testing.T) {
	socket := &Socket[user]{frames: make(chan frame, 1), done: make(chan struct{})}
	encode := func(io.Writer) error { return nil }

	if err := socket.write(0, "message", encode); err != nil {
		t.Fatal(err)
	}
	if err := socket.write(0, "message", encode); err != nil {
		t.Error("a full queue returned an error", err)
	}
	if len(socket.frames) != 1 {
		t.Error("the queue holds", len(socket.frames), "frames, want 1")
	}

	close(socket.done)
	if err := socket.write(0, "message", encode); err != nil {
		t.Error("writing to an ended socket returned an error", err)
	}
}

// The user channel carries every event of a user, so an envelope for one this socket does not
// carry is dropped rather than streamed.
func TestSocketDropsAnEventItDoesNotCarry(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	out := &recorder{}
	sock := socketOf(t, p, "alice", out, eventHub[string](t, p, "message"))

	receipt := p.config.WithEvent("receipt")
	if err := p.connection.Publish(ctx, receipt.keyUserChannel("alice"), Envelope{User: "alice", Event: "receipt"}); err != nil {
		t.Fatal(err)
	}

	time.Sleep(300 * time.Millisecond)
	if got := out.body(); got != "" {
		t.Error("the response got an event the socket does not carry", got)
	}
	assertAlive(t, sock)
}

// An envelope that cannot be decoded is dropped by the event channel, and the process keeps
// serving: the good event published after it still arrives.
func TestHubDropsAnEnvelopeItCannotDecode(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	out := &recorder{}
	sock := socketOf(t, p, "alice", out, messages)

	broken := `{"user":"alice","event":"message","payload":{"a":1}}`
	if err := p.rdb.Publish(ctx, p.config.WithEvent("message").eventChannel(), broken).Err(); err != nil {
		t.Fatal(err)
	}
	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	waitFor(t, out, "event: message\ndata: \"hello\"\n\n")
	assertAlive(t, sock)
}

func TestSocketDropsAPayloadItCannotDecode(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	out := &recorder{}
	sock := socketOf(t, p, "alice", out, eventHub[string](t, p, "message"))

	broken := `{"user":"alice","event":"message","payload":{"a":1}}`
	if err := p.rdb.Publish(ctx, p.config.keyUserChannel("alice"), broken).Err(); err != nil {
		t.Fatal(err)
	}

	time.Sleep(300 * time.Millisecond)
	if got := out.body(); got != "" {
		t.Error("the response got an event that cannot be decoded", got)
	}
	assertAlive(t, sock)
}

// The response stops taking writes part way through a frame: whether the value or the trailing
// separator is the write that fails, the socket ends and stops holding the user. Both responses
// spend their first write on the heartbeat that opens the stream.
func TestSocketEndsWhenTheResponseStopsAcceptingWrites(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	alice := socketOf(t, p, "alice", &failAfter{n: 2}, messages)
	bob := socketOf(t, p, "bob", &failAfter{n: 3}, messages)

	if err := messages.Publish(ctx, []user{"alice", "bob"}, "hello"); err != nil {
		t.Fatal(err)
	}

	assertEnds(t, alice)
	assertEnds(t, bob)
}

func TestSocketEndsWhenTheHeartbeatCannotBeWritten(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: 50 * time.Millisecond})

	sock := socketOf(t, p, "alice", errWriter{}, eventHub[string](t, p, "message"))

	assertEnds(t, sock)
}

func TestSocketFlushesWhenTheResponseCan(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{TTL: time.Minute, Renew: 50 * time.Millisecond})
	ctx := t.Context()

	messages := eventHub[string](t, p, "message")
	out := &flushWriter{}
	socketOf(t, p, "alice", out, messages)

	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	waitFor(t, &out.recorder, "event: message\ndata: \"hello\"\n\n")

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(out.recorder.String(), ": heartbeat\n\n") {
		time.Sleep(10 * time.Millisecond)
	}
	if got := out.flushed.Load(); got < 2 {
		t.Error("got", got, "flushes, want the frame and the heartbeat")
	}
}

func TestConfigDefaults(t *testing.T) {
	config := Config{}.WithDefaults()
	if config.Channel != "sse" || config.TTL != time.Minute || config.Renew != 20*time.Second || config.Heartbeat != 5*time.Second {
		t.Error("got", config, "want the defaults")
	}
	if got := config.eventChannel(); got != "sse" {
		t.Error("got", got, "want the namespace when no event is set")
	}
}

func TestSocketIDUnmarshalTextRejectsGarbage(t *testing.T) {
	var id SocketID
	if err := id.UnmarshalText([]byte("not hex")); err == nil {
		t.Error("garbage was accepted as a socket id")
	}
}

// A client that connects again while the first stream is still open, both on the same process:
// neither connection takes the other one down, and both receive the user's events.
func TestTwoSocketsOfOneUserOnOnePodBothReceive(t *testing.T) {
	namespace := newNamespace(t)
	holder := newPod(t, "pod-a", namespace, Config{TTL: time.Minute, Renew: time.Second})
	publisher := newPod(t, "pod-b", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	messages := eventHub[string](t, holder, "message")
	firstOut, secondOut := &recorder{}, &recorder{}
	first := socketOf(t, holder, "alice", firstOut, messages)
	second := socketOf(t, holder, "alice", secondOut, messages)

	assertAlive(t, first)
	assertAlive(t, second)

	published := eventHub[string](t, publisher, "message")
	if err := published.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	frame := "event: message\ndata: \"hello\"\n\n"
	waitFor(t, firstOut, frame)
	waitFor(t, secondOut, frame)
}

// An ownership record left by a process that is gone does not block a new connection: the new
// socket follows the user channel and starts receiving at once.
func TestANewSocketStartsWithAnOldClaimPresent(t *testing.T) {
	namespace := newNamespace(t)
	dead := newPod(t, "pod-dead", namespace, Config{TTL: time.Minute, Renew: time.Second})
	live := newPod(t, "pod-live", namespace, Config{TTL: time.Minute, Renew: time.Second})
	ctx := t.Context()

	if _, err := dead.owner.Claim(ctx, "alice", NewSocketID()); err != nil {
		t.Fatal(err)
	}

	out := &recorder{}
	sock := socketOf(t, live, "alice", out, eventHub[string](t, live, "message"))

	claim, err := live.owner.Get(ctx, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if claim.Pod != "pod-dead" {
		t.Error("the socket touched the old claim, got", claim.Pod)
	}

	messages := eventHub[string](t, dead, "message")
	if err := messages.Publish(ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	waitFor(t, out, "event: message\ndata: \"hello\"\n\n")
	assertAlive(t, sock)
}
