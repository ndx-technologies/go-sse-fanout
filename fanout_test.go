package ssefanout

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// failing is a socket whose write always fails.
type failing struct{}

func (failing) Write(string) error { return errors.New("no such client") }

// collector is a socket standing in for a response.
type collector struct {
	mu     sync.Mutex
	values []string
}

func (c *collector) Write(value string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values = append(c.values, value)
	return nil
}

func (c *collector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.values)
}

func TestFanoutPublishTo(t *testing.T) {
	fanout := NewFanout[string, user]()
	alice, bob := &collector{}, &collector{}

	fanout.Subscribe(user("alice"), alice)
	fanout.Subscribe(user("alice"), bob)
	fanout.PublishTo(user("alice"), "hello")

	if alice.count() != 1 || bob.count() != 1 {
		t.Error("got", alice.count(), bob.count(), "want 1, 1")
	}
}

func TestFanoutPublishToKeepsGoingWhenASinkFails(t *testing.T) {
	fanout := NewFanout[string, user]()
	good := &collector{}
	fanout.Subscribe(user("alice"), failing{})
	fanout.Subscribe(user("alice"), good)

	fanout.PublishTo(user("alice"), "hello")

	if good.count() != 1 {
		t.Error("the sink that works got", good.count(), "values, want 1")
	}
}

func TestFanoutKeepsUsersApart(t *testing.T) {
	fanout := NewFanout[string, user]()
	alice, bob := &collector{}, &collector{}

	fanout.Subscribe(user("alice"), alice)
	fanout.Subscribe(user("bob"), bob)
	fanout.PublishTo(user("alice"), "hello")

	if bob.count() != 0 {
		t.Error("another user's socket received the event")
	}
}

func TestFanoutUnSubscribeKeepsTheOtherSockets(t *testing.T) {
	fanout := NewFanout[string, user]()
	first, second := &collector{}, &collector{}

	fanout.Subscribe(user("alice"), first)
	fanout.Subscribe(user("alice"), second)
	fanout.UnSubscribe(user("alice"), first)
	fanout.PublishTo(user("alice"), "hello")

	if first.count() != 0 || second.count() != 1 {
		t.Error("got", first.count(), second.count(), "want 0, 1")
	}
	if !fanout.IsHolder(user("alice")) {
		t.Error("the user was dropped while a socket still held it")
	}
}

func TestFanoutIsHolder(t *testing.T) {
	fanout := NewFanout[string, user]()
	sink := &collector{}

	if fanout.IsHolder(user("alice")) {
		t.Error("a user nobody holds")
	}
	fanout.Subscribe(user("alice"), sink)
	if !fanout.IsHolder(user("alice")) {
		t.Error("a user this process holds")
	}
	fanout.UnSubscribe(user("alice"), sink)
	if fanout.IsHolder(user("alice")) {
		t.Error("a user whose socket went away")
	}
}

func TestFanoutConcurrent(t *testing.T) {
	fanout := NewFanout[string, user]()
	var wg sync.WaitGroup

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			sink := &collector{}
			for range 100 {
				fanout.Subscribe(user("alice"), sink)
				fanout.IsHolder(user("alice"))
				fanout.PublishTo(user("alice"), "hello")
				fanout.UnSubscribe(user("alice"), sink)
			}
		}()
	}
	wg.Wait()
}

// fakePubSub is the transport in memory: Listen hands a socket a channel, and Publish either
// echoes the envelope back to every listener or only records it, so a test can tell a local write
// from one that crossed the wire.
type fakePubSub struct {
	mu        sync.Mutex
	echo      bool
	channels  map[string][]chan Envelope
	published []Envelope
}

func newFakePubSub(echo bool) *fakePubSub {
	return &fakePubSub{echo: echo, channels: make(map[string][]chan Envelope)}
}

func (f *fakePubSub) Publish(_ context.Context, channel string, envelope Envelope) error {
	f.mu.Lock()
	f.published = append(f.published, envelope)
	listeners := append([]chan Envelope(nil), f.channels[channel]...)
	echo := f.echo
	f.mu.Unlock()

	if !echo {
		return nil
	}
	for _, listen := range listeners {
		select {
		case listen <- envelope:
		default:
		}
	}
	return nil
}

func (f *fakePubSub) Listen(_ context.Context, channel string) (<-chan Envelope, error) {
	listen := make(chan Envelope, 8)

	f.mu.Lock()
	f.channels[channel] = append(f.channels[channel], listen)
	f.mu.Unlock()

	return listen, nil
}

func (f *fakePubSub) Unlisten(_ context.Context, channel string, listen <-chan Envelope) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	listeners := f.channels[channel]
	for i, ch := range listeners {
		if ch == listen {
			f.channels[channel] = append(listeners[:i], listeners[i+1:]...)
			break
		}
	}
	if len(f.channels[channel]) == 0 {
		delete(f.channels, channel)
	}
	return nil
}

func (f *fakePubSub) echoEnvelope(channel string, envelope Envelope) {
	f.mu.Lock()
	listeners := append([]chan Envelope(nil), f.channels[channel]...)
	f.mu.Unlock()

	for _, listen := range listeners {
		listen <- envelope
	}
}

func (f *fakePubSub) all() []Envelope {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Envelope(nil), f.published...)
}

type fakePod struct {
	t       *testing.T
	config  Config
	pubsub  *fakePubSub
	hub     *Hub[user, string]
	ctx     context.Context
	cancel  context.CancelFunc
	sockets []*Socket[user]
}

func newFakePod(t *testing.T, echo bool) *fakePod {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	config := Config{Channel: "test", Pod: "pod-a", Heartbeat: time.Hour}.WithDefaults()
	pubsub := newFakePubSub(echo)

	p := &fakePod{
		t:      t,
		config: config,
		pubsub: pubsub,
		hub:    NewHub[user, string](config.WithEvent("message"), pubsub, nil, parseUser),
		ctx:    ctx,
		cancel: cancel,
	}
	t.Cleanup(func() {
		cancel()
		for _, socket := range p.sockets {
			select {
			case <-socket.Done():
			case <-time.After(time.Second):
				t.Error("the socket did not end")
			}
		}
	})
	return p
}

func (p *fakePod) socket(who user, out io.Writer) *Socket[user] {
	p.t.Helper()

	socket := NewSocket(p.config, p.pubsub, nil, who, out)
	p.hub.Join(who, socket)
	if err := socket.Subscribe(p.ctx); err != nil {
		p.t.Fatal(err)
	}
	p.sockets = append(p.sockets, socket)
	return socket
}

const helloFrame = "event: message\ndata: \"hello\"\n\n"

// The pod that publishes also holds the socket: the frame is written without waiting for the
// broker, and the envelope still goes out for the other pods.
func TestPublishWritesTheLocalSocketWithoutTheBroker(t *testing.T) {
	p := newFakePod(t, false)
	out := &recorder{}
	p.socket("alice", out)

	if err := p.hub.Publish(p.ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	waitFor(t, out, helloFrame)
	if got := p.pubsub.all(); len(got) != 1 || got[0].ID.isZero() {
		t.Errorf("published %+v, want one envelope with an id", got)
	}
}

// The broker echoes the envelope back to the same pod: the socket writes it once.
func TestPublishWritesOnceWhenTheBrokerEchoes(t *testing.T) {
	p := newFakePod(t, true)
	out := &recorder{}
	p.socket("alice", out)

	if err := p.hub.Publish(p.ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	waitFor(t, out, helloFrame)
	time.Sleep(200 * time.Millisecond)
	if got := out.body(); got != helloFrame {
		t.Errorf("wrote %q, want one frame", got)
	}
}

// Every socket of the user on this pod writes once, including when they are two.
func TestPublishWritesOnceToEveryLocalSocket(t *testing.T) {
	p := newFakePod(t, true)
	firstOut, secondOut := &recorder{}, &recorder{}
	p.socket("alice", firstOut)
	p.socket("alice", secondOut)

	if err := p.hub.Publish(p.ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	waitFor(t, firstOut, helloFrame)
	waitFor(t, secondOut, helloFrame)
	time.Sleep(200 * time.Millisecond)
	for name, out := range map[string]*recorder{"first": firstOut, "second": secondOut} {
		if got := out.body(); got != helloFrame {
			t.Errorf("the %s socket wrote %q, want one frame", name, got)
		}
	}
}

// Every envelope gets an identity, even when this process holds no socket for its user.
func TestPublishWithoutLocalSocketsStillHasID(t *testing.T) {
	p := newFakePod(t, false)

	if err := p.hub.Publish(p.ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}

	if got := p.pubsub.all(); len(got) != 1 || got[0].ID.isZero() {
		t.Errorf("published %+v, want one envelope with an id", got)
	}
}

// A socket that joins after the local write was made still gets the echo: it never saw the local
// write, so the id in the envelope must not suppress the copy.
func TestSocketJoiningAfterTheLocalWriteGetsTheEcho(t *testing.T) {
	p := newFakePod(t, false)
	firstOut := &recorder{}
	p.socket("alice", firstOut)

	if err := p.hub.Publish(p.ctx, []user{"alice"}, "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, firstOut, helloFrame)

	secondOut := &recorder{}
	p.socket("alice", secondOut)

	p.pubsub.echoEnvelope(p.config.keyUserChannel("alice"), p.pubsub.all()[0])

	waitFor(t, secondOut, helloFrame)
	time.Sleep(100 * time.Millisecond)
	if got := firstOut.body(); got != helloFrame {
		t.Errorf("the first socket wrote %q, want one frame", got)
	}
	if got := secondOut.body(); got != helloFrame {
		t.Errorf("the second socket wrote %q, want one frame", got)
	}
}

// A remote envelope carries an identity too, and a socket that has not written it still writes the
// value.
func TestPublishDeliversRemoteEnvelope(t *testing.T) {
	p := newFakePod(t, false)
	out := &recorder{}
	p.socket("alice", out)

	if err := p.hub.Publish(p.ctx, []user{"alice"}, "local"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, out, "event: message\ndata: \"local\"\n\n")

	p.pubsub.echoEnvelope(p.config.keyUserChannel("alice"), Envelope{
		ID:      p.hub.newEnvelopeID(),
		User:    "alice",
		Event:   "message",
		Payload: jsontext.Value(`"remote"`),
	})

	waitFor(t, out, "event: message\ndata: \"local\"\n\nevent: message\ndata: \"remote\"\n\n")
}

// One local user and one remote user in one call: both envelopes are identified, and the local
// one is also written here.
func TestPublishIdentifiesEveryUser(t *testing.T) {
	p := newFakePod(t, false)
	out := &recorder{}
	p.socket("alice", out)

	if err := p.hub.Publish(p.ctx, []user{"alice", "bob"}, "hello"); err != nil {
		t.Fatal(err)
	}

	waitFor(t, out, helloFrame)
	got := p.pubsub.all()
	if len(got) != 2 {
		t.Fatalf("published %d envelopes, want 2", len(got))
	}
	if got[0].ID.isZero() {
		t.Error("the local user's envelope has no id")
	}
	if got[1].ID.isZero() {
		t.Error("the remote user's envelope has no id")
	}
	if got[0].ID == got[1].ID {
		t.Error("the two users share an id")
	}
}

// frameRecorder is a response that signals every complete SSE frame: a benchmark waits for the
// value it published instead of polling the buffer.
type frameRecorder struct {
	mu    sync.Mutex
	buf   []byte
	ready chan string
}

func newFrameRecorder() *frameRecorder {
	return &frameRecorder{ready: make(chan string, 16)}
}

func (r *frameRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.buf = append(r.buf, p...)
	for {
		i := bytes.Index(r.buf, []byte("\n\n"))
		if i < 0 {
			break
		}
		frame := string(r.buf[:i+2])
		r.buf = r.buf[i+2:]
		select {
		case r.ready <- frame:
		default:
		}
	}
	return len(p), nil
}

func (r *frameRecorder) wait(b *testing.B, value string) {
	b.Helper()

	deadline := time.After(3 * time.Second)
	for {
		select {
		case frame := <-r.ready:
			if strings.Contains(frame, `"`+value+`"`) {
				return
			}
		case <-deadline:
			b.Fatalf("no frame for %q", value)
		}
	}
}

func BenchmarkLocalFastPath(b *testing.B) {
	p := newPod(b, "pod-a", newNamespace(b), Config{TTL: time.Minute, Renew: time.Second, Heartbeat: time.Hour})
	messages := eventHub[string](b, p, "message")
	out := newFrameRecorder()
	socketOf(b, p, "alice", out, messages)

	var delivery time.Duration
	i := 0
	for b.Loop() {
		value := fmt.Sprintf("v%d", i)
		i++

		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- messages.Publish(p.ctx, []user{"alice"}, value) }()
		out.wait(b, value)
		delivery += time.Since(start)

		if err := <-done; err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(delivery.Nanoseconds())/float64(b.N), "ns/delivery")
}

func BenchmarkRedisRoundTrip(b *testing.B) {
	namespace := newNamespace(b)
	config := Config{TTL: time.Minute, Renew: time.Second, Heartbeat: time.Hour}
	publisher := newPod(b, "pod-a", namespace, config)
	holder := newPod(b, "pod-b", namespace, config)

	messages := eventHub[string](b, publisher, "message")
	holderMessages := eventHub[string](b, holder, "message")
	out := newFrameRecorder()
	socketOf(b, holder, "alice", out, holderMessages)

	var delivery time.Duration
	i := 0
	for b.Loop() {
		value := fmt.Sprintf("v%d", i)
		i++

		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- messages.Publish(publisher.ctx, []user{"alice"}, value) }()
		out.wait(b, value)
		delivery += time.Since(start)

		if err := <-done; err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(delivery.Nanoseconds())/float64(b.N), "ns/delivery")
}
