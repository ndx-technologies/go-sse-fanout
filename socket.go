package ssefanout

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"
)

var heartbeat = []byte(": heartbeat\n\n")

const writtenWindow = 256

type eventSink interface {
	write(envelope Envelope) error
	detach(ctx context.Context)
}

type frame struct {
	id     envelopeID
	event  string
	encode func(io.Writer) error
}

type SocketClaimDB interface {
	Claim(ctx context.Context, key string, socket SocketID) (SocketClaim, error)
	Refresh(ctx context.Context, key string, socket SocketID) (bool, error)
	Release(ctx context.Context, key string, socket SocketID) error
}

// Socket is one client's SSE response connection: the user's channel it follows, the frames written
// into the response, and the events riding on it. Every socket of a user follows the same channel,
// so every one of them receives every event. It ends when the client goes away or when a write
// fails.
type Socket[K Key] struct {
	Config     Config
	Connection PubSub
	Owner      SocketClaimDB

	user   K
	socket SocketID
	out    io.Writer
	listen <-chan Envelope

	frames chan frame
	events map[string]eventSink

	written   [writtenWindow]envelopeID
	writtenAt int

	mu     sync.RWMutex
	ended  bool
	done   chan struct{}
	cancel context.CancelFunc
}

func NewSocket[K Key](config Config, connection PubSub, owner SocketClaimDB, user K, out io.Writer) *Socket[K] {
	return &Socket[K]{
		Config:     config,
		Connection: connection,
		Owner:      owner,
		user:       user,
		out:        out,
		frames:     make(chan frame, 64),
		events:     make(map[string]eventSink),
		done:       make(chan struct{}),
	}
}

// Subscribe follows the user's channel and streams into the response until the socket ends.
// Every event must Hub.Join() the socket first: an envelope for an event that has not joined is dropped.
func (s *Socket[K]) Subscribe(ctx context.Context) error {
	k := s.user.String()

	channel, err := s.Connection.Listen(ctx, s.Config.keyUserChannel(k))
	if err != nil {
		return err
	}

	s.socket = NewSocketID()
	s.listen = channel

	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	go s.follow(ctx, channel)
	go s.serve(ctx)

	slog.InfoContext(ctx, "sse socket subscribed", "user", k, "socket", s.socket.String())
	return nil
}

// Done is closed when the socket ends, so whoever serves the response knows to return.
func (s *Socket[K]) Done() <-chan struct{} { return s.done }

func (s *Socket[K]) attach(event string, sink eventSink) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events[event] = sink
}

func (s *Socket[K]) write(id envelopeID, event string, encode func(io.Writer) error) error {
	select {
	case <-s.done:
		return nil
	case s.frames <- frame{id: id, event: event, encode: encode}:
		return nil
	default:
		slog.Warn("dropping event for slow socket", "user", s.user.String(), "event", event)
		return nil
	}
}

func (s *Socket[K]) serve(ctx context.Context) {
	k := s.user.String()

	beat := time.NewTicker(s.Config.Heartbeat)
	defer beat.Stop()

	if err := s.writeHeartbeat(); err != nil {
		s.end(ctx)
		return
	}

	for {
		select {
		case <-ctx.Done():
			s.end(ctx)
			return
		case f := <-s.frames:
			if err := s.writeFrame(f); err != nil {
				slog.InfoContext(ctx, "cannot write sse frame", "error", err, "user", k)
				s.end(ctx)
				return
			}
		case <-beat.C:
			if err := s.writeHeartbeat(); err != nil {
				s.end(ctx)
				return
			}
		}
	}
}

func (s *Socket[K]) follow(ctx context.Context, channel <-chan Envelope) {
	k := s.user.String()

	for {
		select {
		case <-ctx.Done():
			return
		case envelope, ok := <-channel:
			if !ok {
				return
			}

			sink := s.event(envelope.Event)
			if sink == nil {
				slog.WarnContext(ctx, "no such event on this socket", "event", envelope.Event, "user", k)
				continue
			}
			if err := sink.write(envelope); err != nil {
				slog.ErrorContext(ctx, "cannot write the sse event", "error", err, "event", envelope.Event, "user", k)
			}
		}
	}
}

func (s *Socket[K]) event(name string) eventSink {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.events[name]
}

func (s *Socket[K]) writeFrame(f frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.ended {
		return nil
	}
	if !f.id.isZero() && s.writtenBefore(f.id) {
		return nil
	}
	if _, err := io.WriteString(s.out, "event: "+f.event+"\ndata: "); err != nil {
		return err
	}
	if err := f.encode(s.out); err != nil {
		return err
	}
	if _, err := io.WriteString(s.out, "\n\n"); err != nil {
		return err
	}
	if flusher, ok := s.out.(interface{ Flush() }); ok {
		flusher.Flush()
	}
	if !f.id.isZero() {
		s.setWritten(f.id)
	}
	return nil
}

func (s *Socket[K]) writtenBefore(id envelopeID) bool {
	for _, written := range s.written {
		if written == id {
			return true
		}
	}
	return false
}

func (s *Socket[K]) setWritten(id envelopeID) {
	s.written[s.writtenAt] = id
	s.writtenAt = (s.writtenAt + 1) % len(s.written)
}

func (s *Socket[K]) writeHeartbeat() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.ended {
		return nil
	}
	if _, err := s.out.Write(heartbeat); err != nil {
		return err
	}
	if flusher, ok := s.out.(interface{ Flush() }); ok {
		flusher.Flush()
	}
	return nil
}

func (s *Socket[K]) end(ctx context.Context) {
	k := s.user.String()

	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true

	events := make([]eventSink, 0, len(s.events))
	for _, sink := range s.events {
		events = append(events, sink)
	}
	s.events = make(map[string]eventSink)
	s.mu.Unlock()

	ctx = context.WithoutCancel(ctx)
	for _, sink := range events {
		sink.detach(ctx)
	}
	if err := s.Connection.Unlisten(ctx, s.Config.keyUserChannel(k), s.listen); err != nil {
		slog.ErrorContext(ctx, "cannot stop following the user channel", "error", err, "user", k)
	}

	if s.cancel != nil {
		s.cancel()
	}
	close(s.done)

	slog.InfoContext(ctx, "sse socket ended", "user", k, "socket", s.socket.String())
}
