package ssefanout

import (
	"context"
	"errors"
	"testing"
	"time"
)

// countingPubSub is the transport in memory that also knows its listeners, like Redis does.
type countingPubSub struct {
	*fakePubSub
	err error
}

func (f *countingPubSub) NumSubscribers(_ context.Context, channel string) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.channels[channel]), nil
}

func TestIsConnectedKnowsTheSocketsOfThisProcess(t *testing.T) {
	config := Config{Channel: "sse"}.WithDefaults()
	hub := NewHub[user, string](config, newFakePubSub(false), nil, parseUser)

	socket := NewSocket(config, hub.PubSub, nil, user("alice"), &recorder{})
	hub.Join(user("alice"), socket)

	if connected, err := hub.IsConnected(t.Context(), user("alice")); err != nil {
		t.Fatal(err)
	} else if !connected {
		t.Fatal("a socket this process holds is not connected")
	}
}

func TestIsConnectedReportsATransportThatCannotCount(t *testing.T) {
	hub := NewHub[user, string](Config{Channel: "sse"}, newFakePubSub(false), nil, parseUser)

	if _, err := hub.IsConnected(t.Context(), user("alice")); !errors.Is(err, ErrNoSubscriberCounter) {
		t.Fatalf("error = %v, want %v", err, ErrNoSubscriberCounter)
	}
}

func TestIsConnectedReportsTheTransportError(t *testing.T) {
	want := errors.New("redis is down")
	transport := &countingPubSub{fakePubSub: newFakePubSub(false), err: want}
	hub := NewHub[user, string](Config{Channel: "sse"}, transport, nil, parseUser)

	if _, err := hub.IsConnected(t.Context(), user("alice")); !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

// The socket follows the user channel, and the transport counts that: presence is the connection
// itself, so it appears with it and goes away with it.
func TestIsConnectedFollowsTheSocketOfAUser(t *testing.T) {
	config := Config{Channel: newNamespace(t)}.WithDefaults()
	transport := &countingPubSub{fakePubSub: newFakePubSub(true)}
	hub := NewHub[user, string](config, transport, nil, parseUser)
	ctx := t.Context()

	if connected, err := hub.IsConnected(ctx, user("alice")); err != nil {
		t.Fatal(err)
	} else if connected {
		t.Fatal("a user without a socket is connected")
	}

	live, stop := context.WithCancel(ctx)
	socket := NewSocket(config, transport, nil, user("alice"), &recorder{})
	if err := socket.Subscribe(live); err != nil {
		t.Fatal(err)
	}

	if connected, err := hub.IsConnected(ctx, user("alice")); err != nil {
		t.Fatal(err)
	} else if !connected {
		t.Fatal("a user with a live socket is not connected")
	}
	if connected, err := hub.IsConnected(ctx, user("bob")); err != nil {
		t.Fatal(err)
	} else if connected {
		t.Error("a user another socket follows is connected")
	}

	stop()
	<-socket.Done()

	if connected, err := hub.IsConnected(ctx, user("alice")); err != nil {
		t.Fatal(err)
	} else if connected {
		t.Error("a user whose socket ended is still connected")
	}
}

// A socket that stops writing is gone for the fanout, and so it is for presence.
func TestIsConnectedEndsWithTheSocketThatCannotBeWritten(t *testing.T) {
	p := newPod(t, "pod-a", newNamespace(t), Config{Heartbeat: 20 * time.Millisecond})
	messages := eventHub[string](t, p, "message")

	socketOf(t, p, "alice", &failAfter{n: 1}, messages)

	deadline := time.Now().Add(3 * time.Second)
	for {
		connected, err := messages.IsConnected(t.Context(), user("alice"))
		if err != nil {
			t.Fatal(err)
		}
		if !connected {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("a socket that cannot be written still counts as connected")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Redis counts the connections that follow the user channel: a socket shows up with the count, a
// socket of another process adds one, and an ended socket goes away without anyone releasing a
// lease. The count is eventually consistent, because a subscribe is written, not answered.
func TestNumSubscribersFollowsTheSocketsOfTheUser(t *testing.T) {
	namespace := newNamespace(t)
	alice := user("alice")
	first := newPod(t, "pod-a", namespace, Config{})
	second := newPod(t, "pod-b", namespace, Config{})
	channel := first.config.keyUserChannel(alice.String())

	waitForSubscribers := func(want int) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			got, err := first.connection.NumSubscribers(t.Context(), channel)
			if err != nil {
				t.Fatal(err)
			}
			if got == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("subscribers = %d, want %d", got, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	waitForSubscribers(0)

	messages := eventHub[string](t, first, "message")
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)

	socket := NewSocket(first.config, first.connection, nil, alice, &recorder{})
	messages.Join(alice, socket)
	if err := socket.Subscribe(ctx); err != nil {
		t.Fatal(err)
	}
	waitForSubscribers(1)

	secondMessages := eventHub[string](t, second, "message")
	secondCtx, stopSecond := context.WithCancel(t.Context())
	t.Cleanup(stopSecond)

	secondSocket := NewSocket(second.config, second.connection, nil, alice, &recorder{})
	secondMessages.Join(alice, secondSocket)
	if err := secondSocket.Subscribe(secondCtx); err != nil {
		t.Fatal(err)
	}
	waitForSubscribers(2)

	stopSecond()
	<-secondSocket.Done()
	waitForSubscribers(1)

	stop()
	<-socket.Done()
	waitForSubscribers(0)
}
