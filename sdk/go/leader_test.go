package ironbus

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// startNode answers the first request of each client. leader returns nil if this
// node leads, and otherwise what it knows about the one that does.
func startNode(t *testing.T, leader func() *string) (addr string, clients *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	clients = new(atomic.Int32)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			clients.Add(1)
			if discardFrame(conn) == nil {
				tag, body := byte(wire.TagInfo), []byte(nil)
				if hint := leader(); hint != nil {
					tag = wire.TagNotLeader
					body = append([]byte{1, byte(len(*hint)), 0}, *hint...)
				}
				if frame, err := wire.AppendFrame(nil, tag, body); err == nil {
					_, _ = conn.Write(frame)
				}
			}
			_ = conn.Close()
		}
	}()
	return ln.Addr().String(), clients
}

// nobody returns an address at which nothing listens.
func nobody(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func TestConnectFindsTheLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	leads := func() *string { return nil }
	leader, clients := startNode(t, leads)
	gone := nobody(t)
	// The node hears of the new leader after a while.
	hints := []string{gone, "", leader}
	var asked atomic.Int32
	other, _ := startNode(t, func() *string {
		return &hints[min(int(asked.Add(1))-1, len(hints)-1)]
	})
	for _, addr := range []string{other, gone + ", " + other, leader} {
		asked.Store(0)
		before := clients.Load()
		c, err := Connect(ctx, Config{Addr: addr})
		if err != nil {
			t.Fatalf("%s: %v", addr, err)
		}
		_ = c.Close()
		if clients.Load() != before+1 {
			t.Fatalf("%s: the leader had %d more clients", addr, clients.Load()-before)
		}
	}
}

func TestConnectGoesOnIfANodeDoesNotAnswer(t *testing.T) {
	before := answerTime
	answerTime = -dialTime + 200*time.Millisecond
	defer func() { answerTime = before }()
	// The system takes its connections, but nobody ever reads from them.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	leader, _ := startNode(t, func() *string { return nil })
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := Connect(ctx, Config{Addr: ln.Addr().String() + "," + leader})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if ctx.Err() != nil {
		t.Fatal("it did not go on")
	}
}

func TestConnectGivesUpWithoutALeader(t *testing.T) {
	// They send the client to each other, but not without a pause.
	var one, two string
	one, asked := startNode(t, func() *string { return &two })
	two, _ = startNode(t, func() *string { return &one })
	const patience = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	start := time.Now()
	_, err := Connect(ctx, Config{Addr: one})
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("want a NotLeaderError, got %v", err)
	}
	if took := time.Since(start); took < patience/2 {
		t.Fatalf("it gave up after %v", took)
	}
	if n := asked.Load(); n > 10 {
		t.Fatalf("it asked %d times", n)
	}

	// Without a cluster, there is no reason to try again.
	start = time.Now()
	gone := nobody(t)
	_, err = Connect(context.Background(), Config{Addr: gone})
	if err == nil || !strings.Contains(err.Error(), "dial "+gone) {
		t.Fatalf("want an error with the address, got %v", err)
	}
	if took := time.Since(start); took > leaderTime/2 {
		t.Fatalf("it took %v", took)
	}
}
