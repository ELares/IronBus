package ironbus

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// startWindowBroker accepts one connection, answers the Connect handshake with an
// empty Info, then reads `count` Pub frames and replies `count` PubAcks with
// offsets base, base+1, ... — the minimal broker a windowed produce needs. It
// reads the whole window BEFORE replying, mirroring the group-commit drain.
func startWindowBroker(t *testing.T, count int, base uint64) string {
	t.Helper()
	return startWindowBrokerWith(t, count, func(i int) (byte, []byte) {
		return wire.TagPubAck, wire.AppendPubAck(nil, base+uint64(i))
	})
}

// startWindowBrokerWith does the same with other answers.
func startWindowBrokerWith(t *testing.T, count int, answer func(i int) (byte, []byte)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if err := discardFrame(conn); err != nil { // the Connect request
			return
		}
		info, err := wire.AppendFrame(nil, wire.TagInfo, nil)
		if err != nil {
			return
		}
		if _, err := conn.Write(info); err != nil {
			return
		}
		for i := 0; i < count; i++ { // the N pub frames (one coalesced client write)
			if err := discardFrame(conn); err != nil {
				return
			}
		}
		for i := 0; i < count; i++ { // N answers, FIFO
			tag, body := answer(i)
			frame, err := wire.AppendFrame(nil, tag, body)
			if err != nil {
				return
			}
			if _, err := conn.Write(frame); err != nil {
				return
			}
		}
		_, _ = io.Copy(io.Discard, conn)
	}()
	return ln.Addr().String()
}

// TestProduceWindowPipelinesAndPreservesFIFO pins the windowed produce: N messages
// are written before any ack is awaited, and the N replies come back FIFO so the
// Nth ack belongs to the Nth message.
func TestProduceWindowPipelinesAndPreservesFIFO(t *testing.T) {
	const n = 8
	addr := startWindowBroker(t, n, 100)
	c, err := Connect(context.Background(), Config{Addr: addr})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()

	msgs := make([]*Message, n)
	for i := range msgs {
		msgs[i] = &Message{Payload: []byte{byte(i)}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	acks, err := c.ProduceWindow(ctx, msgs)
	if err != nil {
		t.Fatalf("produce window: %v", err)
	}
	if len(acks) != n {
		t.Fatalf("got %d acks, want %d", len(acks), n)
	}
	for i, a := range acks {
		if a.Offset != 100+uint64(i) {
			t.Fatalf("ack %d offset = %d, want %d (FIFO order)", i, a.Offset, 100+uint64(i))
		}
	}
}

// TestProduceWindowEmptyIsNoOp pins that an empty window returns nil without
// touching the wire (so it is safe to call on a drained batch).
func TestProduceWindowEmptyIsNoOp(t *testing.T) {
	addr := startStalledBroker(t) // never replies; a wire touch would hang/deadline
	c, err := Connect(context.Background(), Config{Addr: addr})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()

	acks, err := c.ProduceWindow(context.Background(), nil)
	if acks != nil || err != nil {
		t.Fatalf("empty window = (%v, %v), want (nil, nil)", acks, err)
	}
}

// TestProduceWindowToHasAResultForEachMessage pins that the answers are paired
// with the messages in their order, and that a refusal is no error of the call.
func TestProduceWindowToHasAResultForEachMessage(t *testing.T) {
	answers := []struct {
		tag  byte
		body []byte
	}{
		{wire.TagPubAck, wire.AppendPubAck(nil, 7)},
		{wire.TagErr, []byte("no such place")},
		{wire.TagPubAckDuplicate, wire.AppendPubAck(nil, 3)},
		{wire.TagPubAck, wire.AppendPubAck(nil, 9)},
	}
	c, err := Connect(context.Background(), Config{Addr: startWindowBrokerWith(t, len(answers), func(i int) (byte, []byte) {
		return answers[i].tag, answers[i].body
	})})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	m := &Message{Payload: []byte("m")}
	after := uint64(3)
	// None of these is sent, so the client goes on. The first one is only wrong
	// for this broker, which does not say that it knows such messages.
	older := []Outgoing{{Message: m}, {Stream: "orders", Subject: "orders.new", Message: m}}
	if results, err := c.ProduceWindowTo(ctx, older); !errors.Is(err, ErrOldBroker) {
		t.Fatalf("a stream and a subject: got (%v, %v), want %v", results, err, ErrOldBroker)
	}
	for _, wrong := range []Outgoing{
		{Priority: 1, Subject: "orders.new", Message: m},
		{Subject: "orders.new", Message: m, After: &after},
		{Stream: "orders", Message: &Message{Key: make([]byte, 1<<16)}},
		{Stream: "orders", Message: &Message{TTL: -1}},
	} {
		if results, err := c.ProduceWindowTo(ctx, []Outgoing{{Message: m}, wrong}); err == nil {
			t.Fatalf("%+v: got %v, want an error", wrong, results)
		}
	}
	results, err := c.ProduceWindowTo(ctx, []Outgoing{
		{Message: m},
		{Stream: "orders", Message: m},
		{Stream: "jobs", Priority: 2, Message: m},
		{Subject: "orders.new", Message: m},
	})
	if err != nil {
		t.Fatalf("produce window: %v", err)
	}
	var refused *ServerError
	if !errors.As(results[1].Err, &refused) || refused.Message != "no such place" {
		t.Fatalf("message 1: got %+v, want the broker's refusal", results[1])
	}
	results[1].Err = nil
	want := []WindowResult{
		{ProduceAck: ProduceAck{Offset: 7}},
		{},
		{ProduceAck: ProduceAck{Offset: 3, Duplicate: true}},
		{ProduceAck: ProduceAck{Offset: 9}},
	}
	if !slices.Equal(results, want) {
		t.Fatalf("got %+v, want %+v", results, want)
	}
}

// startEagerBroker accepts one connection and answers the Connect handshake.
// Then it refuses count publishes, in replies of 4 KiB each, BEFORE it reads any
// of them, reads them, and answers every later request with a Pong. It reports
// on the returned channel how many publishes arrived with the payload that
// windowPayload gives them.
func startEagerBroker(t *testing.T, count int) (string, <-chan int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	arrived := make(chan int, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if err := discardFrame(conn); err != nil { // the Connect request
			return
		}
		out, _ := wire.AppendFrame(nil, wire.TagInfo, nil)
		for range count {
			refusal := append([]byte("no "), bytes.Repeat([]byte("x"), 4096)...)
			out, _ = wire.AppendFrame(out, wire.TagErr, refusal)
		}
		if _, err := conn.Write(out); err != nil {
			return
		}
		whole := 0
		for i := range count {
			var size [4]byte
			if _, err := io.ReadFull(conn, size[:]); err != nil {
				return
			}
			frame := make([]byte, binary.LittleEndian.Uint32(size[:]))
			if _, err := io.ReadFull(conn, frame); err != nil {
				return
			}
			if bytes.HasSuffix(frame, windowPayload(i)) {
				whole++
			}
		}
		arrived <- whole
		for {
			if err := discardFrame(conn); err != nil {
				return
			}
			pong, _ := wire.AppendFrame(nil, wire.TagPong, nil)
			if _, err := conn.Write(pong); err != nil {
				return
			}
		}
	}()
	return ln.Addr().String(), arrived
}

func windowPayload(i int) []byte {
	return bytes.Repeat([]byte(fmt.Sprintf("%08d", i)), 512)
}

// TestProduceWindowLargerThanTheSocketBuffers pins that the client reads replies
// while it is still writing the window. The broker stops reading once its unread
// replies fill the socket buffers, so a client that wrote the whole window first
// would wait for the broker while the broker waits for the client. The test
// broker takes that to the extreme and sends every reply first.
func TestProduceWindowLargerThanTheSocketBuffers(t *testing.T) {
	const n = 4096 // 16 MiB in each direction
	addr, arrived := startEagerBroker(t, n)
	c, err := Connect(context.Background(), Config{Addr: addr})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()

	msgs := make([]*Message, n)
	for i := range msgs {
		msgs[i] = &Message{Payload: windowPayload(i)}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err = c.ProduceWindow(ctx, msgs)
	var refused *ServerError
	if !errors.As(err, &refused) {
		t.Fatalf("got %v, want the broker's refusal", err)
	}
	if whole := <-arrived; whole != n {
		t.Fatalf("%d of %d messages arrived whole", whole, n)
	}
	// Every reply was read, so the next request gets its own.
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("ping after the window: %v", err)
	}
}

// TestProduceWindowGivesUpAtTheDeadline pins that a window the broker neither
// reads nor answers ends at the context deadline, with the client broken.
func TestProduceWindowGivesUpAtTheDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	hangUp := make(chan struct{})
	defer close(hangUp)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if err := discardFrame(conn); err != nil { // the Connect request
			return
		}
		info, _ := wire.AppendFrame(nil, wire.TagInfo, nil)
		_, _ = conn.Write(info)
		<-hangUp
	}()
	c, err := Connect(context.Background(), Config{Addr: ln.Addr().String()})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()

	msgs := make([]*Message, 4096)
	for i := range msgs {
		msgs[i] = &Message{Payload: windowPayload(i)}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	started := time.Now()
	if _, err := c.ProduceWindow(ctx, msgs); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("got %v, want a deadline error", err)
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("gave up after %v", took)
	}
	if err := c.Ping(context.Background()); err == nil {
		t.Fatal("the client is still usable after an interrupted window")
	}
}
