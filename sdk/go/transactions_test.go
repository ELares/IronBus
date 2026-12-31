package ironbus

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// peer is the broker's end of a connection.
type peer struct {
	conn net.Conn
}

// startScript starts a broker that follows a script for its only client, after
// the handshake. If the script returns an error, the test fails.
func startScript(t *testing.T, script func(p *peer) error) *Client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ended := make(chan error, 1)
	go func() {
		defer ln.Close()
		conn, err := ln.Accept()
		if err != nil {
			ended <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
		p := &peer{conn: conn}
		_, err = p.expect(wire.TagConnect)
		if err == nil {
			err = p.send(frame{wire.TagInfo, nil})
		}
		if err == nil {
			err = script(p)
		}
		ended <- err
		_, _ = io.Copy(io.Discard, conn)
	}()
	c, err := Connect(context.Background(), Config{Addr: ln.Addr().String()})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		_ = c.Close()
		if err := <-ended; err != nil {
			t.Errorf("the broker's script: %v", err)
		}
	})
	return c
}

type frame struct {
	tag  byte
	body []byte
}

// next reads the next request.
func (p *peer) next() (frame, error) {
	var length [4]byte
	if _, err := io.ReadFull(p.conn, length[:]); err != nil {
		return frame{}, err
	}
	request := make([]byte, binary.LittleEndian.Uint32(length[:]))
	if _, err := io.ReadFull(p.conn, request); err != nil {
		return frame{}, err
	}
	return frame{request[0], request[1:]}, nil
}

// expect reads the next request, which has to be of this kind.
func (p *peer) expect(tag byte) ([]byte, error) {
	request, err := p.next()
	if err == nil && request.tag != tag {
		err = fmt.Errorf("a request %d instead of %d", request.tag, tag)
	}
	return request.body, err
}

// expectName reads the next request, which has to be of this kind, and to have
// this name in it.
func (p *peer) expectName(tag byte, want string) error {
	body, err := p.expect(tag)
	if err != nil {
		return err
	}
	name, err := wire.DecodeTxnName(body)
	if err == nil && string(name) != want {
		err = fmt.Errorf("request %d is about %q instead of %q", tag, name, want)
	}
	return err
}

// expectAnswer reads the client's answer to a question about a transaction.
func (p *peer) expectAnswer(txn string, decision TxnDecision) error {
	body, err := p.expect(wire.TagTxnCheckResult)
	if err != nil {
		return err
	}
	answer, err := wire.DecodeTxnCheckResult(body)
	if err == nil && (string(answer.TxnID) != txn || TxnDecision(answer.Decision) != decision) {
		err = fmt.Errorf("the answer is %d for %q instead of %d for %q", answer.Decision, answer.TxnID, decision, txn)
	}
	return err
}

// send writes these frames at once.
func (p *peer) send(frames ...frame) error {
	var out []byte
	for _, f := range frames {
		var err error
		if out, err = wire.AppendFrame(out, f.tag, f.body); err != nil {
			return err
		}
	}
	_, err := p.conn.Write(out)
	return err
}

// question is the frame with which the broker asks about a transaction.
func question(txn string) frame {
	body, err := wire.AppendTxnName(nil, []byte(txn))
	if err != nil {
		panic(err)
	}
	return frame{wire.TagTxnCheck, body}
}

var (
	okReply      = frame{wire.TagOk, nil}
	pongReply    = frame{wire.TagPong, nil}
	refusalReply = frame{wire.TagErr, wire.AppendErrBody(nil, ErrCodeTxn, "it has ended")}
)

func stored(offset uint64) frame {
	return frame{wire.TagPubAck, wire.AppendPubAck(nil, offset)}
}

// inTime returns a context for a test that should not take long.
func inTime(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func refused(err error) bool {
	var server *ServerError
	return errors.As(err, &server) && server.Code == ErrCodeTxn
}

func TestTransactionRequests(t *testing.T) {
	message := &Message{Key: []byte("k"), Payload: []byte("paid"), TimestampMS: 7}
	c := startScript(t, func(p *peer) error {
		body, err := p.expect(wire.TagTxnPrepare)
		if err != nil {
			return err
		}
		prepare, err := wire.DecodeTxnPrepare(body)
		if err != nil {
			return err
		}
		stored, err := wire.DecodePub(prepare.PubBody)
		if err != nil {
			return err
		}
		if string(prepare.TxnID) != "t1" || string(prepare.StreamID) != "orders" ||
			string(stored.Key) != "k" || string(stored.Payload) != "paid" || stored.TimestampMS != 7 {
			return fmt.Errorf("it has prepared %+v with %+v", prepare, stored)
		}
		return errors.Join(
			p.send(okReply),
			p.expectName(wire.TagTxnCommit, "t1"),
			p.send(frame{wire.TagPubAck, wire.AppendPubAck(nil, 41)}),
			p.expectName(wire.TagTxnCommit, "t1"),
			p.send(frame{wire.TagPubAckDuplicate, wire.AppendPubAck(nil, 41)}),
			p.expectName(wire.TagTxnRollback, "t2"),
			p.send(okReply),
			p.expectName(wire.TagTxnRollback, "t1"),
			p.send(refusalReply),
			p.expectName(wire.TagTxnCommit, "t2"),
			p.send(refusalReply),
			p.expectName(wire.TagTxnListen, "billing"),
			p.send(okReply),
		)
	})
	ctx := inTime(t)
	if err := c.Prepare(ctx, "t1", "orders", message); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	for range 2 {
		if offset, err := c.Commit(ctx, "t1"); err != nil || offset != 41 {
			t.Fatalf("commit: %d, %v", offset, err)
		}
	}
	if err := c.Rollback(ctx, "t2"); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if err := c.Rollback(ctx, "t1"); !refused(err) {
		t.Fatalf("the rollback of a committed transaction: %v", err)
	}
	if _, err := c.Commit(ctx, "t2"); !refused(err) {
		t.Fatalf("the commit of one that is rolled back: %v", err)
	}
	if err := c.RegisterTransactionListener(ctx, "billing"); err != nil {
		t.Fatalf("register: %v", err)
	}
}

func TestTransactionNamesHaveALimit(t *testing.T) {
	longest := strings.Repeat("x", 256)
	c := startScript(t, func(p *peer) error {
		return errors.Join(p.expectName(wire.TagTxnRollback, longest), p.send(okReply))
	})
	ctx := inTime(t)
	for _, name := range []string{"", longest + "x"} {
		_, commit := c.Commit(ctx, name)
		for _, err := range []error{
			commit,
			c.Prepare(ctx, name, "", &Message{}),
			c.Rollback(ctx, name),
			c.RegisterTransactionListener(ctx, name),
		} {
			if err == nil {
				t.Errorf("%d bytes are not refused", len(name))
			}
		}
	}
	// None of these was sent.
	if err := c.Rollback(ctx, longest); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if a, b := NewTxnID(), NewTxnID(); a == b || checkTxnName(a) != nil {
		t.Errorf("new ids: %q and %q", a, b)
	}
}

func TestTransactEndsLikeItsWork(t *testing.T) {
	c := startScript(t, func(p *peer) error {
		prepared := func(answer frame) error {
			_, err := p.expect(wire.TagTxnPrepare)
			return errors.Join(err, p.send(answer))
		}
		return errors.Join(
			prepared(okReply), p.expectName(wire.TagTxnCommit, "good"), p.send(stored(3)),
			prepared(okReply), p.expectName(wire.TagTxnRollback, "bad"), p.send(okReply),
			prepared(okReply), p.expectName(wire.TagTxnRollback, "worse"), p.send(refusalReply),
			prepared(refusalReply),
		)
	})
	ctx := inTime(t)
	failure := errors.New("no money")
	runs := 0
	transact := func(txn string, result error) (uint64, error) {
		return c.Transact(ctx, txn, "", &Message{Payload: []byte(txn)}, func() error {
			runs++
			return result
		})
	}
	if offset, err := transact("good", nil); err != nil || offset != 3 {
		t.Errorf("good: %d, %v", offset, err)
	}
	if _, err := transact("bad", failure); !errors.Is(err, failure) || refused(err) {
		t.Errorf("bad: %v", err)
	}
	if _, err := transact("worse", failure); !errors.Is(err, failure) || !refused(err) {
		t.Errorf("worse: %v", err)
	}
	if runs != 3 {
		t.Errorf("the work ran %d times", runs)
	}
	if _, err := transact("refused", nil); !refused(err) || runs != 3 {
		t.Errorf("refused: %v, and the work ran %d times", err, runs)
	}
}

// The broker can ask after any reply. No request takes a question for its own
// reply, and none gets lost.
func TestQuestionsBetweenReplies(t *testing.T) {
	end := binary.LittleEndian.AppendUint32(nil, 0)
	decisions := map[string]TxnDecision{"a": TxnCommit, "b": TxnRollback, "c": TxnUnknown, "d": TxnCommit}
	c := startScript(t, func(p *peer) error {
		expect := func(tag byte) error {
			_, err := p.expect(tag)
			return err
		}
		return errors.Join(
			expect(wire.TagPub), p.send(question("a"), question("gone"), question("done"), stored(1)),
			expect(wire.TagPub), expect(wire.TagPub),
			p.send(question("b"), stored(2), question("a"), stored(3)),
			expect(wire.TagFetch), p.send(question("c"), frame{wire.TagFlowEnd, end}),
			// This client ends two of them itself.
			p.expectName(wire.TagTxnRollback, "gone"), p.send(okReply),
			p.expectName(wire.TagTxnCommit, "done"), p.send(stored(9)),
			// The last one comes together with the answer to the listener's request.
			expect(wire.TagPing), p.send(pongReply, question("d"), question("b")),
			p.expectAnswer("a", TxnCommit), p.expectAnswer("b", TxnRollback),
			p.expectAnswer("c", TxnUnknown), p.expectAnswer("d", TxnCommit),
			p.send(okReply, okReply, okReply, okReply),
			// And this one before the answer to a later one.
			serveUntil(p, wire.TagPub, question("a"), stored(4)),
		)
	})
	ctx := inTime(t)
	message := &Message{Payload: []byte("m")}
	if offset, err := c.Produce(ctx, message); err != nil || offset != 1 {
		t.Fatalf("produce: %d, %v", offset, err)
	}
	acks, err := c.ProduceWindow(ctx, []*Message{message, message})
	if err != nil || len(acks) != 2 || acks[0].Offset != 2 || acks[1].Offset != 3 {
		t.Fatalf("window: %v, %v", acks, err)
	}
	if got, err := c.Fetch(ctx, FetchOptions{MaxRecords: 5, NoWait: true}); err != nil || len(got.Messages) > 0 {
		t.Fatalf("fetch: %+v, %v", got, err)
	}
	if err := c.Rollback(ctx, "gone"); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if _, err := c.Commit(ctx, "done"); err != nil {
		t.Fatalf("commit: %v", err)
	}
	var asked []string
	short, stop := context.WithCancel(ctx)
	answered, err := c.RunTransactionListener(short, func(txn string) TxnDecision {
		asked = append(asked, txn)
		if len(asked) == len(decisions) {
			stop()
		}
		return decisions[txn]
	})
	if err != nil || answered != 4 || !slices.Equal(asked, []string{"a", "b", "c", "d"}) {
		t.Fatalf("the listener: %d, %v, asked %v", answered, err, asked)
	}
	if offset, err := c.Produce(ctx, message); err != nil || offset != 4 {
		t.Fatalf("produce after the listener: %d, %v", offset, err)
	}
	if !slices.Equal(c.txnChecks, []string{"a"}) {
		t.Fatalf("it keeps %v", c.txnChecks)
	}
}

// serveUntil answers each Ping, and the first request of another kind, which has
// to be this one, with these frames.
func serveUntil(p *peer, tag byte, answer ...frame) error {
	for {
		request, err := p.next()
		if err != nil {
			return err
		}
		if request.tag == wire.TagPing {
			if err := p.send(pongReply); err != nil {
				return err
			}
			continue
		}
		if request.tag != tag {
			return fmt.Errorf("a request %d instead of %d", request.tag, tag)
		}
		return p.send(answer...)
	}
}

func TestListenerGoesOnAfterARefusal(t *testing.T) {
	c := startScript(t, func(p *peer) error {
		_, err := p.expect(wire.TagPing)
		return errors.Join(
			err, p.send(pongReply, question("a"), question("b"), question("c")),
			p.expectAnswer("a", TxnCommit), p.expectAnswer("b", TxnCommit), p.expectAnswer("c", TxnCommit),
			// These replies come one by one, and the second one is a refusal.
			p.send(okReply), p.send(refusalReply), p.send(okReply),
			serveUntil(p, wire.TagTxnListen, okReply),
		)
	})
	ctx := inTime(t)
	commit := func(string) TxnDecision { return TxnCommit }
	if answered, err := c.RunTransactionListener(ctx, commit); answered != 2 || !refused(err) {
		t.Fatalf("the listener: %d, %v", answered, err)
	}
	// There is nothing left to answer.
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if answered, err := c.RunTransactionListener(short, commit); answered != 0 || err != nil {
		t.Fatalf("the listener after that: %d, %v", answered, err)
	}
	if err := c.RegisterTransactionListener(ctx, "g"); err != nil {
		t.Fatalf("register: %v", err)
	}
}

// A refusal does not get lost if there are more questions. The next call
// answers those.
func TestARefusalEndsTheCall(t *testing.T) {
	c := startScript(t, func(p *peer) error {
		_, err := p.expect(wire.TagPing)
		return errors.Join(
			err, p.send(pongReply, question("a"), question("b")),
			p.expectAnswer("a", TxnCommit), p.send(refusalReply),
			serveUntil(p, wire.TagTxnCheckResult, okReply),
		)
	})
	ctx, stop := context.WithCancel(inTime(t))
	defer stop()
	var asked []string
	slowly := func(txn string) TxnDecision {
		asked = append(asked, txn)
		time.Sleep(txnAnswerDelay + 10*time.Millisecond)
		if txn == "b" {
			stop()
		}
		return TxnCommit
	}
	if answered, err := c.RunTransactionListener(ctx, slowly); answered != 0 || !refused(err) {
		t.Fatalf("the listener: %d, %v", answered, err)
	}
	if answered, err := c.RunTransactionListener(ctx, slowly); answered != 1 || err != nil {
		t.Fatalf("the listener after that: %d, %v", answered, err)
	}
	if !slices.Equal(asked, []string{"a", "b"}) {
		t.Fatalf("it has looked up %v", asked)
	}
}

// The end of its context can come while the listener waits for a reply. If it
// did not wait for that, the connection would be lost.
func TestListenerWaitsForTheLastReply(t *testing.T) {
	short, stop := context.WithCancel(inTime(t))
	c := startScript(t, func(p *peer) error {
		_, err := p.expect(wire.TagPing)
		stop()
		time.Sleep(50 * time.Millisecond)
		return errors.Join(err, p.send(pongReply, question("a")), serveUntil(p, wire.TagTxnCheckResult, okReply))
	})
	never := func(txn string) TxnDecision {
		t.Errorf("it was asked about %q after the end", txn)
		return TxnUnknown
	}
	if answered, err := c.RunTransactionListener(short, never); answered != 0 || err != nil {
		t.Fatalf("the first call: %d, %v", answered, err)
	}
	// The question is answered in the next call.
	again, end := context.WithCancel(inTime(t))
	defer end()
	answered, err := c.RunTransactionListener(again, func(string) TxnDecision {
		end()
		return TxnRollback
	})
	if answered != 1 || err != nil {
		t.Fatalf("the second call: %d, %v", answered, err)
	}
}

func TestListenerPausesIfNobodyAsks(t *testing.T) {
	var pings atomic.Int32
	c := startScript(t, func(p *peer) error {
		for {
			_, err := p.expect(wire.TagPing)
			if errors.Is(err, io.EOF) {
				return nil
			}
			pings.Add(1)
			if err := errors.Join(err, p.send(pongReply)); err != nil {
				return err
			}
		}
	})
	short, stop := context.WithTimeout(inTime(t), 200*time.Millisecond)
	defer stop()
	never := func(string) TxnDecision { return TxnUnknown }
	if answered, err := c.RunTransactionListener(short, never); answered != 0 || err != nil {
		t.Fatalf("the listener: %d, %v", answered, err)
	}
	// The pauses are 1, 2, 4, 8, 16 and then 32 ms, or longer.
	if n := pings.Load(); n < 2 || n > 12 {
		t.Errorf("it has asked %d times", n)
	}
}

func TestSlowAnswersDoNotWaitForEachOther(t *testing.T) {
	var first atomic.Bool
	c := startScript(t, func(p *peer) error {
		_, err := p.expect(wire.TagPing)
		err = errors.Join(err, p.send(pongReply, question("a"), question("b")), p.expectAnswer("a", TxnCommit))
		first.Store(true)
		return errors.Join(err, p.send(okReply), p.expectAnswer("b", TxnCommit), p.send(okReply))
	})
	ctx, stop := context.WithCancel(inTime(t))
	defer stop()
	answered, err := c.RunTransactionListener(ctx, func(txn string) TxnDecision {
		time.Sleep(txnAnswerDelay + 10*time.Millisecond)
		if txn == "b" {
			if !first.Load() {
				t.Error("the first answer waits for the second one")
			}
			stop()
		}
		return TxnCommit
	})
	if answered != 2 || err != nil {
		t.Fatalf("the listener: %d, %v", answered, err)
	}
}

func TestQuestionsNobodyAnswersHaveALimit(t *testing.T) {
	c := &Client{}
	for n := range maxTxnChecks + 10 {
		for range 2 {
			if isNotice, err := c.setAside(wire.TagTxnCheck, question(fmt.Sprint(n)).body); !isNotice || err != nil {
				t.Fatalf("%d: %v, %v", n, isNotice, err)
			}
		}
	}
	if len(c.txnChecks) != maxTxnChecks || c.txnChecks[0] != "0" {
		t.Fatalf("it keeps %d questions, first %q", len(c.txnChecks), c.txnChecks[0])
	}
	if _, err := c.setAside(wire.TagTxnCheck, []byte{1}); err == nil || c.broken == nil {
		t.Fatalf("a question that cannot be read: %v", err)
	}
}

// TestLiveTransactions uses transactions at a real broker.
func TestLiveTransactions(t *testing.T) {
	// So the broker asks for the first time after 4 seconds instead of 30, and
	// once more after 2 seconds.
	addr := startBroker(t, "--txn-timeout-ms", "8000")
	ctx := inTime(t)
	producer := liveConnect(t, ctx, addr)
	consumer := liveConnect(t, ctx, addr)
	if err := producer.DeclareStream(ctx, "orders"); err != nil {
		t.Fatalf("declare: %v", err)
	}
	if err := consumer.SubscribeTo(ctx, "orders", "shipping"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	nothing := func(when string) {
		t.Helper()
		got, err := consumer.Fetch(ctx, FetchOptions{MaxRecords: 10, NoWait: true})
		if err != nil || len(got.Messages) > 0 {
			t.Fatalf("%s: %+v, %v", when, got, err)
		}
	}
	next := func(want string) uint64 {
		t.Helper()
		got := fetchAll(t, ctx, consumer, 1)
		if len(got) != 1 || !bytes.Equal(got[0].Payload, []byte(want)) {
			t.Fatalf("got %+v instead of %s", got, want)
		}
		if _, err := consumer.Ack(ctx, got[0].Offset, got[0].Generation); err != nil {
			t.Fatalf("ack: %v", err)
		}
		return got[0].Offset
	}
	message := func(text string) *Message { return &Message{Payload: []byte(text)} }

	// Consumers get a message if the work that belongs to it is done, and only then.
	offset, err := producer.Transact(ctx, "t1", "orders", message("paid"), func() error {
		nothing("before the end of the work")
		return nil
	})
	if err != nil {
		t.Fatalf("transact: %v", err)
	}
	if got := next("paid"); got != offset {
		t.Fatalf("it is at %d, and not at %d", got, offset)
	}
	failure := errors.New("no money")
	_, err = producer.Transact(ctx, "t2", "orders", message("not paid"), func() error { return failure })
	if !errors.Is(err, failure) {
		t.Fatalf("transact with work that fails: %v", err)
	}
	nothing("after a rollback")

	// Another client can repeat each step. Nothing happens twice, and a
	// transaction does not end in two ways.
	other := liveConnect(t, ctx, addr)
	if again, err := other.Commit(ctx, "t1"); err != nil || again != offset {
		t.Fatalf("the second commit: %d, %v", again, err)
	}
	if err := other.Rollback(ctx, "t2"); err != nil {
		t.Fatalf("the second rollback: %v", err)
	}
	if err := other.Rollback(ctx, "t1"); !refused(err) {
		t.Fatalf("a rollback after the commit: %v", err)
	}
	nothing("after the repetitions")

	// A producer that is gone cannot end its transactions. Another one of its group
	// is asked about them.
	gone := liveConnect(t, ctx, addr)
	if err := gone.RegisterTransactionListener(ctx, "billing"); err != nil {
		t.Fatalf("register: %v", err)
	}
	for _, txn := range []string{"t3", "t4"} {
		if err := gone.Prepare(ctx, txn, "orders", message(txn)); err != nil {
			t.Fatalf("prepare %s: %v", txn, err)
		}
	}
	if err := gone.Prepare(ctx, "t3", "orders", message("something else")); !refused(err) {
		t.Fatalf("another message with the same id: %v", err)
	}
	_ = gone.Close()
	if err := other.RegisterTransactionListener(ctx, "billing"); err != nil {
		t.Fatalf("register: %v", err)
	}
	asked := map[string]int{}
	short, stop := context.WithCancel(ctx)
	defer stop()
	answered, err := other.RunTransactionListener(short, func(txn string) TxnDecision {
		asked[txn]++
		switch {
		case txn == "t4":
			return TxnRollback
		case asked[txn] == 1:
			return TxnUnknown
		default:
			stop()
			return TxnCommit
		}
	})
	if err != nil || answered != 3 || asked["t3"] != 2 || asked["t4"] != 1 {
		t.Fatalf("the listener: %d, %v, asked %v", answered, err, asked)
	}
	next("t3")
	nothing("after the listener")
}
