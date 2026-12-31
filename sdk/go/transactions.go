package ironbus

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// TxnDecision is what a producer knows about its own part of a transaction.
type TxnDecision uint8

const (
	// TxnCommit means that the producer has done its part. Consumers get the
	// message.
	TxnCommit TxnDecision = wire.TxnDecisionCommit
	// TxnRollback means that the producer has not done its part, and never will.
	// Nobody gets the message.
	TxnRollback TxnDecision = wire.TxnDecisionRollback
	// TxnUnknown means that the producer cannot say it, or not yet. The broker
	// asks again later.
	TxnUnknown TxnDecision = wire.TxnDecisionUnknown
)

const (
	// maxTxnChecks is how many questions about transactions a client keeps. The
	// broker asks again about the others.
	maxTxnChecks = 1024
	// txnAnswerDelay is how long answers are held back to go out together.
	txnAnswerDelay = 100 * time.Millisecond
	// txnReplyTime is how long RunTransactionListener waits for a reply of the
	// broker, also if its context ends in the meantime. The connection could not
	// be used any more without that reply.
	txnReplyTime = 30 * time.Second
	// minTxnPause is the pause before RunTransactionListener asks for questions
	// again. If there are none, it doubles each time, up to maxTxnPause.
	minTxnPause = time.Millisecond
	maxTxnPause = 32 * time.Millisecond
)

// NewTxnID returns an id for a transaction that no other one has.
func NewTxnID() string {
	return rand.Text()
}

// Prepare is the first step of a transaction: the broker stores the message, but
// no consumer gets it before Commit. The empty stream name is the default stream.
//
// txn is the id of the transaction, with at most 256 bytes. Each needs one of its
// own, such as the number of an order, or one from NewTxnID. If the answer gets
// lost, prepare the same message with the same id again. The broker refuses
// another message with the id of an open transaction, and any message with the
// id of one that has ended (ErrCodeTxn).
func (c *Client) Prepare(ctx context.Context, txn, stream string, m *Message) error {
	if err := checkTxnName(txn); err != nil {
		return err
	}
	message, err := c.encodePub(m, nil, AckLevelServer, false)
	if err != nil {
		return err
	}
	body, err := wire.AppendTxnPrepare(nil, &wire.TxnPrepareBody{
		TxnID:    []byte(txn),
		StreamID: []byte(stream),
		PubBody:  message,
	})
	if err != nil {
		return err
	}
	if err := c.send(ctx, wire.TagTxnPrepare, body); err != nil {
		return err
	}
	return c.expectTag(ctx, wire.TagOk)
}

// Commit ends a transaction: consumers get the message of Prepare from now on.
// The result is the offset of the message in its stream.
//
// If the answer gets lost, commit the transaction again, also with another
// client. The message is stored only once, and the result is the same.
func (c *Client) Commit(ctx context.Context, txn string) (uint64, error) {
	if err := c.sendTxnName(ctx, wire.TagTxnCommit, txn); err != nil {
		return 0, err
	}
	ack, err := c.readPubReply(ctx)
	if err != nil {
		return 0, err
	}
	c.forgetTxn(txn)
	return ack.Offset, nil
}

// Rollback ends a transaction: nobody ever gets the message of Prepare. If the
// answer gets lost, roll it back again, also with another client.
func (c *Client) Rollback(ctx context.Context, txn string) error {
	if err := c.sendTxnName(ctx, wire.TagTxnRollback, txn); err != nil {
		return err
	}
	if err := c.expectTag(ctx, wire.TagOk); err != nil {
		return err
	}
	c.forgetTxn(txn)
	return nil
}

// Transact publishes a message if, and only if, work succeeds. Work is a change
// that the broker knows nothing of, for example in a database. The result is the
// offset of the message in its stream.
//
// First the broker stores the message, see Prepare. If that fails, work does not
// run. If work fails, nobody ever gets the message, and the error wraps the one
// of work.
//
// Otherwise, consumers get the message. If this fails, the error is the one of
// Commit: work is done, but the transaction may still be open. It is the same if
// this program crashes in between. So let work leave something behind that says
// that it is done, for example txn in the same transaction of the database. Then
// commit again, or answer when the broker asks, see RunTransactionListener. After
// 15 minutes, the broker rolls the transaction back.
func (c *Client) Transact(ctx context.Context, txn, stream string, m *Message, work func() error) (uint64, error) {
	if err := c.Prepare(ctx, txn, stream, m); err != nil {
		return 0, err
	}
	if err := work(); err != nil {
		if failure := c.Rollback(ctx, txn); failure != nil {
			return 0, errors.Join(err, fmt.Errorf("ironbus: cannot roll the transaction back: %w", failure))
		}
		return 0, fmt.Errorf("ironbus: the transaction is rolled back: %w", err)
	}
	return c.Commit(ctx, txn)
}

// RegisterTransactionListener says to which group of producers this client
// belongs, and so do the transactions that it prepares after that. If one stays
// open, the broker asks the producers of its group what became of it. They
// answer with RunTransactionListener.
//
// The broker asks the first producer of the group that it hears from. So each
// has to be able to answer for the transactions of all, for example because they
// have the same database. Otherwise, a producer needs a group of its own, and
// has to use the same one again after a restart.
func (c *Client) RegisterTransactionListener(ctx context.Context, group string) error {
	if err := c.sendTxnName(ctx, wire.TagTxnListen, group); err != nil {
		return err
	}
	return c.expectTag(ctx, wire.TagOk)
}

// RunTransactionListener answers what the broker asks about open transactions of
// the client's group (RegisterTransactionListener), until ctx is done. For each
// question it calls check, which has to look up what became of the work that
// belongs to the transaction. The result is how many answers the broker has
// taken. That ctx is done is no error, and the client can be used after that.
//
// The broker asks for the first time 30 seconds after a transaction was
// prepared, and then every 15 seconds. It rolls back what nobody has ended after
// 15 minutes. If it has a shorter --txn-timeout-ms, it asks sooner.
//
// If the broker refuses an answer, because the transaction has ended in another
// way in the meantime, the error is a *ServerError. Then call this again.
func (c *Client) RunTransactionListener(ctx context.Context, check func(txn string) TxnDecision) (int, error) {
	answered := 0
	pause := minTxnPause
	for ctx.Err() == nil {
		count, err := c.answerTxnChecks(ctx, check)
		answered += count
		if err != nil {
			return answered, err
		}
		if count > 0 {
			// There may be more of them soon.
			pause = minTxnPause
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
		pause = min(2*pause, maxTxnPause)
	}
	return answered, nil
}

// answerTxnChecks asks the broker for questions, and answers those that are
// there. It returns how many answers the broker has taken.
func (c *Client) answerTxnChecks(ctx context.Context, check func(txn string) TxnDecision) (int, error) {
	// The broker only sends questions after a reply.
	if err := c.pingForTxnChecks(ctx); err != nil {
		return 0, err
	}
	open := c.txnChecks
	c.txnChecks = nil
	answered := 0
	var err error
	for len(open) > 0 && err == nil && ctx.Err() == nil {
		// Answers that arrive together share a sync of the broker's disk.
		var answers []byte
		count := 0
		for start := time.Now(); count < len(open) && (count == 0 || time.Since(start) < txnAnswerDelay); count++ {
			if answers, err = appendTxnAnswer(answers, open[count], check(open[count])); err != nil {
				return answered, err
			}
		}
		var taken int
		taken, err = c.sendTxnAnswers(ctx, answers, count)
		answered += taken
		open = open[count:]
	}
	// The next call answers the others.
	c.txnChecks = append(open, c.txnChecks...)
	return answered, err
}

func (c *Client) pingForTxnChecks(ctx context.Context) error {
	ctx, cancel := withTxnReplyTime(ctx)
	defer cancel()
	if err := c.Ping(ctx); err != nil {
		return err
	}
	return c.setAsideBuffered()
}

// sendTxnAnswers sends so many answers to questions about transactions. It
// returns how many of them the broker has taken, and the first refusal.
func (c *Client) sendTxnAnswers(ctx context.Context, answers []byte, count int) (int, error) {
	ctx, cancel := withTxnReplyTime(ctx)
	defer cancel()
	taken := 0
	var refusal error
	err := c.exchange(ctx, answers, count, func(int) error {
		err := c.expectTag(ctx, wire.TagOk)
		if err != nil && c.broken != nil {
			return err
		}
		if err == nil {
			taken++
		} else if refusal == nil {
			refusal = err
		}
		return nil
	})
	if err != nil {
		return taken, err
	}
	return taken, refusal
}

// withTxnReplyTime returns the context for a request of RunTransactionListener.
func withTxnReplyTime(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), txnReplyTime)
}

func appendTxnAnswer(dst []byte, txn string, decision TxnDecision) ([]byte, error) {
	body, err := wire.AppendTxnCheckResult(nil, &wire.TxnCheckResultBody{
		TxnID:    []byte(txn),
		Decision: byte(decision),
	})
	if err != nil {
		return dst, err
	}
	return wire.AppendFrame(dst, wire.TagTxnCheckResult, body)
}

// sendTxnName sends a request that has only the id of a transaction, or the name
// of a group of producers.
func (c *Client) sendTxnName(ctx context.Context, tag byte, name string) error {
	if err := checkTxnName(name); err != nil {
		return err
	}
	body, err := wire.AppendTxnName(nil, []byte(name))
	if err != nil {
		return err
	}
	return c.send(ctx, tag, body)
}

func checkTxnName(name string) error {
	if name == "" || len(name) > wire.MaxTxnNameLen {
		return fmt.Errorf("ironbus: the id of a transaction and the name of a group of producers need 1 to %d bytes", wire.MaxTxnNameLen)
	}
	return nil
}

// noteTxnCheck keeps a question of the broker for RunTransactionListener.
func (c *Client) noteTxnCheck(body []byte) error {
	txn, err := wire.DecodeTxnName(body)
	if err != nil {
		return c.fail(err)
	}
	// The broker repeats a question until it has an answer.
	if len(c.txnChecks) < maxTxnChecks && !slices.Contains(c.txnChecks, string(txn)) {
		c.txnChecks = append(c.txnChecks, string(txn))
	}
	return nil
}

// forgetTxn drops the question about a transaction that this client has ended.
func (c *Client) forgetTxn(txn string) {
	c.txnChecks = slices.DeleteFunc(c.txnChecks, func(open string) bool { return open == txn })
}
