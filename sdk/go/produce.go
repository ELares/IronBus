package ironbus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// Produce ack levels (the Cassandra-style produce ack spectrum, #494/#499).
const (
	// AckLevelNone (level 0): fire-and-forget. The producer never waits and
	// accepts loss by contract.
	AckLevelNone uint8 = 0
	// AckLevelServer (level 1): a PubAck once the record is durably accepted.
	// The default.
	AckLevelServer uint8 = 1
	// AckLevelServerAndClient (level 2): the level is recorded on the wire so
	// the broker completes the produce only once a consumer acked it. The MVP
	// returns at the durability ack and does not await the out-of-band
	// ProduceConfirm.
	AckLevelServerAndClient uint8 = 2
)

// Message is a message to produce.
type Message struct {
	// Key is the optional routing/ordering key.
	Key []byte
	// Headers is the optional opaque headers blob.
	Headers []byte
	// Payload is the message payload.
	Payload []byte
	// TimestampMS is the producer timestamp (milliseconds since the Unix
	// epoch). Zero means "now".
	TimestampMS uint64
	// Delay is how long no consumer group gets the message. It begins when the
	// broker stores the message. The broker refuses more than its
	// --max-delay-ms, which is 3 days by default (ErrCodeDelayTooLong).
	//
	// A group gets the messages of a stream in their order, so those after
	// this one wait as long as it does. If some have to wait and others not,
	// use a stream of their own for them.
	Delay time.Duration
	// TTL is how long consumer groups can get the message, from its timestamp
	// on. Zero means no limit. A shorter --default-message-ttl-ms of the broker
	// comes first.
	TTL time.Duration
}

// Dedup is the opt-in effectively-once produce metadata (#33): the broker
// deduplicates on MsgID within the producer's window; Epoch fences a zombie
// session; Seq (optional) is the Kafka-style idempotent-producer sequence.
// With Seq, MsgID does not matter: the broker recognises a message by its
// number, also after a restart or a crash.
type Dedup struct {
	ProducerID []byte
	Epoch      uint64
	MsgID      []byte
	Seq        *uint64
}

// ProduceAck is a produce acknowledgement: the assigned durable offset, and
// whether it was a benign dedup hit (the broker appended no second copy and
// returned the ORIGINAL offset, or with Seq that of the producer's last
// message).
type ProduceAck struct {
	Offset    uint64
	Duplicate bool
}

func (m *Message) timestamp() uint64 {
	if m.TimestampMS != 0 {
		return m.TimestampMS
	}
	return uint64(time.Now().UnixMilli())
}

// headers returns the headers with the times in front of them.
func (m *Message) headers() ([]byte, error) {
	if m.Delay < 0 || m.TTL < 0 {
		return nil, errors.New("ironbus: the Delay and the TTL of a message cannot be negative")
	}
	// Rather a bit later than too early.
	millis := func(d time.Duration) uint64 {
		ms := d / time.Millisecond
		if d%time.Millisecond != 0 {
			ms++
		}
		return uint64(ms)
	}
	return wire.WithTimes(m.Headers, millis(m.Delay), millis(m.TTL)), nil
}

// Produce publishes a message at-least-once (ack level 1) and returns the
// assigned durable offset.
func (c *Client) Produce(ctx context.Context, m *Message) (uint64, error) {
	ack, err := c.produceBody(ctx, wire.TagPub, nil, m, nil, AckLevelServer)
	if err != nil {
		return 0, err
	}
	return ack.Offset, nil
}

// ProduceWithAckLevel publishes a message at the given ack level. Level 0 is
// fire-and-forget: no reply is read and the returned offset is zero. Levels 1
// and 2 return at the durability ack. A level above 2 is rejected with a
// *InvalidAckLevelError (never silently folded to another level).
func (c *Client) ProduceWithAckLevel(ctx context.Context, m *Message, level uint8) (uint64, error) {
	if level > AckLevelServerAndClient {
		return 0, &InvalidAckLevelError{Level: level}
	}
	if level == AckLevelNone {
		return 0, c.ProduceFireAndForget(ctx, m)
	}
	ack, err := c.produceBody(ctx, wire.TagPub, nil, m, nil, level)
	if err != nil {
		return 0, err
	}
	return ack.Offset, nil
}

// ProduceDedup publishes with the opt-in dedup block. A retried publish whose
// MsgID was already seen returns the ORIGINAL offset with Duplicate = true; it
// is never an error.
func (c *Client) ProduceDedup(ctx context.Context, m *Message, d Dedup) (ProduceAck, error) {
	return c.produceBody(ctx, wire.TagPub, nil, m, &d, AckLevelServer)
}

// ProduceWindow publishes a WINDOW of messages PIPELINED (#450): no Pub frame
// waits for the ack of the one before it, so the broker's group commit covers the
// whole window with ONE fdatasync instead of one per message. It is the
// single-connection durable-throughput lever the awaited Produce cannot reach
// (Produce keeps one record in flight at a time). Size the window for your
// workload: a larger window amortizes more, at the cost of more un-acked records
// in flight (re-delivered, never lost, on a crash).
//
// Replies are FIFO in frame order — the Nth returned ack belongs to the Nth
// message — and every ack keeps its at-least-once meaning: the record is
// fsync-durable before the ack exists. Each message is produced at ack level 1
// (durable); fire-and-forget and per-message dedup are not part of this path.
//
// On a per-slot server rejection (a typed *ServerError), the REMAINING replies
// are still drained (one reply per message, so the connection stays framed and
// usable) and the FIRST such error is returned. An IO, unexpected-frame, or
// malformed-reply error is terminal: it aborts immediately and the connection is
// broken (drop it). An empty window returns nil without touching the wire.
func (c *Client) ProduceWindow(ctx context.Context, messages []*Message) ([]ProduceAck, error) {
	window := make([]Outgoing, len(messages))
	for i, m := range messages {
		window[i].Message = m
	}
	results, err := c.ProduceWindowTo(ctx, window)
	if err != nil {
		return nil, err
	}
	var acks []ProduceAck
	for _, result := range results {
		if result.Err != nil {
			return nil, result.Err
		}
		acks = append(acks, result.ProduceAck)
	}
	return acks, nil
}

// Outgoing is a message of a window, and where it goes (ProduceWindowTo).
type Outgoing struct {
	// Stream is the name of the stream, as with ProduceTo. The empty name is the
	// default stream.
	Stream string
	// Priority is the level in a stream with priority levels, as with
	// ProduceToWithPriority.
	Priority uint8
	// Subject is the subject of the message. If there is no Stream, the message
	// goes to where the subject leads to, as with ProduceSubject, and Priority and
	// After have to be empty.
	//
	// Otherwise the message goes to that stream, wherever the subject leads to.
	// This needs a broker that knows it (Info.StreamAndSubject). An older one
	// would store the message without its subject, so the error is ErrOldBroker
	// then.
	Subject string
	// Message is the message itself.
	Message *Message
	// Dedup is the message's number or ID, as with ProduceDedup. Nil means that
	// it has none.
	Dedup *Dedup
	// After is for a message whose number (Dedup.Seq) leaves some out: the
	// number of the producer's message before it. Nil means the one directly
	// before.
	//
	// So a program can copy a stream to another broker, with the offsets of the
	// messages as their numbers. The offsets of those that the first stream has
	// deleted are left out. Then no message is there twice, and none is missing,
	// also if the program starts again or an answer gets lost.
	//
	// If the stream does not have the message before this one, the broker refuses
	// it (ErrCodeOutOfOrderSequence) and says which number comes next
	// (ServerError.ExpectedNumber). That is 0 if it knows nothing of the
	// producer, for example because the stream is new. So the first message of a
	// producer has no After. A broker of an older version does not know this. It
	// refuses the first message after numbers that are left out.
	After *uint64
}

// request encodes the request that publishes the message, and returns its tag.
func (c *Client) request(o *Outgoing) (byte, []byte, error) {
	message, err := c.encodePub(o.Message, o.Dedup, AckLevelServer, false)
	if err != nil {
		return 0, nil, err
	}
	switch {
	case o.Subject != "" && o.Stream == "":
		if o.Priority != 0 || o.After != nil {
			return 0, nil, errors.New("ironbus: a message with a subject needs a stream if it has a priority or leaves numbers out")
		}
		prefix, err := subjectPrefix(o.Subject)
		return wire.TagPubSubject, append(prefix, message...), err
	case o.Subject != "" && !c.info.StreamAndSubject:
		return 0, nil, fmt.Errorf("%w for a message with a stream and a subject", ErrOldBroker)
	case o.Stream != "" || o.Priority != 0 || o.After != nil:
		to := wire.PubToBody{
			StreamID: []byte(o.Stream),
			Priority: o.Priority,
			After:    o.After,
			Subject:  []byte(o.Subject),
		}
		prefix, err := wire.AppendPubTo(nil, &to)
		return wire.TagPubTo, append(prefix, message...), err
	default:
		return wire.TagPub, message, nil
	}
}

// WindowResult says what became of a message of a window (ProduceWindowTo).
type WindowResult struct {
	// ProduceAck says where the message is, if Err is nil.
	ProduceAck
	// Err is why the broker has not stored the message, a *ServerError. Nil if it
	// has.
	Err error
}

// ProduceWindowTo publishes many messages at once, each to a stream, a priority
// level or a subject of its own. No message waits for the answer to the one
// before it, so the broker can store many of them with one sync of the disk.
//
// The results are those of the messages, in their order. A message that the
// broker refuses does not concern the others. Messages for the same stream keep
// their order.
//
// If a message cannot be encoded, this returns an error and has sent none of
// them. Any other error means that the connection is broken. The broker may have
// stored some of the messages then.
func (c *Client) ProduceWindowTo(ctx context.Context, messages []Outgoing) ([]WindowResult, error) {
	if c.broken != nil {
		return nil, c.broken
	}
	if len(messages) == 0 {
		return nil, nil
	}

	// All requests go out with one write. So the broker gets them with few reads
	// and can store them together.
	c.wbuf = c.wbuf[:0]
	for i := range messages {
		tag, body, err := c.request(&messages[i])
		if err != nil {
			return nil, err
		}
		c.wbuf, err = wire.AppendFrame(c.wbuf, tag, body)
		if err != nil {
			return nil, err
		}
	}
	// There is one reply for each message, in their order.
	results := make([]WindowResult, len(messages))
	err := c.exchange(ctx, c.wbuf, len(messages), func(i int) error {
		ack, err := c.readPubReply(ctx)
		if err != nil && c.broken != nil {
			return err
		}
		results[i] = WindowResult{ProduceAck: ack, Err: err}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

// exchange writes some requests at once, and calls read for each of their
// replies. read only returns an error if the connection is broken.
func (c *Client) exchange(ctx context.Context, requests []byte, replies int, read func(i int) error) error {
	restore, err := deadlineFromContext(ctx, c.conn.SetWriteDeadline)
	if err != nil {
		return err
	}
	defer restore()
	// The broker answers while it reads, and once its unread replies fill the
	// socket buffers it stops reading. So the replies are drained while the
	// requests are written: writing all of them first could leave the two sides
	// waiting for each other.
	written := make(chan error, 1)
	go func() {
		_, err := c.conn.Write(requests)
		written <- err
	}()
	for i := range replies {
		if err := read(i); err != nil {
			// The write may still be stuck, so end it, and wait until it has let go of
			// the requests.
			_ = c.conn.SetWriteDeadline(time.Now())
			<-written
			return err
		}
	}
	if err := <-written; err != nil {
		// A short or failed write leaves the peer mid-frame: terminal.
		return c.fail(fmt.Errorf("ironbus: write: %w", err))
	}
	return nil
}

// ProduceFireAndForget publishes at level 0 (QoS-0): the broker may shed the
// produce under load and never replies. Loss is accepted by contract.
func (c *Client) ProduceFireAndForget(ctx context.Context, m *Message) error {
	body, err := c.encodePub(m, nil, AckLevelNone, true)
	if err != nil {
		return err
	}
	return c.send(ctx, wire.TagPub, body)
}

// encodePub builds a PUB body with the ack level bits and optional dedup block.
func (c *Client) encodePub(m *Message, d *Dedup, level uint8, fireAndForget bool) ([]byte, error) {
	var dedup *wire.PubDedup
	if d != nil {
		dedup = &wire.PubDedup{
			ProducerID: d.ProducerID,
			Epoch:      d.Epoch,
			MsgID:      d.MsgID,
			Seq:        d.Seq,
		}
	}
	headers, err := m.headers()
	if err != nil {
		return nil, err
	}
	return wire.AppendPub(nil, &wire.PubBody{
		Flags:         wire.WithAckLevelBits(0, level),
		TimestampMS:   m.timestamp(),
		Key:           m.Key,
		Headers:       headers,
		Dedup:         dedup,
		FireAndForget: fireAndForget,
		Payload:       m.Payload,
	})
}

// produceBody sends one awaited publish (Pub, PubTo, or PubSubject: prefix is
// the verb's stream/subject prefix bytes, nil for a plain Pub) and reads its
// PubAck / PubAckDuplicate / Err reply.
func (c *Client) produceBody(ctx context.Context, tag byte, prefix []byte, m *Message, d *Dedup, level uint8) (ProduceAck, error) {
	pubBody, err := c.encodePub(m, d, level, false)
	if err != nil {
		return ProduceAck{}, err
	}
	body := pubBody
	if prefix != nil {
		body = append(append([]byte(nil), prefix...), pubBody...)
	}
	if err := c.send(ctx, tag, body); err != nil {
		return ProduceAck{}, err
	}
	return c.readPubReply(ctx)
}

// readPubReply reads a produce reply: PubAck (fresh), PubAckDuplicate (benign
// dedup hit), or Err (typed rejection).
func (c *Client) readPubReply(ctx context.Context) (ProduceAck, error) {
	tag, body, err := c.readReply(ctx)
	if err != nil {
		return ProduceAck{}, err
	}
	switch tag {
	case wire.TagPubAck, wire.TagPubAckDuplicate:
		offset, err := wire.DecodePubAck(body)
		if err != nil {
			return ProduceAck{}, c.fail(err)
		}
		return ProduceAck{Offset: offset, Duplicate: tag == wire.TagPubAckDuplicate}, nil
	case wire.TagErr:
		code, message := wire.DecodeErrBody(body)
		return ProduceAck{}, &ServerError{Code: code, Message: message}
	default:
		return ProduceAck{}, c.fail(&UnexpectedFrameError{Tag: tag})
	}
}
