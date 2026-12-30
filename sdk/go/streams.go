package ironbus

import (
	"context"
	"fmt"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// StreamInfo is what the broker knows about a stream (QueryStream).
type StreamInfo struct {
	// Exists reports whether the stream has been declared (or produced to).
	// The default stream "" always exists.
	Exists bool
	// Head is the offset after its last message. It is 0 if the stream has
	// partitions or priority levels, because each of them counts its messages
	// itself.
	Head uint64
	// Earliest is the offset of its first message that has not been deleted,
	// the same as Head if it holds none.
	Earliest uint64
	// Partitions is how many partitions it has, or priority levels if
	// HasPriorities is set. It is 1 for a stream without them, and 0 if the
	// stream does not exist, or if the broker is too old to say (0.1.0).
	Partitions uint32
	// HasPriorities says whether it has priority levels.
	HasPriorities bool
}

// DeclareStream creates-or-ensures a named stream (idempotent). The empty name
// is rejected by the broker: the default stream always exists and is never
// declared. Requires the streams capability (on by default; see
// Config.NoStreams).
func (c *Client) DeclareStream(ctx context.Context, stream string) error {
	return c.declare(ctx, &wire.StreamDeclareBody{StreamID: []byte(stream)})
}

// DeclarePartitionedStream creates a stream with partitions, 1 to 4,096.
// Nothing happens if it exists already with as many.
//
// Each message goes to one of them: those with the same key always to the same
// one, and those without a key to each in turn. The order of the messages is
// kept within a partition. So several consumers can read a stream at the same
// time, one partition each (SubscribeToPartition), and still get the messages
// of a key in their order. The number of partitions never changes, because the
// messages of a key would move to another one.
func (c *Client) DeclarePartitionedStream(ctx context.Context, stream string, partitions uint32) error {
	return c.declare(ctx, &wire.StreamDeclareBody{
		StreamID:   []byte(stream),
		Partitions: partitions,
	})
}

// DeclarePriorityStream creates a stream with priority levels, 2 to 256.
// Nothing happens if it exists already with as many. ProduceToWithPriority says
// which level a message goes to, and a consumer (SubscribeTo) gets those of the
// highest level first.
func (c *Client) DeclarePriorityStream(ctx context.Context, stream string, levels uint32) error {
	return c.declare(ctx, &wire.StreamDeclareBody{
		StreamID:      []byte(stream),
		Partitions:    levels,
		HasPriorities: true,
	})
}

func (c *Client) declare(ctx context.Context, b *wire.StreamDeclareBody) error {
	body, err := wire.AppendStreamDeclare(nil, b)
	if err != nil {
		return err
	}
	if err := c.send(ctx, wire.TagStreamDeclare, body); err != nil {
		return err
	}
	return c.expectTag(ctx, wire.TagOk)
}

// QueryStream asks what the broker knows about a stream, which does not have
// to exist.
func (c *Client) QueryStream(ctx context.Context, stream string) (StreamInfo, error) {
	resp, err := c.askAbout(ctx, stream, false)
	if err != nil {
		return StreamInfo{}, err
	}
	return StreamInfo{
		Exists:        resp.Exists,
		Head:          resp.Head,
		Earliest:      resp.Earliest,
		Partitions:    resp.Partitions,
		HasPriorities: resp.HasPriorities,
	}, nil
}

// StreamHistory asks for the id of the history of a stream. As long as it stays
// the same, an offset of the stream always means the same message.
//
// This is for a program that keeps offsets itself, for example because it
// copies the stream to another place. Messages that it has seen can get lost,
// and then others get their offsets, for example if the broker is restored from
// a backup, or if the stream is removed and made again. Then the id is another
// one. docs/CONTRACTS.md says when else it changes. A program that keeps offsets
// asks each time it has connected, and compares the id with the one that it has
// saved with the offset.
//
// ok is false if the broker cannot say: there is no such stream, it has
// partitions or priority levels, or the version of the broker is too old.
func (c *Client) StreamHistory(ctx context.Context, stream string) (id [16]byte, ok bool, err error) {
	resp, err := c.askAbout(ctx, stream, true)
	if err != nil {
		return id, false, err
	}
	ok = copy(id[:], resp.History) == len(id)
	return id, ok, nil
}

func (c *Client) askAbout(ctx context.Context, stream string, wantsHistory bool) (*wire.StreamInfoResponse, error) {
	body, err := wire.AppendStreamInfoRequest(nil, []byte(stream), wantsHistory)
	if err != nil {
		return nil, err
	}
	if err := c.send(ctx, wire.TagStreamInfo, body); err != nil {
		return nil, err
	}
	tag, reply, err := c.readReply(ctx)
	if err != nil {
		return nil, err
	}
	switch tag {
	case wire.TagStreamInfo:
		resp, err := wire.DecodeStreamInfoResponse(reply)
		if err != nil {
			return nil, c.fail(err)
		}
		return resp, nil
	case wire.TagErr:
		code, message := wire.DecodeErrBody(reply)
		return nil, &ServerError{Code: code, Message: message}
	default:
		return nil, c.fail(&UnexpectedFrameError{Tag: tag})
	}
}

// ProduceTo publishes a message to a NAMED stream (the stream-addressed twin
// of Produce). The empty stream name routes to the default stream. The broker
// declares the stream on first produce.
func (c *Client) ProduceTo(ctx context.Context, stream string, m *Message) (ProduceAck, error) {
	return c.ProduceToWithPriority(ctx, stream, 0, m)
}

// ProduceToWithPriority does what ProduceTo does for a stream with priority
// levels (DeclarePriorityStream). The lowest level is 0. A priority above the
// highest level means the highest one. Other streams ignore it.
func (c *Client) ProduceToWithPriority(ctx context.Context, stream string, priority uint8, m *Message) (ProduceAck, error) {
	prefix, err := streamPrefix(stream, priority)
	if err != nil {
		return ProduceAck{}, err
	}
	return c.produceBody(ctx, wire.TagPubTo, prefix, m, nil, AckLevelServer)
}

// ProduceToDedup does what ProduceTo does for a message with a number (d.Seq)
// of its producer: the broker stores it only once, also after a restart or a
// crash, and Duplicate says whether it was there already. The producer counts
// its messages separately for each stream. A MsgID does the same for as long
// as the broker remembers it, which is until a restart at the most. So do
// numbers in a stream with partitions or priority levels, and in all named
// streams of a broker in the shared-WAL mode.
func (c *Client) ProduceToDedup(ctx context.Context, stream string, m *Message, d Dedup) (ProduceAck, error) {
	prefix, err := streamPrefix(stream, 0)
	if err != nil {
		return ProduceAck{}, err
	}
	return c.produceBody(ctx, wire.TagPubTo, prefix, m, &d, AckLevelServer)
}

// SubscribeTo joins a NAMED stream's own work-group: the connection's
// subsequent Fetch/Ack are bound to that stream (the same group name in two
// streams is two unrelated cursors). The stream must already exist.
func (c *Client) SubscribeTo(ctx context.Context, stream, group string) error {
	return c.SubscribeWith(ctx, stream, group, SubscribeOptions{})
}

// SubscribeOptions says how a consumer joins a group with SubscribeWith.
type SubscribeOptions struct {
	// Partition is the partition to read, in a stream that has partitions
	// (SubscribeToPartition).
	Partition *uint32
	// Ephemeral asks for a group that goes with its last consumer
	// (SubscribeEphemeral).
	Ephemeral bool
	// OnlyNew asks for the messages that are published from now on, if there is
	// no such group yet. Without it, a new group starts with the first message
	// that the stream still has.
	//
	// A group that is there goes on where it is, so a consumer can ask for this
	// each time it starts: it misses nothing that comes while it is away, unless
	// the group is ephemeral.
	OnlyNew bool
}

// SubscribeWith reads a stream from now on as a member of group, as options say.
// The empty stream name is the default stream. If the broker is too old for one
// of the options, this returns ErrOldBroker.
func (c *Client) SubscribeWith(ctx context.Context, stream, group string, options SubscribeOptions) error {
	if options.Ephemeral && !c.info.EphemeralGroups {
		return fmt.Errorf("%w for ephemeral groups", ErrOldBroker)
	}
	if options.OnlyNew && !c.info.OnlyNew {
		return fmt.Errorf("%w for a new group that starts with the new messages", ErrOldBroker)
	}
	body, err := wire.AppendSubTo(nil, &wire.SubToBody{
		StreamID:  []byte(stream),
		Group:     []byte(group),
		Partition: options.Partition,
		Ephemeral: options.Ephemeral,
		OnlyNew:   options.OnlyNew,
	})
	if err != nil {
		return err
	}
	if err := c.send(ctx, wire.TagSubTo, body); err != nil {
		return err
	}
	return c.expectTag(ctx, wire.TagOk)
}

// SubscribeEphemeral joins a group that goes with its last consumer: the broker
// saves nothing about it, so it is right for a consumer that makes a new group
// each time it starts. It begins with the first message that the stream still
// has; SubscribeWith can ask for the new ones only. The empty stream name is the
// default stream.
//
// The group needs a name. Consumers that join with the same one share the
// messages. The broker refuses the name of a group that is there to stay, with
// ErrCodeEphemeralGroupConflict.
func (c *Client) SubscribeEphemeral(ctx context.Context, stream, group string) error {
	return c.SubscribeWith(ctx, stream, group, SubscribeOptions{Ephemeral: true})
}

// SubscribeToPartition reads one partition of a stream from now on, as a member
// of group. The first partition has the number 0, and QueryStream says how many
// there are.
//
// The group has a position in each partition. A Client reads one of them at a
// time, so whoever wants to read all of them needs a Client for each. The broker
// does not share them out: the consumers have to agree on who reads which. If
// two of a group read the same one, each message goes to one of the two.
func (c *Client) SubscribeToPartition(ctx context.Context, stream string, partition uint32, group string) error {
	return c.SubscribeWith(ctx, stream, group, SubscribeOptions{Partition: &partition})
}

// streamPrefix encodes the version + field_len + stream-id prefix a PubTo body
// places before the verbatim PUB tail.
func streamPrefix(stream string, priority uint8) ([]byte, error) {
	return wire.AppendPubTo(nil, &wire.PubToBody{StreamID: []byte(stream), Priority: priority})
}
