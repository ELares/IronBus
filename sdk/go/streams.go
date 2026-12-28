package ironbus

import (
	"context"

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
	body, err := wire.AppendStreamInfoRequest(nil, []byte(stream))
	if err != nil {
		return StreamInfo{}, err
	}
	if err := c.send(ctx, wire.TagStreamInfo, body); err != nil {
		return StreamInfo{}, err
	}
	tag, reply, err := c.readReply(ctx)
	if err != nil {
		return StreamInfo{}, err
	}
	switch tag {
	case wire.TagStreamInfo:
		resp, err := wire.DecodeStreamInfoResponse(reply)
		if err != nil {
			return StreamInfo{}, c.fail(err)
		}
		return StreamInfo(*resp), nil
	case wire.TagErr:
		code, message := wire.DecodeErrBody(reply)
		return StreamInfo{}, &ServerError{Code: code, Message: message}
	default:
		return StreamInfo{}, c.fail(&UnexpectedFrameError{Tag: tag})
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
	return c.subscribeTo(ctx, &wire.SubToBody{StreamID: []byte(stream), Group: []byte(group)})
}

// SubscribeEphemeral joins a group that goes with its last consumer: the broker
// saves nothing about it, so it is right for a consumer that makes a new group
// each time it starts. It begins with the first message that the stream still
// has. The empty stream name is the default stream.
//
// The group needs a name. Consumers that join with the same one share the
// messages. The broker refuses the name of a group that is there to stay, with
// ErrCodeEphemeralGroupConflict.
func (c *Client) SubscribeEphemeral(ctx context.Context, stream, group string) error {
	// A broker that does not know ephemeral groups would keep this one.
	if !c.info.EphemeralGroups {
		return ErrNoEphemeralGroups
	}
	return c.subscribeTo(ctx, &wire.SubToBody{
		StreamID:  []byte(stream),
		Group:     []byte(group),
		Ephemeral: true,
	})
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
	return c.subscribeTo(ctx, &wire.SubToBody{
		StreamID:  []byte(stream),
		Group:     []byte(group),
		Partition: &partition,
	})
}

func (c *Client) subscribeTo(ctx context.Context, to *wire.SubToBody) error {
	body, err := wire.AppendSubTo(nil, to)
	if err != nil {
		return err
	}
	if err := c.send(ctx, wire.TagSubTo, body); err != nil {
		return err
	}
	return c.expectTag(ctx, wire.TagOk)
}

// streamPrefix encodes the version + field_len + stream-id prefix a PubTo body
// places before the verbatim PUB tail.
func streamPrefix(stream string, priority uint8) ([]byte, error) {
	return wire.AppendPubTo(nil, &wire.PubToBody{StreamID: []byte(stream), Priority: priority})
}
