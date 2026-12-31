package wire

import (
	"encoding/binary"
	"math"
)

// StreamWireBodyVersion is the version of the explicit-stream-id verb bodies
// (StreamDeclare / StreamInfo / PubTo / SubTo) and the subject-addressed verb
// bodies (BindSubject / PubSubject / SubSubject).
const StreamWireBodyVersion = 1

// MaxStreamIDLen is the hard wire-boundary cap on a stream-id (and subject /
// pattern) byte length, enforced at decode time BEFORE the bytes are taken.
const MaxStreamIDLen = 1024

// MaxPubToSubjectLen is how many bytes PubToBody.Subject can have.
const MaxPubToSubjectLen = 4096

// noAfter stands for a PubToBody without After, if there is a field after that.
const noAfter = math.MaxUint64

// readCapped reads a u16-length-prefixed field enforcing MaxStreamIDLen.
func readCapped(r *reader) ([]byte, error) {
	n, err := r.u16()
	if err != nil {
		return nil, err
	}
	if int(n) > MaxStreamIDLen {
		return nil, ErrBadLength
	}
	return r.take(int(n))
}

// appendBlock encodes what all bodies here begin with: the version, a length,
// and as many bytes. These are the fields, each with its length before it, and
// then tail, which only newer clients and brokers know.
func appendBlock(dst, tail []byte, fields ...[]byte) ([]byte, error) {
	length := len(tail)
	for _, field := range fields {
		length += 2 + len(field)
	}
	if length > 0xFFFF {
		return dst, ErrFieldTooLarge
	}
	dst = append(dst, StreamWireBodyVersion)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(length))
	for _, field := range fields {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(field)))
		dst = append(dst, field...)
	}
	return append(dst, tail...), nil
}

// readBlock returns what is in the block that a body begins with, and what
// comes after the block.
func readBlock(body []byte) (block *reader, rest []byte, err error) {
	r := &reader{buf: body}
	version, err := r.u8()
	if err != nil {
		return nil, nil, err
	}
	if version != StreamWireBodyVersion {
		return nil, nil, &BadVersionError{Version: version}
	}
	length, err := r.u16()
	if err != nil {
		return nil, nil, err
	}
	fields, err := r.take(int(length))
	if err != nil {
		return nil, nil, err
	}
	return &reader{buf: fields}, r.rest(), nil
}

// StreamDeclareBody creates a stream (tag 28), with partitions or priority
// levels if there are more than one.
type StreamDeclareBody struct {
	StreamID []byte
	// Partitions is how many partitions it has, or priority levels if
	// HasPriorities is set. 0 and 1 mean a stream without them.
	Partitions    uint32
	HasPriorities bool
}

// AppendStreamDeclare encodes a StreamDeclare body onto dst.
func AppendStreamDeclare(dst []byte, b *StreamDeclareBody) ([]byte, error) {
	var tail []byte
	if b.Partitions > 1 || b.HasPriorities {
		tail = binary.LittleEndian.AppendUint32(tail, b.Partitions)
	}
	if b.HasPriorities {
		tail = append(tail, 1)
	}
	return appendBlock(dst, tail, b.StreamID)
}

// DecodeStreamDeclare decodes a StreamDeclare body.
func DecodeStreamDeclare(body []byte) (*StreamDeclareBody, error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	streamID, err := readCapped(fr)
	if err != nil {
		return nil, err
	}
	partitions, _ := fr.u32()
	priority, _ := fr.u8()
	return &StreamDeclareBody{
		StreamID:      streamID,
		Partitions:    max(partitions, 1),
		HasPriorities: priority != 0,
	}, nil
}

// AppendStreamInfoRequest encodes a StreamInfo REQUEST body (tag 29) onto dst.
// If wantsHistory is set, it asks for the id of the stream's history, too.
func AppendStreamInfoRequest(dst []byte, streamID []byte, wantsHistory bool) ([]byte, error) {
	var tail []byte
	if wantsHistory {
		tail = []byte{1}
	}
	return appendBlock(dst, tail, streamID)
}

// DecodeStreamInfoRequest decodes a StreamInfo REQUEST body.
func DecodeStreamInfoRequest(body []byte) (streamID []byte, wantsHistory bool, err error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, false, err
	}
	streamID, err = readCapped(fr)
	if err != nil {
		return nil, false, err
	}
	flags, _ := fr.u8()
	return streamID, flags&1 != 0, nil
}

// StreamInfoResponse is the broker's reply to a StreamInfo query. A broker of
// version 0.1.0 sends only Exists and Head, and then the others are 0.
type StreamInfoResponse struct {
	Exists        bool
	Head          uint64
	Earliest      uint64
	Partitions    uint32
	HasPriorities bool
	// History is the id of the stream's history, with historyLen bytes, or empty
	// if the client has not asked for it, or if the broker cannot say.
	History []byte
}

const historyLen = 16

// AppendStreamInfoResponse encodes a StreamInfo RESPONSE body onto dst.
func AppendStreamInfoResponse(dst []byte, resp *StreamInfoResponse) []byte {
	dst = append(dst, StreamWireBodyVersion)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(1+8+8+4+1+len(resp.History)))
	dst = append(dst, boolByte(resp.Exists))
	dst = binary.LittleEndian.AppendUint64(dst, resp.Head)
	dst = binary.LittleEndian.AppendUint64(dst, resp.Earliest)
	dst = binary.LittleEndian.AppendUint32(dst, resp.Partitions)
	dst = append(dst, boolByte(resp.HasPriorities))
	return append(dst, resp.History...)
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

// DecodeStreamInfoResponse decodes a StreamInfo RESPONSE body. What the broker
// did not send is 0.
func DecodeStreamInfoResponse(body []byte) (*StreamInfoResponse, error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	exists, _ := fr.u8()
	head, _ := fr.u64()
	earliest, _ := fr.u64()
	partitions, _ := fr.u32()
	priorities, _ := fr.u8()
	history, _ := fr.take(historyLen)
	return &StreamInfoResponse{
		Exists:        exists == 1,
		Head:          head,
		Earliest:      earliest,
		Partitions:    partitions,
		HasPriorities: priorities == 1,
		History:       history,
	}, nil
}

// PubToBody is a publish to a named stream (tag 30): the stream id prefix then
// the verbatim PubBody bytes as the remainder after the declared block.
type PubToBody struct {
	StreamID []byte
	// Priority says which level of a stream with priority levels the message
	// goes to. 0 is the lowest one. Other streams ignore it.
	Priority uint8
	// After is for a message with a number that leaves some out: the number of
	// the producer's message before it.
	After *uint64
	// Subject is the subject of the message. Empty means that it has none.
	Subject []byte
	// PubBodyBytes is the verbatim PUB body tail, encoded/decoded with
	// AppendPub / DecodePub (the publish body codec is shared unchanged).
	PubBodyBytes []byte
}

// AppendPubTo encodes a PubTo body onto dst.
func AppendPubTo(dst []byte, b *PubToBody) ([]byte, error) {
	if len(b.Subject) > MaxPubToSubjectLen {
		return dst, ErrFieldTooLarge
	}
	// Each of these fields needs all of those before it.
	hasSubject := len(b.Subject) != 0
	hasAfter := b.After != nil || hasSubject
	var tail []byte
	if b.Priority != 0 || hasAfter {
		tail = append(tail, b.Priority)
	}
	if hasAfter {
		after := uint64(noAfter)
		if b.After != nil {
			after = *b.After
		}
		tail = binary.LittleEndian.AppendUint64(tail, after)
	}
	if hasSubject {
		tail = binary.LittleEndian.AppendUint16(tail, uint16(len(b.Subject)))
		tail = append(tail, b.Subject...)
	}
	dst, err := appendBlock(dst, tail, b.StreamID)
	if err != nil {
		return dst, err
	}
	return append(dst, b.PubBodyBytes...), nil
}

// DecodePubTo decodes a PubTo body into its stream id and verbatim PUB tail.
func DecodePubTo(body []byte) (*PubToBody, error) {
	fr, rest, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	streamID, err := readCapped(fr)
	if err != nil {
		return nil, err
	}
	to := &PubToBody{StreamID: streamID, PubBodyBytes: rest}
	to.Priority, _ = fr.u8()
	if !fr.atEnd() {
		after, err := fr.u64()
		if err != nil {
			return nil, err
		}
		to.After = &after
	}
	if !fr.atEnd() {
		to.Subject, err = fr.varField()
		if err != nil {
			return nil, err
		}
		if len(to.Subject) > MaxPubToSubjectLen {
			return nil, ErrBadLength
		}
		if *to.After == noAfter {
			to.After = nil
		}
	}
	return to, nil
}

// Bits of the flags of a SubTo.
const (
	// SubToFlagEphemeral: the group is ephemeral.
	SubToFlagEphemeral = 0b0000_0001
	// SubToFlagOnlyNew: a new group starts at the end of the stream.
	SubToFlagOnlyNew = 0b0000_0100
)

// SubToBody is a subscribe to a named stream's work-group (tag 31).
type SubToBody struct {
	StreamID []byte
	Group    []byte
	// Partition says which partition to read, nil in a stream without any.
	Partition *uint32
	// Ephemeral asks for a group that goes with its last consumer.
	Ephemeral bool
	// OnlyNew asks for the new messages only, if the group is new.
	OnlyNew bool
}

// AppendSubTo encodes a SubTo body onto dst. The length of what follows the
// group says what it is: a partition has 4 bytes, and the flags have one, after
// the partition if there is one.
func AppendSubTo(dst []byte, b *SubToBody) ([]byte, error) {
	var tail []byte
	if b.Partition != nil {
		tail = binary.LittleEndian.AppendUint32(tail, *b.Partition)
	}
	var flags byte
	if b.Ephemeral {
		flags |= SubToFlagEphemeral
	}
	if b.OnlyNew {
		flags |= SubToFlagOnlyNew
	}
	if flags != 0 {
		tail = append(tail, flags)
	}
	return appendBlock(dst, tail, b.StreamID, b.Group)
}

// DecodeSubTo decodes a SubTo body.
func DecodeSubTo(body []byte) (*SubToBody, error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	streamID, err := readCapped(fr)
	if err != nil {
		return nil, err
	}
	group, err := fr.varField()
	if err != nil {
		return nil, err
	}
	b := &SubToBody{StreamID: streamID, Group: group}
	if partition, err := fr.u32(); err == nil {
		b.Partition = &partition
	}
	flags, _ := fr.u8()
	b.Ephemeral = flags&SubToFlagEphemeral != 0
	b.OnlyNew = flags&SubToFlagOnlyNew != 0
	return b, nil
}

// BindSubjectBody binds a subject PATTERN to a stream (tag 34).
type BindSubjectBody struct {
	StreamID []byte
	Pattern  []byte
}

// AppendBindSubject encodes a BindSubject body onto dst.
func AppendBindSubject(dst []byte, b *BindSubjectBody) ([]byte, error) {
	return appendBlock(dst, nil, b.StreamID, b.Pattern)
}

// DecodeBindSubject decodes a BindSubject body. Both fields are capped at
// MaxStreamIDLen, matching the Rust decoder.
func DecodeBindSubject(body []byte) (*BindSubjectBody, error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	streamID, err := readCapped(fr)
	if err != nil {
		return nil, err
	}
	pattern, err := readCapped(fr)
	if err != nil {
		return nil, err
	}
	return &BindSubjectBody{StreamID: streamID, Pattern: pattern}, nil
}

// PubSubjectBody is a publish by subject (tag 35): the subject prefix then the
// verbatim PubBody bytes as the remainder.
type PubSubjectBody struct {
	Subject      []byte
	PubBodyBytes []byte
}

// AppendPubSubject encodes a PubSubject body onto dst.
func AppendPubSubject(dst []byte, b *PubSubjectBody) ([]byte, error) {
	dst, err := appendBlock(dst, nil, b.Subject)
	if err != nil {
		return dst, err
	}
	return append(dst, b.PubBodyBytes...), nil
}

// DecodePubSubject decodes a PubSubject body.
func DecodePubSubject(body []byte) (*PubSubjectBody, error) {
	inner, err := DecodePubTo(body)
	if err != nil {
		return nil, err
	}
	return &PubSubjectBody{Subject: inner.StreamID, PubBodyBytes: inner.PubBodyBytes}, nil
}

// SubSubjectBody is a subscribe by subject (tag 36): a literal or wildcard
// subject plus the work-group name.
type SubSubjectBody struct {
	Subject []byte
	Group   []byte
}

// AppendSubSubject encodes a SubSubject body onto dst.
func AppendSubSubject(dst []byte, b *SubSubjectBody) ([]byte, error) {
	return appendBlock(dst, nil, b.Subject, b.Group)
}

// DecodeSubSubject decodes a SubSubject body.
func DecodeSubSubject(body []byte) (*SubSubjectBody, error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	subject, err := readCapped(fr)
	if err != nil {
		return nil, err
	}
	group, err := fr.varField()
	if err != nil {
		return nil, err
	}
	return &SubSubjectBody{Subject: subject, Group: group}, nil
}
