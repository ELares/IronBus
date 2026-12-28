package wire

import (
	"encoding/binary"
	"math"
)

// The times of a message are in front of its headers: four letters and a
// little-endian u64 of milliseconds for each, the TTL first.
const (
	ttlMark   = "TTL1"
	delayMark = "DLY1"
	// The broker replaces the delay by the time when it is over.
	dueMark = "DUE1"
	timeLen = 12
)

// WithTimes puts a delay and a TTL in front of the headers of a message. 0
// stands for none.
func WithTimes(headers []byte, delayMS, ttlMS uint64) []byte {
	if delayMS == 0 && ttlMS == 0 {
		return headers
	}
	out := make([]byte, 0, 2*timeLen+len(headers))
	if ttlMS != 0 {
		out = binary.LittleEndian.AppendUint64(append(out, ttlMark...), ttlMS)
	}
	if delayMS != 0 {
		out = binary.LittleEndian.AppendUint64(append(out, delayMark...), delayMS)
	}
	return append(out, headers...)
}

// SplitTimes takes the times off the headers that the broker has stored. It
// returns when the message was due and when it expires, or 0 for none.
func SplitTimes(headers []byte, timestampMS uint64) (own []byte, dueAtMS, expiresAtMS uint64) {
	own = headers
	take := func(mark string) uint64 {
		if len(own) < timeLen || string(own[:len(mark)]) != mark {
			return 0
		}
		ms := binary.LittleEndian.Uint64(own[len(mark):timeLen])
		own = own[timeLen:]
		return ms
	}
	if ttl := take(ttlMark); ttl > math.MaxUint64-timestampMS {
		expiresAtMS = math.MaxUint64
	} else if ttl != 0 {
		expiresAtMS = timestampMS + ttl
	}
	dueAtMS = take(dueMark)
	return own, dueAtMS, expiresAtMS
}
