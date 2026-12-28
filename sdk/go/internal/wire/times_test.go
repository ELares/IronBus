package wire

import (
	"bytes"
	"math"
	"testing"
)

// TestTimes makes sure that a consumer gets the times and the headers of a
// message apart.
func TestTimes(t *testing.T) {
	const timestamp = 1_000
	for _, headers := range []string{"", "a: b", ttlMark, dueMark, delayMark} {
		for _, c := range []struct{ delay, ttl, expiresAt uint64 }{
			{0, 0, 0},
			{5, 0, 0},
			{0, 7, 1_007},
			{5, 7, 1_007},
			{5, math.MaxUint64, math.MaxUint64},
		} {
			stored := WithTimes([]byte(headers), c.delay, c.ttl)
			if c.delay != 0 {
				// The broker writes when it is over. Here, it began at 0.
				stored = bytes.Replace(stored, []byte(delayMark), []byte(dueMark), 1)
			}
			own, dueAt, expiresAt := SplitTimes(stored, timestamp)
			if string(own) != headers || dueAt != c.delay || expiresAt != c.expiresAt {
				t.Errorf("%q with %+v: got %q, due at %d, expires at %d", headers, c, own, dueAt, expiresAt)
			}
		}
	}
	sent := WithTimes([]byte("h"), 0x0102, 3)
	if want := "TTL1\x03\x00\x00\x00\x00\x00\x00\x00DLY1\x02\x01\x00\x00\x00\x00\x00\x00h"; string(sent) != want {
		t.Errorf("got %q, want %q", sent, want)
	}
}
