package wire

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/pierrec/lz4/v4"
)

// stored is raw as the broker stores it in a compressed message.
func stored(t *testing.T, raw []byte) []byte {
	t.Helper()
	block := make([]byte, lz4.CompressBlockBound(len(raw)))
	length, err := lz4.CompressBlock(raw, block, nil)
	if err != nil || length == 0 {
		t.Fatalf("compress %d bytes: %d, %v", len(raw), length, err)
	}
	payload := binary.LittleEndian.AppendUint32([]byte{CodecIDLZ4, 0, 0, 0, 0}, uint32(len(raw)))
	return append(payload, block[:length]...)
}

// TestDecompressDamagedPayloads damages compressed messages in many ways. Whatever the lz4 library makes of them,
// the result is an error, or it has the length that the message claims.
func TestDecompressDamagedPayloads(t *testing.T) {
	refused := 0
	for seed := range uint64(20_000) {
		random := rand.New(rand.NewPCG(seed, 1))
		raw := make([]byte, random.IntN(3_000))
		different := 1 + random.IntN(256) // the fewer different bytes there are, the more repeats the block has
		for i := range raw {
			if i >= 40 && random.IntN(8) != 0 {
				raw[i] = raw[i-1-random.IntN(40)]
			} else {
				raw[i] = byte(random.IntN(different))
			}
		}
		payload := stored(t, raw)
		if got, err := DecompressPayload(payload, MaxDecompressedBytes); err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("seed %d: %d bytes came back as %d bytes, %v", seed, len(raw), len(got), err)
		}
		switch block := payload[DescriptorLen:]; random.IntN(4) {
		case 0:
			payload = payload[:len(payload)-1-random.IntN(len(block))]
		case 1:
			payload = append(payload, byte(random.IntN(256)))
		case 2:
			binary.LittleEndian.PutUint32(payload[5:], uint32(random.IntN(6_000)))
		default:
			for range 1 + random.IntN(3) {
				block[random.IntN(len(block))] = byte(random.IntN(256))
			}
		}
		claimed := binary.LittleEndian.Uint32(payload[5:])
		got, err := DecompressPayload(payload, MaxDecompressedBytes)
		if err != nil {
			refused++
		} else if len(got) != int(claimed) {
			t.Fatalf("seed %d: %d bytes instead of %d", seed, len(got), claimed)
		}
	}
	if refused < 10_000 {
		t.Fatalf("only %d damaged messages were refused", refused)
	}
}
