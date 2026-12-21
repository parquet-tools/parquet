package encoding

import (
	"bytes"
	"testing"
)

// fuzzMaxValues is a page-sized value bound, as a real caller would pass.
const fuzzMaxValues = 1 << 16

func FuzzDeltaDecoder(f *testing.F) {
	// minimal valid delta header: blockSize=128, numMiniblocks=4, numValues=1, firstValue=0
	f.Add([]byte{0x80, 0x01, 0x04, 0x01, 0x00}, false)
	f.Add(WriteDeltaINT32([]any{int32(1), int32(-5), int32(9)}), true)

	f.Fuzz(func(t *testing.T, data []byte, int32Values bool) {
		if d, err := NewDeltaDecoder(bytes.NewReader(data), fuzzMaxValues, int32Values); err == nil {
			_, _ = d.End()
			for d.left > 0 {
				if _, err := d.Next(); err != nil {
					break
				}
			}
		}
		if d, err := NewDeltaDecoder(bytes.NewReader(data), fuzzMaxValues, int32Values); err == nil {
			_ = d.Skip(d.left)
		}
	})
}
