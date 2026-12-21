package encoding

import (
	"bytes"
	"fmt"
	"io"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDeltaDecoderRoundTrip(t *testing.T) {
	for _, int32Values := range []bool{false, true} {
		for _, size := range []int{1, 33, 128, 129, 513, 2051} {
			t.Run(fmt.Sprintf("int32=%t/size=%d", int32Values, size), func(t *testing.T) {
				values := make([]any, size)
				for i := range values {
					v := int64(i*i%79) - int64(i*3)
					if int32Values {
						values[i] = int32(v)
					} else {
						values[i] = v
					}
				}
				var data []byte
				if int32Values {
					data = WriteDeltaINT32(values)
				} else {
					data = WriteDeltaINT64(values)
				}
				reader := bytes.NewReader(append(data, 0x42))
				d, err := NewDeltaDecoder(reader, uint64(size), int32Values)
				require.NoError(t, err)
				end, err := d.End()
				require.NoError(t, err)
				require.Equal(t, int64(len(data)), end)
				skip := size / 3
				require.NoError(t, d.Skip(uint64(skip)))
				for _, want := range values[skip:] {
					got, err := d.Next()
					require.NoError(t, err)
					if int32Values {
						require.Equal(t, int64(want.(int32)), got)
					} else {
						require.Equal(t, want, got)
					}
				}
				_, err = d.Next()
				require.ErrorIs(t, err, io.EOF)
				require.ErrorIs(t, d.Skip(1), io.ErrUnexpectedEOF)
			})
		}
	}
}

func TestDeltaDecoderLegacySignExtendedZigZag(t *testing.T) {
	// Earlier releases widened INT32 zigzag values through int32, sign-extending them to 10-byte varints.
	legacy := func(v int32) []byte { return WriteUnsignedVarInt(uint64((v >> 31) ^ (v << 1))) }
	stream := func(first, minDelta int32, n uint64) []byte {
		res := append([]byte{128, 1, 4}, WriteUnsignedVarInt(n)...)
		res = append(res, legacy(first)...)
		res = append(res, legacy(minDelta)...)
		return append(res, 0, 0, 0, 0)
	}
	testCases := map[string]struct {
		data []byte
		want []int32
	}{
		"first-value": {stream(1700000000, 60, 3), []int32{1700000000, 1700000060, 1700000120}},
		"min-delta":   {stream(0, -(1<<30)-1, 2), []int32{0, -(1 << 30) - 1}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			d, err := NewDeltaDecoder(bytes.NewReader(tc.data), uint64(len(tc.want)), true)
			require.NoError(t, err)
			for _, want := range tc.want {
				got, err := d.Next()
				require.NoError(t, err)
				require.Equal(t, int64(want), got)
			}
		})
	}
}

func TestDeltaDecoderHugeZeroWidthMiniblock(t *testing.T) {
	// One block and one miniblock representing over a billion identical values.
	const count = uint64(1 << 30)
	var data []byte
	for _, v := range []uint64{count, 1, count, 14, 0} {
		data = append(data, WriteUnsignedVarInt(v)...)
	}
	data = append(data, 0)
	d, err := NewDeltaDecoder(bytes.NewReader(data), count, false)
	require.NoError(t, err)
	end, err := d.End()
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), end)
	require.NoError(t, d.Skip(count-1))
	v, err := d.Next()
	require.NoError(t, err)
	require.Equal(t, int64(7), v)
}

func TestDeltaDecoderMalformed(t *testing.T) {
	valid := WriteDeltaINT64([]any{int64(1), int64(2), int64(5), int64(8)})
	for i := 0; i < len(valid); i++ {
		d, err := NewDeltaDecoder(bytes.NewReader(valid[:i]), 4, false)
		if err != nil {
			continue
		}
		_, err = d.End()
		require.Error(t, err)
		d, err = NewDeltaDecoder(bytes.NewReader(valid[:i]), 4, false)
		require.NoError(t, err)
		require.Error(t, d.Skip(4))
	}
}

func TestDeltaDecoderEmptyAndInvalidWidth(t *testing.T) {
	d, err := NewDeltaDecoder(bytes.NewReader([]byte{0x80, 1, 1, 0, 0}), 0, false)
	require.NoError(t, err)
	_, err = d.Next()
	require.ErrorIs(t, err, io.EOF)
	for _, width := range []byte{65, 255} {
		// 128-value block, one miniblock, two values, first value 0, minimum delta 0.
		data := []byte{0x80, 1, 1, 2, 0, 0, width}
		d, err := NewDeltaDecoder(bytes.NewReader(data), 2, false)
		require.NoError(t, err)
		_, err = d.End()
		require.Error(t, err)
		_, err = d.Next()
		require.NoError(t, err)
		_, err = d.Next()
		require.Error(t, err)
	}
	data := WriteDeltaINT32([]any{int32(4), int32(6), int32(8), int32(10)})
	d, err = NewDeltaDecoder(bytes.NewReader(data), 4, true)
	require.NoError(t, err)
	require.NoError(t, d.Skip(3))
	v, err := d.Next()
	require.NoError(t, err)
	require.Equal(t, int64(10), v)
	for i := 0; i < len(data); i++ {
		d, err := NewDeltaDecoder(bytes.NewReader(data[:i]), 4, true)
		if err != nil {
			continue
		}
		for range 4 {
			_, err = d.Next()
			if err != nil {
				break
			}
		}
		require.Error(t, err)
	}
}

// deltaStream builds a delta header (firstValue zigzag-encoded) followed by raw block bytes.
func deltaStream(blockSize, numMiniblocks, numValues, firstValue uint64, blocks ...byte) []byte {
	var b []byte
	for _, v := range []uint64{blockSize, numMiniblocks, numValues, firstValue} {
		b = append(b, WriteUnsignedVarInt(v)...)
	}
	return append(b, blocks...)
}

func TestDeltaDecoderStreams(t *testing.T) {
	testCases := map[string]struct {
		input     []byte
		maxValues uint64
		want      []int64
		errMsg    string
	}{
		"empty":                       {nil, 1, nil, "EOF"},
		"truncated-after-block-size":  {[]byte{0x80, 0x01}, 1, nil, "EOF"},
		"truncated-after-miniblocks":  {[]byte{0x80, 0x01, 0x04}, 2, nil, "EOF"},
		"truncated-after-value-count": {[]byte{0x80, 0x01, 0x04, 0x02}, 2, nil, "EOF"},
		"truncated-before-min-delta":  {deltaStream(128, 4, 4, 0), 4, nil, "EOF"},
		"truncated-before-bit-widths": {deltaStream(128, 4, 4, 0, 0), 4, nil, "miniblock count 4"},
		"zero-miniblocks":             {deltaStream(128, 0, 1, 0), 1, nil, "numMiniblocksInBlock is zero"},
		"overflowing-block-size":      {append(bytes.Repeat([]byte{0x80}, 10), 0x01), 1, nil, "overflows a 64-bit integer"},
		// Regression input found by fuzzing the batch decoder; it used to allocate ~26 GB.
		"value-count-above-bound":   {deltaStream(1<<28, 1, 1<<31-1, 0, 0, 0), 100, nil, "exceeds expected"},
		"huge-zero-width-miniblock": {deltaStream(1<<30, 1, 3, 0, 0, 0), 3, []int64{0, 0, 0}, ""},
		"exact-bound":               {deltaStream(128, 1, 5, 0, 0, 0), 5, []int64{0, 0, 0, 0, 0}, ""},
		"zero-values":               {deltaStream(128, 1, 0, 0), 5, []int64{}, ""},
		// first=10, minDelta=0, width 1, deltas 0 and 1, padded to the full 256-value miniblock.
		"partial-padded-miniblock": {deltaStream(256, 1, 3, 20, append([]byte{0, 1, 0b110}, make([]byte, 31)...)...), 3, []int64{10, 10, 11}, ""},
		// The spec requires the last used miniblock to be fully padded.
		"unpadded-wide-miniblock": {deltaStream(1<<30, 1, 3, 20, 0, 1, 0b110), 3, nil, "remain"},
		"block-size-zero":         {deltaStream(0, 1, 2, 0, 0, 0), 2, nil, "block size 0"},
		"block-size-above-int32":  {deltaStream(1<<31, 1, 2, 0, 0, 0), 2, nil, "invalid count"},
		"block-size-not-128x":     {deltaStream(100, 1, 2, 0, 0, 0), 2, nil, "block size 100"},
		"tiny-miniblocks":         {deltaStream(8, 4, 2, 0, 0, 0, 0, 0, 0), 2, nil, "block size 8"},
		"miniblock-not-32x":       {deltaStream(128, 8, 2, 0), 2, nil, "values per miniblock"},
		"huge-miniblock-count":    {deltaStream(1<<30, 1<<25, 2, 0, 0), 2, nil, "miniblock count"},
		"bit-width-too-wide":      {deltaStream(128, 1, 2, 0, 0, 65), 2, nil, "bit width 65"},
		"truncated-packed-data":   {deltaStream(128, 1, 3, 0, 0, 8), 3, nil, "remain"},
	}
	for _, int32Values := range []bool{false, true} {
		for name, tc := range testCases {
			t.Run(fmt.Sprintf("int32=%t/%s", int32Values, name), func(t *testing.T) {
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				got, err := decodeDelta(tc.input, tc.maxValues, int32Values)
				runtime.ReadMemStats(&after)
				require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
				if tc.errMsg != "" {
					require.ErrorContains(t, err, tc.errMsg)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			})
		}
	}
}

// decodeDelta reads every value the stream declares, so a stream ending early is an error.
func decodeDelta(data []byte, maxValues uint64, int32Values bool) ([]int64, error) {
	d, err := NewDeltaDecoder(bytes.NewReader(data), maxValues, int32Values)
	if err != nil {
		return nil, err
	}
	res := []int64{}
	for d.left > 0 {
		v, err := d.Next()
		if err != nil {
			return nil, err
		}
		res = append(res, v)
	}
	return res, nil
}
