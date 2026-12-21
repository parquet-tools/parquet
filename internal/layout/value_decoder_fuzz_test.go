package layout

import (
	"bytes"
	"testing"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encoding"
)

// fuzzValueEncodings is what FuzzValueDecoder picks from; saved inputs index it, so only append.
var fuzzValueEncodings = []struct {
	method format.Encoding
	typ    format.Type
}{
	{format.Encoding_DELTA_BYTE_ARRAY, format.Type_BYTE_ARRAY},
	{format.Encoding_DELTA_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY},
	{format.Encoding_DELTA_LENGTH_BYTE_ARRAY, format.Type_BYTE_ARRAY},
	{format.Encoding_DELTA_BINARY_PACKED, format.Type_INT32},
	{format.Encoding_DELTA_BINARY_PACKED, format.Type_INT64},
	{format.Encoding_PLAIN, format.Type_BOOLEAN},
	{format.Encoding_PLAIN, format.Type_INT32},
	{format.Encoding_PLAIN, format.Type_INT96},
	{format.Encoding_PLAIN, format.Type_BYTE_ARRAY},
	{format.Encoding_PLAIN, format.Type_FIXED_LEN_BYTE_ARRAY},
	{format.Encoding_RLE, format.Type_BOOLEAN},
	{format.Encoding_RLE_DICTIONARY, format.Type_INT32},
	{format.Encoding_BYTE_STREAM_SPLIT, format.Type_DOUBLE},
	{format.Encoding_BYTE_STREAM_SPLIT, format.Type_FIXED_LEN_BYTE_ARRAY},
}

func FuzzValueDecoder(f *testing.F) {
	deltas := func(values ...int64) []byte {
		res := make([]any, len(values))
		for i, v := range values {
			res[i] = v
		}
		return encoding.WriteDeltaINT64(res)
	}
	suffixes, err := encoding.WriteDeltaLengthByteArray([]any{"abcd", "e", "fg"})
	if err != nil {
		f.Fatal(err)
	}
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	const deltaByteArray, deltaFixedLen, deltaLength = 0, 1, 2
	f.Add(cat(deltas(0, 3, 1), suffixes), uint(deltaByteArray), uint(3), uint(0))
	f.Add(cat(deltas(0, 3), deltas(4, 1), []byte("abcde")), uint(deltaFixedLen), uint(2), uint(3))
	// Two prefix lengths but one suffix, a prefix past the previous value, and lengths that are
	// negative or past the input.
	f.Add(cat(deltas(0, 0), deltas(1), []byte("a")), uint(deltaByteArray), uint(2), uint(0))
	f.Add(cat(deltas(0, 5, 0), suffixes), uint(deltaByteArray), uint(3), uint(0))
	f.Add(cat(deltas(-1), []byte("abc")), uint(deltaLength), uint(1), uint(0))
	f.Add(cat(deltas(2, 9), []byte("abc")), uint(deltaLength), uint(2), uint(0))

	f.Fuzz(func(t *testing.T, data []byte, kind, count, width uint) {
		enc := fuzzValueEncodings[kind%uint(len(fuzzValueEncodings))]
		// Bounded as a page bounds it; a value's length is bounded by the input either way.
		n, w := uint64(count%1024), uint64(width%16)+1
		if d, err := newValueDecoder(bytes.NewReader(data), enc.method, enc.typ, n, w); err == nil {
			for range n {
				if _, err := d.next(); err != nil {
					break
				}
			}
		}
		if d, err := newValueDecoder(bytes.NewReader(data), enc.method, enc.typ, n, w); err == nil {
			_ = d.skip(n)
		}
	})
}
