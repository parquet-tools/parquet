package layout

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestNumericDecoderBits(t *testing.T) {
	for _, tt := range []struct {
		typ    format.Type
		values []any
	}{
		{format.Type_INT32, []any{int32(0), int32(-1), int32(math.MinInt32), int32(math.MaxInt32)}},
		{format.Type_INT64, []any{int64(0), int64(-1), int64(math.MinInt64), int64(math.MaxInt64)}},
		{format.Type_FLOAT, []any{float32(0), float32(math.Copysign(0, -1)), float32(math.Inf(1)), float32(math.Inf(-1)), math.Float32frombits(0x7fc12345), float32(math.SmallestNonzeroFloat32)}},
		{format.Type_DOUBLE, []any{float64(0), math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.Float64frombits(0x7ff8123456789abc), math.SmallestNonzeroFloat64}},
	} {
		for _, method := range []format.Encoding{format.Encoding_PLAIN, format.Encoding_BYTE_STREAM_SPLIT} {
			t.Run(tt.typ.String()+"/"+method.String(), func(t *testing.T) {
				page := NewDataPage()
				page.Schema = &format.SchemaElement{Type: common.ToPtr(tt.typ)}
				page.Info.Encoding = method
				data, err := page.EncodingValues(tt.values)
				require.NoError(t, err)
				d, err := newValueDecoder(bytes.NewReader(data), method, tt.typ, uint64(len(tt.values)), 0)
				require.NoError(t, err)
				for _, want := range tt.values {
					got, err := d.next()
					require.NoError(t, err)
					switch tt.typ {
					case format.Type_FLOAT:
						require.Equal(t, math.Float32bits(want.(float32)), math.Float32bits(got.(float32)))
					case format.Type_DOUBLE:
						require.Equal(t, math.Float64bits(want.(float64)), math.Float64bits(got.(float64)))
					default:
						require.Equal(t, want, got)
					}
				}
			})
		}
	}
}

func TestNumericDecoderShortValue(t *testing.T) {
	// The last PLAIN value is one byte short; it must fail rather than decode zero-padded.
	for _, tt := range []struct {
		typ   format.Type
		size  int
		width uint64
	}{
		{format.Type_INT32, 4, 0},
		{format.Type_INT64, 8, 0},
		{format.Type_INT96, 12, 0},
		{format.Type_DOUBLE, 8, 0},
		{format.Type_FIXED_LEN_BYTE_ARRAY, 3, 3},
	} {
		t.Run(tt.typ.String(), func(t *testing.T) {
			d, err := newValueDecoder(bytes.NewReader(make([]byte, 2*tt.size-1)), format.Encoding_PLAIN, tt.typ, 2, tt.width)
			require.NoError(t, err)
			_, err = d.next()
			require.NoError(t, err)
			_, err = d.next()
			require.Error(t, err)
		})
	}
}

var benchmarkNumericValue any

func BenchmarkValueDecoderNumeric(b *testing.B) {
	for _, typ := range []format.Type{format.Type_INT32, format.Type_INT64, format.Type_FLOAT, format.Type_DOUBLE} {
		for _, method := range []format.Encoding{format.Encoding_PLAIN, format.Encoding_BYTE_STREAM_SPLIT} {
			b.Run(typ.String()+"/"+method.String(), func(b *testing.B) {
				values := make([]any, 1024)
				for i := range values {
					values[i] = numericValue(typ, uint64(i+1000))
				}

				page := NewDataPage()
				page.Schema = &format.SchemaElement{Type: common.ToPtr(typ)}
				page.Info.Encoding = method
				data, err := page.EncodingValues(values)
				require.NoError(b, err)
				b.ReportAllocs()
				b.SetBytes(int64(len(data)))
				b.ResetTimer()
				for range b.N {
					d, err := newValueDecoder(bytes.NewReader(data), method, typ, uint64(len(values)), 0)
					if err != nil {
						b.Fatal(err)
					}
					for range values {
						benchmarkNumericValue, err = d.next()
						if err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}
