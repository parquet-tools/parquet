package layout

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encoding"
)

func TestReadDictionaryValues(t *testing.T) {
	for _, tt := range []struct {
		typ   format.Type
		value any
		width uint64
	}{
		{format.Type_BOOLEAN, true, 0},
		{format.Type_INT32, int32(7), 0},
		{format.Type_INT64, int64(7), 0},
		{format.Type_FLOAT, float32(7), 0},
		{format.Type_DOUBLE, float64(7), 0},
		{format.Type_INT96, "123456789012", 0},
		{format.Type_BYTE_ARRAY, "value", 0},
		{format.Type_FIXED_LEN_BYTE_ARRAY, "abcd", 4},
	} {
		t.Run(tt.typ.String(), func(t *testing.T) {
			data, err := encoding.WritePlain([]any{tt.value}, tt.typ)
			require.NoError(t, err)
			values, err := ReadDictionaryValues(bytes.NewReader(data), tt.typ, 1, tt.width)
			require.NoError(t, err)
			require.Equal(t, []any{tt.value}, values)
			_, err = ReadDictionaryValues(bytes.NewReader(data), tt.typ, 1<<31-1, tt.width)
			require.Error(t, err)
		})
	}
	for _, tt := range []struct {
		typ   format.Type
		count int32
		width uint64
	}{
		{format.Type_INT32, -1, 0},
		{format.Type_FIXED_LEN_BYTE_ARRAY, 1, 0},
		{format.Type_FIXED_LEN_BYTE_ARRAY, 2, 1 << 63},
		{format.Type(-1), 1, 0},
	} {
		_, err := ReadDictionaryValues(bytes.NewReader(nil), tt.typ, tt.count, tt.width)
		require.Error(t, err)
	}
	for _, width := range []uint64{0, 16} {
		values, err := ReadDictionaryValues(bytes.NewReader(nil), format.Type_FIXED_LEN_BYTE_ARRAY, 0, width)
		require.NoError(t, err)
		require.Empty(t, values)
	}
}
