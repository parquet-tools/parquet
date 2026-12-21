package marshal

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/schema"
)

func TestRowEncoderMissingStructFieldsAndCyclicSlice(t *testing.T) {
	type record struct {
		ID    int64   `parquet:"name=id, type=INT64"`
		Tag   *string `parquet:"name=tag, type=BYTE_ARRAY, convertedtype=UTF8"`
		Items []int32 `parquet:"name=items, type=INT32, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(record))
	require.NoError(t, err)
	enc, err := NewRowEncoder(sh)
	require.NoError(t, err)
	require.Error(t, enc.Append(struct{}{}))
	require.Error(t, enc.Append(map[string]any{"Tag": "missing id"}))
	items := make([]any, 1)
	items[0] = items
	require.ErrorContains(t, enc.Append(struct {
		ID    int64
		Items []any
	}{Items: items}), "a REPEATED field takes one level of elements")
	require.NoError(t, enc.Append(struct{ ID int64 }{ID: 4}))
	require.Equal(t, int64(1), enc.NumRows())
	tag := enc.Tables()[sh.ValueColumns[1]]
	require.Equal(t, []any{nil}, tag.Values)
	require.Equal(t, []int32{0}, tag.DefinitionLevels)
	enc.Reset()
	require.Empty(t, tag.Values)
	require.Zero(t, enc.NumRows())
	require.Zero(t, enc.BufferedBytes())
}
