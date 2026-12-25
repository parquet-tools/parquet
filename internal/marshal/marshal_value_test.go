package marshal

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

func TestHandleUnknown(t *testing.T) {
	type customer struct {
		ID *int32 `parquet:"name=id, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}
	type record struct {
		Client customer `parquet:"name=customer"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(record))
	require.NoError(t, err)
	idx, err := schema.LookupLeaf(sh, []string{"customer", "id"})
	require.NoError(t, err)
	node := &jsonNode{Val: reflect.ValueOf(1), Index: idx}
	se := sh.SchemaElements[idx]
	table := layout.NewEmptyTable()
	tables := []*layout.Table{table}
	_, err = handleUnknown(node, se, tables, sh)
	require.EqualError(t, err, "UNKNOWN column must have nil value, got non-nil")

	node.Val = reflect.Value{}
	handled, err := handleUnknown(node, se, tables, sh)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []any{nil}, table.Values)
}

// TestHandleVariantMatchesGoValues checks that JSON and Go rows write the same VARIANT metadata, values and levels.
func TestHandleVariantMatchesGoValues(t *testing.T) {
	type inner struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	type row struct {
		R []any   `parquet:"name=r, type=VARIANT, repetitiontype=REPEATED"`
		G []inner `parquet:"name=g, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	jsonRows := []any{
		`{"r":[1,null,"x",[],[2,[]],{"a":true}],"g":[{"v":[{"b":1},[]]},{"v":[]},{"v":[3]}]}`,
		`{"r":[],"g":[]}`,
		`{"r":[{}],"g":[{"v":[null]}]}`,
	}
	goRows := []any{
		row{
			R: []any{int64(1), nil, "x", []any{}, []any{int64(2), []any{}}, map[string]any{"a": true}},
			G: []inner{{V: []any{map[string]any{"b": int64(1)}, []any{}}}, {V: []any{}}, {V: []any{int64(3)}}},
		},
		row{R: []any{}, G: []inner{}},
		row{R: []any{map[string]any{}}, G: []inner{{V: []any{nil}}}},
	}
	fromJSON := encodeTables(t, sh, jsonRows, func(enc *RowEncoder, row any) error { return enc.AppendJSON(row) })
	fromGo := encodeTables(t, sh, goRows, (*RowEncoder).Append)
	require.Len(t, fromJSON, 4)
	require.Len(t, fromGo, 4)
	for leaf, want := range fromGo {
		got := fromJSON[leaf]
		require.Equal(t, want.Path, got.Path)
		require.Equal(t, want.Values, got.Values, "values of %s", want.Path)
		require.Equal(t, want.DefinitionLevels, got.DefinitionLevels, "DL of %s", want.Path)
		require.Equal(t, want.RepetitionLevels, got.RepetitionLevels, "RL of %s", want.Path)
	}
	// The nested column repeats at two levels, and an object element carries its keys in the metadata.
	nested := tableAt(t, sh, fromJSON, "g", "v", "value")
	require.Equal(t, []int32{0, 2, 1, 1, 0, 0}, nested.RepetitionLevels)
	metadata := tableAt(t, sh, fromJSON, "g", "v", "metadata")
	require.Equal(t, string(types.EncodeVariantMetadata([]string{"b"})), metadata.Values[0])
}

// TestHandleVariant covers VARIANT columns in JSON rows, the one path that reaches handleVariant.
func TestHandleVariant(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=r, type=VARIANT, logicaltype=VARIANT, repetitiontype=REPEATED"},
		{"Tag":"name=o, type=VARIANT, logicaltype=VARIANT, repetitiontype=OPTIONAL"}]}`)
	require.NoError(t, err)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)
	require.NoError(t, re.AppendJSON(`{"r":[1,null,"x"],"o":null}`))
	require.NoError(t, re.AppendJSON(`{"r":[],"o":{"a":true}}`))
	tables := re.Tables()
	encoded := func(v any) string {
		variant, err := types.AnyToVariant(v)
		require.NoError(t, err)
		return string(variant.Value)
	}
	// Each element of a REPEATED VARIANT is its own VARIANT, a null one included; an empty array writes only a null.
	values := tableAt(t, sh, tables, "r", "value")
	require.Equal(t, []any{encoded(int64(1)), encoded(nil), encoded("x"), nil}, values.Values)
	require.Equal(t, []int32{1, 1, 1, 0}, values.DefinitionLevels)
	require.Equal(t, []int32{0, 1, 1, 0}, values.RepetitionLevels)
	// A null OPTIONAL VARIANT is absent, not the VARIANT null.
	optional := tableAt(t, sh, tables, "o", "value")
	require.Equal(t, []any{nil, encoded(map[string]any{"a": true})}, optional.Values)
	require.Equal(t, []int32{0, 1}, optional.DefinitionLevels)

	optionalIdx, err := schema.Lookup(sh, []string{"o"})
	require.NoError(t, err)
	t.Run("unencodable_value", func(t *testing.T) {
		node := &jsonNode{Val: reflect.ValueOf(complex(1, 2)), Index: optionalIdx, DL: 1}
		handled, err := handleVariant(node, sh.SchemaElements[optionalIdx], nil, sh)
		require.True(t, handled)
		require.ErrorContains(t, err, "convert to variant")
	})

	// A broken VARIANT entry stands in for schemas the writer would refuse.
	info := schema.VariantInfo(sh, optionalIdx)
	require.NotNil(t, info)
	t.Run("missing_children", func(t *testing.T) {
		defer func(metadata int32) { info.MetadataIdx = metadata }(info.MetadataIdx)
		info.MetadataIdx = -1
		node := &jsonNode{Val: reflect.ValueOf("x"), Index: optionalIdx, DL: 1}
		handled, err := handleVariant(node, sh.SchemaElements[optionalIdx], tables, sh)
		require.True(t, handled)
		require.ErrorContains(t, err, "missing required children")
	})

	t.Run("child_not_a_column", func(t *testing.T) {
		for _, metadata := range []bool{true, false} {
			child := &info.ValueIdx
			if metadata {
				child = &info.MetadataIdx
			}
			saved := *child
			*child = optionalIdx
			node := &jsonNode{Val: reflect.ValueOf("x"), Index: optionalIdx, DL: 1}
			handled, err := handleVariant(node, sh.SchemaElements[optionalIdx], tables, sh)
			*child = saved
			require.True(t, handled)
			require.ErrorContains(t, err, "has no table")
		}
	})
}
