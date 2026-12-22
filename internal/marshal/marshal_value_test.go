package marshal

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/common"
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
	node := &jsonNode{Val: reflect.ValueOf(1), PathMap: sh.PathMap.Children["Client"].Children["ID"]}
	se := sh.SchemaElements[sh.MapIndex[node.PathMap.Path]]
	table := layout.NewEmptyTable()
	tables := map[string]*layout.Table{node.PathMap.Path: table}
	_, err = handleUnknown(node, se, tables)
	require.EqualError(t, err, "UNKNOWN column must have nil value, got non-nil")

	node.Val = reflect.Value{}
	handled, err := handleUnknown(node, se, tables)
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
	fromJSON, err := encodeJSONRows(jsonRows, sh)
	require.NoError(t, err)
	fromGo, err := encodeRows(goRows, sh)
	require.NoError(t, err)
	require.Len(t, *fromJSON, 4)
	require.Len(t, *fromGo, 4)
	for path, want := range *fromGo {
		got := (*fromJSON)[path]
		require.NotNil(t, got, "missing column %s", path)
		require.Equal(t, want.Values, got.Values, "values of %s", path)
		require.Equal(t, want.DefinitionLevels, got.DefinitionLevels, "DL of %s", path)
		require.Equal(t, want.RepetitionLevels, got.RepetitionLevels, "RL of %s", path)
	}
	// The nested column repeats at two levels, and an object element carries its keys in the metadata.
	nested := (*fromJSON)[common.PathToStr([]string{sh.GetRootInName(), "G", "V", "Value"})]
	require.Equal(t, []int32{0, 2, 1, 1, 0, 0}, nested.RepetitionLevels)
	metadata := (*fromJSON)[common.PathToStr([]string{sh.GetRootInName(), "G", "V", "Metadata"})]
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
	path := func(names ...string) string {
		return common.PathToStr(append([]string{sh.GetRootInName()}, names...))
	}
	encoded := func(v any) string {
		variant, err := types.AnyToVariant(v)
		require.NoError(t, err)
		return string(variant.Value)
	}
	// Each element of a REPEATED VARIANT is its own VARIANT, a null one included; an empty array writes only a null.
	values := tables[path("R", "Value")]
	require.Equal(t, []any{encoded(int64(1)), encoded(nil), encoded("x"), nil}, values.Values)
	require.Equal(t, []int32{1, 1, 1, 0}, values.DefinitionLevels)
	require.Equal(t, []int32{0, 1, 1, 0}, values.RepetitionLevels)
	// A null OPTIONAL VARIANT is absent, not the VARIANT null.
	optional := tables[path("O", "Value")]
	require.Equal(t, []any{nil, encoded(map[string]any{"a": true})}, optional.Values)
	require.Equal(t, []int32{0, 1}, optional.DefinitionLevels)

	t.Run("unencodable_value", func(t *testing.T) {
		pathMap := sh.PathMap.Children["O"]
		node := &jsonNode{Val: reflect.ValueOf(complex(1, 2)), PathMap: pathMap, DL: 1}
		handled, err := handleVariant(node, sh.SchemaElements[sh.MapIndex[pathMap.Path]], nil, sh)
		require.True(t, handled)
		require.ErrorContains(t, err, "convert to variant")
	})

	t.Run("missing_pathmap_children", func(t *testing.T) {
		pathMap := &schema.PathMapType{Path: sh.PathMap.Children["O"].Path, Children: map[string]*schema.PathMapType{}}
		node := &jsonNode{Val: reflect.ValueOf("x"), PathMap: pathMap, DL: 1}
		handled, err := handleVariant(node, sh.SchemaElements[sh.MapIndex[pathMap.Path]], nil, sh)
		require.True(t, handled)
		require.ErrorContains(t, err, "missing required children")
	})

	t.Run("missing_child_table", func(t *testing.T) {
		type MyStruct struct {
			Var any `parquet:"name=var, type=VARIANT"`
		}

		sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
		require.NoError(t, err)

		pathMap := sh.PathMap.Children["Var"]
		require.NotNil(t, pathMap)
		se := sh.SchemaElements[sh.MapIndex[pathMap.Path]]

		node := &jsonNode{
			Val:     reflect.ValueOf(map[string]any{"a": int32(1)}),
			PathMap: pathMap,
		}
		// The variant children are appended straight to their tables, so a table map
		// that does not describe them is reported rather than dereferenced.
		for _, present := range []string{"", "Metadata"} {
			res := map[string]*layout.Table{}
			if present != "" {
				res[pathMap.Children[present].Path] = layout.NewEmptyTable()
			}
			handled, err := handleVariant(node, se, res, sh)
			require.True(t, handled)
			require.ErrorContains(t, err, "has no table")
		}
	})
}
