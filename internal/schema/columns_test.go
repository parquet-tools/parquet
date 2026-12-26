package schema

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
)

func columnsSchema(t *testing.T) *SchemaHandler {
	t.Helper()
	sh, err := NewSchemaHandlerFromStruct(new(struct {
		Required string   `parquet:"name=required, type=BYTE_ARRAY, convertedtype=UTF8"`
		Optional *string  `parquet:"name=optional, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
		Repeated []string `parquet:"name=repeated, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REPEATED"`
		Nested   []struct {
			Inner     *int32  `parquet:"name=inner, type=INT32, repetitiontype=OPTIONAL"`
			InnerList []int32 `parquet:"name=inner_list, type=INT32, repetitiontype=REPEATED"`
		} `parquet:"name=nested, repetitiontype=REPEATED"`
		V any `parquet:"name=v, type=VARIANT, logicaltype=VARIANT, repetitiontype=OPTIONAL"`
	}))
	require.NoError(t, err)
	return sh
}

func TestSchemaHandler_Columns(t *testing.T) {
	sh := columnsSchema(t)
	require.Equal(t, []columnpath.Path{
		{"required"}, {"optional"}, {"repeated"}, {"nested", "inner"}, {"nested", "inner_list"}, {"v", "metadata"}, {"v", "value"},
	}, sh.Columns())
	require.Empty(t, (&SchemaHandler{}).Columns())
}

// mustLookup returns the index of the element at path.
func mustLookup(t *testing.T, sh *SchemaHandler, path columnpath.Path) int32 {
	t.Helper()
	index, err := sh.Lookup(path)
	require.NoError(t, err)
	return index
}

func TestSchemaHandler_Leaves(t *testing.T) {
	sh := columnsSchema(t)
	leaves := sh.Leaves()
	paths := make([]columnpath.Path, len(leaves))
	for i, index := range leaves {
		paths[i] = sh.Path(index)
	}
	require.Equal(t, sh.Columns(), paths, "Leaves and Columns follow the same order")

	// The result is a copy, so changing it leaves the schema as it was.
	leaves[0] = -1
	require.Equal(t, columnpath.Path{"required"}, sh.Path(sh.Leaves()[0]))
	require.Empty(t, (&SchemaHandler{}).Leaves())
}

func TestCheckLeaf(t *testing.T) {
	sh := columnsSchema(t)
	require.NoError(t, CheckLeaf(sh, mustLookup(t, sh, columnpath.Path{"nested", "inner"})))
	require.EqualError(t, CheckLeaf(sh, mustLookup(t, sh, columnpath.Path{"nested"})), "column nested is not a leaf column")
	require.EqualError(t, CheckLeaf(sh, mustLookup(t, sh, columnpath.Path{"v"})), "column v is not a leaf column")
	require.EqualError(t, CheckLeaf(sh, 0), "column parquet_go_root is not a leaf column")
	require.EqualError(t, CheckLeaf(sh, -1), "no schema element at index -1")
	require.EqualError(t, CheckLeaf(sh, int32(len(sh.SchemaElements))), "no schema element at index 10")
	require.EqualError(t, CheckLeaf(nil, 1), "no schema element at index 1")

	nilElement := &SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root"}, nil}}
	require.EqualError(t, CheckLeaf(nilElement, 1), "no schema element at index 1")
	// A handler that was never indexed knows no leaf, so it cannot name the element either.
	inner := mustLookup(t, sh, columnpath.Path{"nested", "inner"})
	unindexed := &SchemaHandler{SchemaElements: sh.SchemaElements, Infos: sh.Infos}
	require.EqualError(t, CheckLeaf(unindexed, inner), fmt.Sprintf("schema element %d is not a leaf column", inner))
}

func TestSchemaHandler_LookupAndPath(t *testing.T) {
	sh := columnsSchema(t)
	for _, path := range []columnpath.Path{{}, {"required"}, {"nested"}, {"nested", "inner_list"}, {"v", "value"}} {
		index, err := sh.Lookup(path)
		require.NoError(t, err, path)
		require.Equal(t, path, sh.Path(index))
	}
	// Go names reach nothing.
	for _, path := range []columnpath.Path{{"Required"}, {"Nested", "Inner"}, {"nested", "missing"}} {
		_, err := sh.Lookup(path)
		require.ErrorContains(t, err, "not found", path)
	}
	require.Nil(t, sh.Path(-1))
	require.Nil(t, sh.Path(int32(len(sh.SchemaElements))))
}

func TestSchemaHandler_Children(t *testing.T) {
	sh := columnsSchema(t)
	nested, err := sh.Lookup(columnpath.Path{"nested"})
	require.NoError(t, err)
	children := sh.Children(nested)
	paths := make([]columnpath.Path, len(children))
	for i, child := range children {
		paths[i] = sh.Path(child)
	}
	require.Equal(t, []columnpath.Path{{"nested", "inner"}, {"nested", "inner_list"}}, paths)

	// The result is a copy, so changing it leaves the schema as it was.
	children[0] = -1
	require.Equal(t, columnpath.Path{"nested", "inner"}, sh.Path(sh.Children(nested)[0]))

	leaf, err := sh.Lookup(columnpath.Path{"required"})
	require.NoError(t, err)
	require.Empty(t, sh.Children(leaf))
	require.Empty(t, sh.Children(-1))
}

func TestSchemaHandler_MaxLevels(t *testing.T) {
	sh := columnsSchema(t)
	testCases := map[string]struct {
		path   columnpath.Path
		dl, rl int32
	}{
		"root":               {columnpath.Path{}, 0, 0},
		"required":           {columnpath.Path{"required"}, 0, 0},
		"optional":           {columnpath.Path{"optional"}, 1, 0},
		"repeated":           {columnpath.Path{"repeated"}, 1, 1},
		"group":              {columnpath.Path{"nested"}, 1, 1},
		"optional in group":  {columnpath.Path{"nested", "inner"}, 2, 1},
		"repeated in group":  {columnpath.Path{"nested", "inner_list"}, 2, 2},
		"variant value leaf": {columnpath.Path{"v", "value"}, 1, 0},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dl, err := sh.MaxDefinitionLevel(mustLookup(t, sh, tc.path))
			require.NoError(t, err)
			require.Equal(t, tc.dl, dl)
			rl, err := sh.MaxRepetitionLevel(mustLookup(t, sh, tc.path))
			require.NoError(t, err)
			require.Equal(t, tc.rl, rl)
		})
	}

	_, err := sh.MaxDefinitionLevel(-1)
	require.EqualError(t, err, "no schema element at index -1")
	_, err = sh.MaxRepetitionLevel(int32(len(sh.SchemaElements)))
	require.EqualError(t, err, "no schema element at index 10")
}

func TestSchemaHandler_VariantSchema(t *testing.T) {
	sh := columnsSchema(t)
	info, err := sh.VariantSchema(mustLookup(t, sh, columnpath.Path{"v"}))
	require.NoError(t, err)
	require.Equal(t, columnpath.Path{"v", "metadata"}, sh.Path(info.MetadataIdx))
	require.Equal(t, columnpath.Path{"v", "value"}, sh.Path(info.ValueIdx))

	_, err = sh.VariantSchema(mustLookup(t, sh, columnpath.Path{"nested"}))
	require.EqualError(t, err, "column nested is not a VARIANT")
	_, err = sh.VariantSchema(mustLookup(t, sh, columnpath.Path{"v", "metadata"}))
	require.EqualError(t, err, "column v.metadata is not a VARIANT")
	_, err = sh.VariantSchema(99)
	require.EqualError(t, err, "no schema element at index 99")
	_, err = sh.VariantSchema(0)
	require.EqualError(t, err, "column parquet_go_root is not a VARIANT")

	// A handler that was never indexed has no paths, so the message names the index.
	nested := mustLookup(t, sh, columnpath.Path{"nested"})
	unindexed := &SchemaHandler{SchemaElements: sh.SchemaElements, Infos: sh.Infos}
	_, err = unindexed.VariantSchema(nested)
	require.EqualError(t, err, fmt.Sprintf("schema element %d is not a VARIANT", nested))
}

func TestSchemaHandler_VariantSchemaIsACopy(t *testing.T) {
	required, optional := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_OPTIONAL
	byteArray, int32Type := format.Type_BYTE_ARRAY, format.Type_INT32
	variant := format.NewLogicalType()
	variant.VARIANT = format.NewVariantType()
	sh, err := NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: ptr(1)},
		{Name: "v", NumChildren: ptr(3), RepetitionType: &optional, LogicalType: variant},
		{Name: "metadata", Type: &byteArray, RepetitionType: &required},
		{Name: "value", Type: &byteArray, RepetitionType: &optional},
		{Name: "typed_value", Type: &int32Type, RepetitionType: &optional},
	})
	require.NoError(t, err)
	info, err := sh.VariantSchema(mustLookup(t, sh, columnpath.Path{"v"}))
	require.NoError(t, err)
	require.Equal(t, []int32{4}, info.TypedValueIdxs)

	info.MetadataIdx, info.TypedValueIdxs[0] = -1, -1
	again, err := sh.VariantSchema(mustLookup(t, sh, columnpath.Path{"v"}))
	require.NoError(t, err)
	require.Equal(t, &VariantSchemaInfo{MetadataIdx: 2, ValueIdx: 3, TypedValueIdxs: []int32{4}, IsShredded: true}, again)
}
