package marshal

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

// elementAt returns the index of the element at a dotted file path of sh.
func elementAt(t testing.TB, sh *schema.SchemaHandler, path string) int32 {
	t.Helper()
	var names []string
	if path != "" {
		names = strings.Split(path, ".")
	}
	index, err := schema.Lookup(sh, names)
	require.NoError(t, err, path)
	return index
}

// leafTables places tables, keyed by dotted file path, at their leaf ordinals of sh and bounds each to all its values.
func leafTables(t testing.TB, sh *schema.SchemaHandler, byPath map[string]*layout.Table) ([]*layout.Table, leafBounds, leafBounds) {
	t.Helper()
	tables := make([]*layout.Table, len(schema.Leaves(sh)))
	begins, ends := leafBounds{}, leafBounds{}
	for path, table := range byPath {
		index := elementAt(t, sh, path)
		leaf := schema.LeafOrdinal(sh, index)
		require.GreaterOrEqual(t, leaf, 0, "%s is not a leaf", path)
		table.Path = schema.ColumnPath(sh, index)
		tables[leaf] = table
		begins[leaf], ends[leaf] = 0, len(table.Values)
	}
	return tables, begins, ends
}

// column returns a one-row table of values at the given levels.
func column(values []any, rls, dls []int32) *layout.Table {
	return &layout.Table{Values: values, RepetitionLevels: rls, DefinitionLevels: dls}
}

// shreddedVar is a VARIANT that shreds its value into an INT32 typed_value.
type shreddedVar struct {
	Metadata    []byte  `parquet:"name=metadata, type=BYTE_ARRAY"`
	Value       *[]byte `parquet:"name=value, type=BYTE_ARRAY"`
	Typed_value *int32  `parquet:"name=typed_value, type=INT32"`
}

// shreddedVarSchema returns a schema whose optional VARIANT var holds metadata, value and typed_value, at indexes 2 to 4.
func shreddedVarSchema(t testing.TB) *schema.SchemaHandler {
	t.Helper()
	sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
		Var *shreddedVar `parquet:"name=var, type=VARIANT"`
	}))
	require.NoError(t, err)
	require.Equal(t, []int32{1}, schema.Variants(sh))
	return sh
}

func TestNewVariantReconstructor(t *testing.T) {
	sh := shreddedVarSchema(t)
	info := &schema.VariantSchemaInfo{MetadataIdx: 2, ValueIdx: 3, TypedValueIdxs: []int32{4}, IsShredded: true}
	tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
		"var.metadata":    column([]any{[]byte{0x01, 0x00, 0x00}}, []int32{0}, []int32{1}),
		"var.value":       column([]any{[]byte{0x00}}, []int32{0}, []int32{2}),
		"var.typed_value": column([]any{int32(42)}, []int32{0}, []int32{2}),
	})

	t.Run("all_tables_present", func(t *testing.T) {
		r, err := newVariantReconstructor(1, info, tables, sh)
		require.NoError(t, err)
		require.Equal(t, int32(1), r.index)
		require.Same(t, tables[0], r.MetadataTable)
		require.Same(t, tables[1], r.ValueTable)
		require.Equal(t, []*layout.Table{tables[2]}, r.TypedValueTables)
	})

	t.Run("no_value_table", func(t *testing.T) {
		noValue := *info
		noValue.ValueIdx = -1
		r, err := newVariantReconstructor(1, &noValue, tables, sh)
		require.NoError(t, err)
		require.NotNil(t, r.MetadataTable)
		require.Nil(t, r.ValueTable)
		// The value column is still no typed value.
		require.Equal(t, []*layout.Table{tables[2]}, r.TypedValueTables)
	})

	t.Run("missing_tables", func(t *testing.T) {
		r, err := newVariantReconstructor(1, info, make([]*layout.Table, 3), sh)
		require.NoError(t, err)
		require.Nil(t, r.MetadataTable)
		require.Nil(t, r.ValueTable)
		require.Empty(t, r.TypedValueTables)
	})

	t.Run("short_table_list", func(t *testing.T) {
		r, err := newVariantReconstructor(1, info, tables[:1], sh)
		require.NoError(t, err)
		require.NotNil(t, r.MetadataTable)
		require.Nil(t, r.ValueTable)
		require.Empty(t, r.TypedValueTables)
	})
}

func TestVariantReconstructor_GetValueAtRow(t *testing.T) {
	sh := shreddedVarSchema(t)
	metadata := func(values []any, dls []int32) []*layout.Table {
		return []*layout.Table{column(values, make([]int32, len(values)), dls)}
	}

	t.Run("nil_table", func(t *testing.T) {
		r := &variantReconstructor{SchemaHandler: sh}
		result, err := r.getValueAtRow(0, 0, nil, nil)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("missing_bounds", func(t *testing.T) {
		r := &variantReconstructor{SchemaHandler: sh, tables: metadata([]any{[]byte{0x01}}, []int32{1})}
		result, err := r.getValueAtRow(0, 0, leafBounds{}, leafBounds{})
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("negative_bgn", func(t *testing.T) {
		r := &variantReconstructor{SchemaHandler: sh, tables: metadata([]any{[]byte{0x01}}, []int32{1})}
		result, err := r.getValueAtRow(0, 0, leafBounds{0: -1}, leafBounds{0: 1})
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("valid_row_retrieval", func(t *testing.T) {
		r := &variantReconstructor{SchemaHandler: sh, tables: metadata([]any{[]byte{0x01, 0x00, 0x00}, []byte{0x02, 0x00, 0x00}}, []int32{1, 1})}
		bgn, end := leafBounds{0: 0}, leafBounds{0: 2}
		result, err := r.getValueAtRow(0, 0, bgn, end)
		require.NoError(t, err)
		require.Equal(t, []byte{0x01, 0x00, 0x00}, result)
		result, err = r.getValueAtRow(0, 1, bgn, end)
		require.NoError(t, err)
		require.Equal(t, []byte{0x02, 0x00, 0x00}, result)
	})

	t.Run("row_not_found", func(t *testing.T) {
		r := &variantReconstructor{SchemaHandler: sh, tables: metadata([]any{[]byte{0x01, 0x00, 0x00}}, []int32{1})}
		result, err := r.getValueAtRow(0, 5, leafBounds{0: 0}, leafBounds{0: 1})
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("null_value_low_definition_level", func(t *testing.T) {
		r := &variantReconstructor{SchemaHandler: sh, tables: metadata([]any{nil}, []int32{0})}
		result, err := r.getValueAtRow(0, 0, leafBounds{0: 0}, leafBounds{0: 1})
		require.NoError(t, err)
		require.Nil(t, result)
	})
}

func TestVariantReconstructor_Reconstruct(t *testing.T) {
	sh := shreddedVarSchema(t)
	unshredded := &schema.VariantSchemaInfo{MetadataIdx: 2, ValueIdx: 3}
	metadataOnly := &schema.VariantSchemaInfo{MetadataIdx: 2, ValueIdx: -1}
	testCases := map[string]struct {
		info    *schema.VariantSchemaInfo
		columns map[string]*layout.Table
		errMsg  string
		check   func(t *testing.T, v types.Variant)
	}{
		"metadata_as_bytes": {
			info: unshredded,
			columns: map[string]*layout.Table{
				"var.metadata": column([]any{[]byte{0x01, 0x00, 0x00}}, []int32{0}, []int32{1}),
				"var.value":    column([]any{[]byte{0x00}}, []int32{0}, []int32{2}),
			},
			check: func(t *testing.T, v types.Variant) { require.Equal(t, []byte{0x01, 0x00, 0x00}, v.Metadata) },
		},
		"metadata_as_string": {
			info:    metadataOnly,
			columns: map[string]*layout.Table{"var.metadata": column([]any{string([]byte{0x01, 0x00, 0x00})}, []int32{0}, []int32{1})},
			check:   func(t *testing.T, v types.Variant) { require.NotNil(t, v.Metadata) },
		},
		"metadata_unexpected_type": {
			info:    metadataOnly,
			columns: map[string]*layout.Table{"var.metadata": column([]any{int32(123)}, []int32{0}, []int32{1})},
			errMsg:  "unexpected metadata type",
		},
		"value_as_string": {
			info: unshredded,
			columns: map[string]*layout.Table{
				"var.metadata": column([]any{[]byte{0x01, 0x00, 0x00}}, []int32{0}, []int32{1}),
				"var.value":    column([]any{string([]byte{0x00})}, []int32{0}, []int32{2}),
			},
			check: func(t *testing.T, v types.Variant) { require.NotNil(t, v.Value) },
		},
		"with_typed_value": {
			info: &schema.VariantSchemaInfo{MetadataIdx: 2, ValueIdx: -1, TypedValueIdxs: []int32{4}, IsShredded: true},
			columns: map[string]*layout.Table{
				"var.metadata":    column([]any{[]byte{0x01, 0x00, 0x00}}, []int32{0}, []int32{1}),
				"var.typed_value": column([]any{int32(12345)}, []int32{0}, []int32{2}),
			},
			check: func(t *testing.T, v types.Variant) {
				got, err := types.ConvertVariantValue(v)
				require.NoError(t, err)
				require.Equal(t, int32(12345), got)
			},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			tables, bgn, end := leafTables(t, sh, tc.columns)
			r, err := newVariantReconstructor(1, tc.info, tables, sh)
			require.NoError(t, err)
			v, err := r.Reconstruct(0, bgn, end)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			tc.check(t, v)
		})
	}
}

// reconstructorAt builds the reconstructor of the VARIANT at a dotted file path of sh.
func reconstructorAt(t testing.TB, sh *schema.SchemaHandler, path string, tables []*layout.Table) *variantReconstructor {
	t.Helper()
	index := elementAt(t, sh, path)
	r, err := newVariantReconstructor(index, schema.VariantInfo(sh, index), tables, sh)
	require.NoError(t, err)
	return r
}

func TestVariantReconstructor_Recursive(t *testing.T) {
	// Var is a VARIANT shredded into Metadata and TypedValue.A, itself shredded into Metadata and Value.
	metadata := types.EncodeVariantMetadata([]string{"A"})
	type Inner struct {
		Metadata []byte `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		Value    []byte `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
	}
	type TypedValue struct {
		A Inner `parquet:"name=A, repetitiontype=REQUIRED"`
	}
	type VarGroup struct {
		Metadata   []byte     `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		Value      []byte     `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		TypedValue TypedValue `parquet:"name=TypedValue, repetitiontype=REQUIRED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
		Var VarGroup `parquet:"name=Var, type=VARIANT, repetitiontype=REQUIRED"`
	}))
	require.NoError(t, err)
	tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
		"Var.Metadata":              column([]any{metadata}, []int32{0}, []int32{1}),
		"Var.Value":                 column([]any{nil}, []int32{0}, []int32{0}),
		"Var.TypedValue.A.Metadata": column([]any{metadata}, []int32{0}, []int32{1}),
		"Var.TypedValue.A.Value":    column([]any{types.EncodeVariantInt8(123)}, []int32{0}, []int32{1}),
	})

	v, err := reconstructorAt(t, sh, "Var", tables).Reconstruct(0, bgn, end)
	require.NoError(t, err)
	decoded, err := types.ConvertVariantValue(v)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"A": int8(123)}, decoded)
}

func TestVariantReconstructor_Reconstruct_Coverage(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
		Var any `parquet:"name=Var, type=VARIANT"`
	}))
	require.NoError(t, err)
	metadata := types.EncodeVariantMetadata([]string{"a"})

	t.Run("reconstruct_value_error_propagation", func(t *testing.T) {
		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
			"Var.metadata": column([]any{metadata}, []int32{0}, []int32{1}),
			// A struct is no BYTE_ARRAY value.
			"Var.value": column([]any{struct{ Bad bool }{Bad: true}}, []int32{0}, []int32{1}),
		})
		_, err := reconstructorAt(t, sh, "Var", tables).Reconstruct(0, bgn, end)
		require.ErrorContains(t, err, "unexpected value type")
	})

	t.Run("reconstruct_returns_existing_variant", func(t *testing.T) {
		expected := types.Variant{Metadata: metadata, Value: types.EncodeVariantInt8(123)}
		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
			"Var.metadata": column([]any{metadata}, []int32{0}, []int32{1}),
			"Var.value":    column([]any{expected.Value}, []int32{0}, []int32{1}),
		})
		v, err := reconstructorAt(t, sh, "Var", tables).Reconstruct(0, bgn, end)
		require.NoError(t, err)
		require.Equal(t, expected, v)
	})
}

func TestVariantReconstructor_reconstructValue_Coverage(t *testing.T) {
	t.Run("nested_list_reconstruction", func(t *testing.T) {
		// Var (LIST) / list / element (VARIANT) / {metadata, value}
		metadata := types.EncodeVariantMetadata([]string{})
		for name, logicalTypeOnly := range map[string]bool{"converted-type": false, "logical-type-only": true} {
			t.Run(name, func(t *testing.T) {
				sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
					Var []any `parquet:"name=Var, type=LIST, valuetype=VARIANT"`
				}))
				require.NoError(t, err)
				tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
					"Var.list.element.metadata": column([]any{metadata, metadata}, []int32{0, 1}, []int32{1, 1}),
					"Var.list.element.value":    column([]any{types.EncodeVariantInt8(1), types.EncodeVariantInt8(2)}, []int32{0, 1}, []int32{1, 1}),
				})
				index := elementAt(t, sh, "Var")
				listElem := sh.SchemaElements[index]
				require.Equal(t, format.ConvertedType_LIST, listElem.GetConvertedType())
				if logicalTypeOnly {
					listElem.ConvertedType = nil
					listElem.LogicalType = &format.LogicalType{LIST: &format.ListType{}}
				}

				r := &variantReconstructor{index: index, tables: tables, SchemaHandler: sh}
				res, err := r.reconstructValue(index, 0, bgn, end, nil)
				require.NoError(t, err)
				v, err := types.AnyToVariant(res)
				require.NoError(t, err)
				got, err := types.ConvertVariantValue(v)
				require.NoError(t, err)
				require.Equal(t, []any{int8(1), int8(2)}, got)
			})
		}
	})

	t.Run("map_reconstruction_zip_slices", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
			Obj []struct {
				A int32  `parquet:"name=a, type=INT32"`
				B string `parquet:"name=b, type=BYTE_ARRAY, convertedtype=UTF8"`
			} `parquet:"name=Obj, repetitiontype=REPEATED"`
		}))
		require.NoError(t, err)
		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
			"Obj.a": column([]any{int32(1), int32(2)}, []int32{0, 1}, []int32{1, 1}),
			"Obj.b": column([]any{"x", "y"}, []int32{0, 1}, []int32{1, 1}),
		})
		index := elementAt(t, sh, "Obj")
		r := &variantReconstructor{index: index, tables: tables, SchemaHandler: sh}
		res, err := r.reconstructValue(index, 0, bgn, end, nil)
		require.NoError(t, err)
		// Each object takes the file names of its fields.
		require.Equal(t, []any{map[string]any{"a": int32(1), "b": "x"}, map[string]any{"a": int32(2), "b": "y"}}, res)
	})

	t.Run("object_reconstruction", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
			Var struct {
				A int32 `parquet:"name=A, type=INT32"`
			} `parquet:"name=Var"`
		}))
		require.NoError(t, err)
		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{"Var.A": column([]any{int32(42)}, []int32{0}, []int32{1})})
		index := elementAt(t, sh, "Var")
		r := &variantReconstructor{index: index, tables: tables, SchemaHandler: sh}
		res, err := r.reconstructValue(index, 0, bgn, end, nil)
		require.NoError(t, err)
		require.Equal(t, map[string]any{"A": int32(42)}, res)
	})

	t.Run("metadata_as_string_in_variant_group", func(t *testing.T) {
		type VarGroup struct {
			Metadata []byte `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Value    []byte `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		}
		sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
			Var VarGroup `parquet:"name=Var, type=VARIANT, repetitiontype=REQUIRED"`
		}))
		require.NoError(t, err)
		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
			"Var.Metadata": column([]any{string([]byte{0x01, 0x00, 0x00})}, []int32{0}, []int32{1}),
			"Var.Value":    column([]any{types.EncodeVariantInt32(123)}, []int32{0}, []int32{1}),
		})
		index := elementAt(t, sh, "Var")
		r := &variantReconstructor{index: index, tables: tables, SchemaHandler: sh}
		res, err := r.reconstructValue(index, 0, bgn, end, nil)
		require.NoError(t, err)
		v, ok := res.(types.Variant)
		require.True(t, ok, "Expected types.Variant, got %T", res)
		require.Equal(t, []byte{0x01, 0x00, 0x00}, v.Metadata)
	})

	t.Run("variant_group_with_unnamed_typed_value", func(t *testing.T) {
		// TypedValue is not the spec's typed_value name, so the group is read as an object of its columns.
		type VarGroupTyped struct {
			Metadata   []byte `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Value      []byte `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			TypedValue string `parquet:"name=TypedValue, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"`
		}
		sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
			Var VarGroupTyped `parquet:"name=Var, type=VARIANT, repetitiontype=REQUIRED"`
		}))
		require.NoError(t, err)
		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
			"Var.Metadata":   column([]any{string([]byte{0x01, 0x00, 0x00})}, []int32{0}, []int32{1}),
			"Var.Value":      column([]any{types.EncodeVariantInt32(123)}, []int32{0}, []int32{1}),
			"Var.TypedValue": column([]any{func() {}}, []int32{0}, []int32{1}),
		})
		index := elementAt(t, sh, "Var")
		r := &variantReconstructor{index: index, tables: tables, SchemaHandler: sh}
		res, err := r.reconstructValue(index, 0, bgn, end, nil)
		require.NoError(t, err)
		require.Nil(t, res)
	})

	t.Run("reconstruct_null_and_variant_direct", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
			Var int32 `parquet:"name=Var, type=VARIANT"`
		}))
		require.NoError(t, err)
		index := elementAt(t, sh, "Var")
		r := &variantReconstructor{index: index, tables: make([]*layout.Table, 2), SchemaHandler: sh}
		v, err := r.Reconstruct(0, leafBounds{}, leafBounds{})
		require.NoError(t, err)
		valNull, err := types.ConvertVariantValue(v)
		require.NoError(t, err)
		require.Nil(t, valNull)

		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{
			"Var.metadata": column([]any{[]byte{0x01, 0x00, 0x00}}, []int32{0}, []int32{1}),
			"Var.value":    column([]any{types.EncodeVariantInt32(123)}, []int32{0}, []int32{1}),
		})
		r = &variantReconstructor{index: index, tables: tables, SchemaHandler: sh}
		v, err = r.Reconstruct(0, bgn, end)
		require.NoError(t, err)
		valDirect, err := types.ConvertVariantValue(v)
		require.NoError(t, err)
		require.Equal(t, int32(123), valDirect)
	})

	t.Run("reconstruct_any_to_variant", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
			Var int32 `parquet:"name=Var, type=INT32"`
		}))
		require.NoError(t, err)
		tables, bgn, end := leafTables(t, sh, map[string]*layout.Table{"Var": column([]any{int32(123)}, []int32{0}, []int32{1})})
		index := elementAt(t, sh, "Var")
		r := &variantReconstructor{index: index, tables: tables, SchemaHandler: sh}
		v, err := r.Reconstruct(0, bgn, end)
		require.NoError(t, err)
		valAny, err := types.ConvertVariantValue(v)
		require.NoError(t, err)
		require.Equal(t, int32(123), valAny)
	})
}

func TestReconstructRepeatedShreddedVariantDictionaries(t *testing.T) {
	type residual struct {
		Value []byte `parquet:"name=value, type=BYTE_ARRAY"`
	}
	type fields struct {
		F residual `parquet:"name=f"`
	}
	type element struct {
		Metadata    []byte `parquet:"name=metadata, type=BYTE_ARRAY"`
		Typed_value fields `parquet:"name=typed_value"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
		Items []element `parquet:"name=items, type=LIST"`
	}))
	require.NoError(t, err)
	columns := map[string]*layout.Table{}
	add := func(path string, values []any) {
		index, err := sh.Lookup(strings.Split(path, "."))
		require.NoError(t, err)
		dl, err := sh.MaxDefinitionLevel(index)
		require.NoError(t, err)
		columns[path] = column(values, []int32{0, 1}, []int32{dl, dl})
	}
	add("items.list.element.metadata", []any{types.EncodeVariantMetadata([]string{"f", "p"}), types.EncodeVariantMetadata([]string{"f", "q", "r"})})
	one := [][]byte{types.EncodeVariantInt8(1)}
	add("items.list.element.typed_value.f.value", []any{types.EncodeVariantObject([]uint32{1}, one), types.EncodeVariantObject([]uint32{2}, one)})
	tables, bgn, end := leafTables(t, sh, columns)
	r := variantReconstructor{index: elementAt(t, sh, "items"), tables: tables, SchemaHandler: sh}
	got, err := r.Reconstruct(0, bgn, end)
	require.NoError(t, err)
	value, err := types.ConvertVariantValue(got)
	require.NoError(t, err)
	require.Equal(t, []any{map[string]any{"f": map[string]any{"p": int8(1)}}, map[string]any{"f": map[string]any{"r": int8(1)}}}, value)

	add("items.list.element.metadata", []any{nil, int32(42)})
	tables, bgn, end = leafTables(t, sh, columns)
	r.tables = tables
	_, err = r.Reconstruct(0, bgn, end)
	require.ErrorContains(t, err, "variant element 1 metadata")
}

func BenchmarkVariantCollectionWidth(b *testing.B) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	for _, width := range []int{0, 512} {
		b.Run(fmt.Sprintf("unrelated-%d", width), func(b *testing.B) {
			encoded, err := schema.NewSchemaHandlerFromStruct(new(row))
			require.NoError(b, err)
			values := make([]any, 128)
			for i := range values {
				values[i] = int32(i)
			}
			variantTables, err := encodeRows([]any{row{values}}, encoded)
			require.NoError(b, err)
			// The same VARIANT first, then width unrelated columns.
			fields := []string{`{"Tag":"name=v, type=VARIANT, logicaltype=VARIANT, repetitiontype=REPEATED"}`}
			for i := range width {
				fields = append(fields, fmt.Sprintf(`{"Tag":"name=other%d, type=INT32"}`, i))
			}
			sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[` + strings.Join(fields, ",") + `]}`)
			require.NoError(b, err)
			tables := append(variantTables, make([]*layout.Table, width)...)
			for i := len(variantTables); i < len(tables); i++ {
				tables[i] = &layout.Table{}
			}
			begins, ends := leafBounds{}, leafBounds{}
			for leaf, t := range tables {
				ends[leaf] = len(t.Values)
			}
			index := elementAt(b, sh, "v")
			b.ReportAllocs()
			for b.Loop() {
				r, err := newVariantReconstructor(index, schema.VariantInfo(sh, index), tables, sh)
				if err != nil {
					b.Fatal(err)
				}
				r.elementLevel = 1
				if _, err := r.collectionTable(begins, ends); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
