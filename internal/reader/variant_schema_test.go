package reader

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

func TestWithFileVariants(t *testing.T) {
	group := func(name string, rep format.FieldRepetitionType, children int32, lt *format.LogicalType) *format.SchemaElement {
		return &format.SchemaElement{Name: name, RepetitionType: &rep, NumChildren: &children, LogicalType: lt}
	}
	leaf := func(name string, physical format.Type, rep format.FieldRepetitionType) *format.SchemaElement {
		return &format.SchemaElement{Name: name, Type: &physical, RepetitionType: &rep}
	}
	variant := &format.LogicalType{VARIANT: format.NewVariantType()}
	list := &format.LogicalType{LIST: format.NewListType()}
	required, optional, repeated := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	shredded := func(name string) []*format.SchemaElement {
		return []*format.SchemaElement{
			group(name, optional, 3, variant),
			leaf("metadata", format.Type_BYTE_ARRAY, required),
			leaf("value", format.Type_BYTE_ARRAY, optional),
			leaf("typed_value", format.Type_INT64, optional),
		}
	}
	footer := func(children ...[]*format.SchemaElement) []*format.SchemaElement {
		elements := []*format.SchemaElement{group("schema", required, int32(len(children)), nil)}
		for _, c := range children {
			elements = append(elements, c...)
		}
		return elements
	}
	path := func(names ...string) columnpath.Path { return names }

	type row struct {
		ID      int32          `parquet:"name=id, type=INT32"`
		Payload *types.Variant `parquet:"name=var, type=VARIANT"`
	}
	type listRow struct {
		Items   []types.Variant `parquet:"name=items, type=LIST, valuetype=VARIANT"`
		Payload *types.Variant  `parquet:"name=var, type=VARIANT"`
	}
	id := []*format.SchemaElement{leaf("id", format.Type_INT32, required)}
	items := append([]*format.SchemaElement{
		group("items", required, 1, list),
		group("list", repeated, 1, nil),
	}, shredded("element")...)
	items[2].RepetitionType = &required

	t.Run("spliced", func(t *testing.T) {
		tests := map[string]struct {
			obj             any
			footer          []*format.SchemaElement
			caseInsensitive bool
			want            []columnpath.Path
		}{
			"renamed_field": {
				obj: new(row), footer: footer(id, shredded("var")),
				want: []columnpath.Path{path("id"), path("var", "metadata"), path("var", "value"), path("var", "typed_value")},
			},
			"missing_value": {
				obj: new(row), footer: footer(id, []*format.SchemaElement{
					group("var", optional, 2, variant),
					leaf("metadata", format.Type_BYTE_ARRAY, required),
					leaf("typed_value", format.Type_INT64, optional),
				}),
				want: []columnpath.Path{path("id"), path("var", "metadata"), path("var", "typed_value")},
			},
			"case_insensitive": {
				obj: new(row), footer: footer(id, shredded("VAR")), caseInsensitive: true,
				want: []columnpath.Path{path("id"), path("var", "metadata"), path("var", "value"), path("var", "typed_value")},
			},
			// Each splice shifts the indexes after it, so two must both land.
			"list_element_and_field": {
				obj: new(listRow), footer: footer(items, shredded("var")),
				want: []columnpath.Path{
					path("items", "list", "element", "metadata"), path("items", "list", "element", "value"), path("items", "list", "element", "typed_value"),
					path("var", "metadata"), path("var", "value"), path("var", "typed_value"),
				},
			},
		}
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				requested, err := schema.NewReadSchema(tc.obj)
				require.NoError(t, err)
				pr := &ParquetReader{Footer: &format.FileMetaData{Schema: tc.footer}, caseInsensitive: tc.caseInsensitive}
				got, err := pr.withFileVariants(requested)
				require.NoError(t, err)
				require.Equal(t, tc.want, got.Columns())
				payload, ok := schema.GoChild(got, 0, "Payload")
				require.True(t, ok)
				require.Equal(t, "var", schema.ColumnPath(got, payload)[0])
				for _, index := range schema.Variants(got) {
					require.True(t, schema.VariantInfo(got, index).IsShredded)
				}
			})
		}
	})

	t.Run("unchanged", func(t *testing.T) {
		unshredded := []*format.SchemaElement{
			group("var", optional, 2, variant),
			leaf("metadata", format.Type_BYTE_ARRAY, required),
			leaf("value", format.Type_BYTE_ARRAY, required),
		}
		plain := append([]*format.SchemaElement{group("var", optional, 3, nil)}, shredded("var")[1:]...)
		type typedOnly struct {
			Metadata    []byte `parquet:"name=metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Typed_value *int32 `parquet:"name=typed_value, type=INT32, repetitiontype=OPTIONAL"`
		}
		type valueOnly struct {
			Metadata []byte  `parquet:"name=metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Value    *[]byte `parquet:"name=value, type=BYTE_ARRAY, repetitiontype=OPTIONAL"`
		}
		tests := map[string]struct {
			obj    any
			footer []*format.SchemaElement
		}{
			"unshredded": {obj: new(row), footer: footer(id, unshredded)},
			// Another shredded VARIANT takes these past the file check to the column match.
			"missing_column": {obj: new(row), footer: footer(id, shredded("other"))},
			"not_a_variant":  {obj: new(row), footer: footer(id, plain, shredded("other"))},
			"no_variant": {obj: new(struct {
				ID int32 `parquet:"name=id, type=INT32"`
			}), footer: footer(id, shredded("var"))},
			// A request that shreds its VARIANT, or leaves out its value, is matched as written.
			"shredded_request": {obj: new(struct {
				Payload *typedOnly `parquet:"name=var, type=VARIANT"`
			}), footer: footer(shredded("var"))},
			"request_without_value": {obj: new(struct {
				Payload *valueOnly `parquet:"name=var, type=VARIANT"`
			}), footer: footer(shredded("var"))},
		}
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				requested, err := schema.NewReadSchema(tc.obj)
				require.NoError(t, err)
				pr := &ParquetReader{Footer: &format.FileMetaData{Schema: tc.footer}}
				got, err := pr.withFileVariants(requested)
				require.NoError(t, err)
				require.Same(t, requested, got)
			})
		}

		t.Run("no_footer", func(t *testing.T) {
			requested, err := schema.NewReadSchema(new(row))
			require.NoError(t, err)
			got, err := (&ParquetReader{}).withFileVariants(requested)
			require.NoError(t, err)
			require.Same(t, requested, got)
		})

		t.Run("file_schema", func(t *testing.T) {
			pr := &ParquetReader{Footer: &format.FileMetaData{Schema: footer(id, shredded("var"))}}
			file := pr.fileSchemaHandler()
			got, err := pr.withFileVariants(file)
			require.NoError(t, err)
			require.Same(t, file, got)
		})
	})
}

func TestSubtreeEnd(t *testing.T) {
	children := func(n int32) *format.SchemaElement { return &format.SchemaElement{NumChildren: &n} }
	// root { a { b, c }, d }
	elements := []*format.SchemaElement{children(2), children(2), {}, {}, {}}
	require.Equal(t, 5, subtreeEnd(elements, 0))
	require.Equal(t, 4, subtreeEnd(elements, 1))
	require.Equal(t, 3, subtreeEnd(elements, 2))
	require.Equal(t, 5, subtreeEnd(elements, 4))
	// A truncated list ends the subtree at its end.
	require.Equal(t, 2, subtreeEnd(elements[:2], 0))
}

// shreddedInt64 has the columns of a VARIANT shredded as INT64; markVariants annotates its group.
type shreddedInt64 struct {
	Metadata    []byte  `parquet:"name=metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
	Value       *[]byte `parquet:"name=value, type=BYTE_ARRAY, repetitiontype=OPTIONAL"`
	Typed_value *int64  `parquet:"name=typed_value, type=INT64, repetitiontype=OPTIONAL"`
}

// markVariants annotates each group named in names as a VARIANT.
func markVariants(names ...string) func(*format.FileMetaData) {
	return func(footer *format.FileMetaData) {
		for _, element := range footer.Schema {
			if element.NumChildren != nil && slices.Contains(names, element.Name) {
				element.LogicalType = &format.LogicalType{VARIANT: format.NewVariantType()}
			}
		}
	}
}

func TestReadFileVariants(t *testing.T) {
	metadata := types.EncodeVariantMetadata(nil)
	typed := func(v int64) shreddedInt64 { return shreddedInt64{Metadata: metadata, Typed_value: &v} }
	untyped := func(s string) shreddedInt64 {
		return shreddedInt64{Metadata: metadata, Value: common.ToPtr(types.EncodeVariantString(s))}
	}
	open := func(t *testing.T, data []byte, obj any, opts ...ReaderOption) (*ParquetReader, error) {
		t.Helper()
		return NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), obj, append(opts, WithNP(1))...)
	}

	t.Run("collections", func(t *testing.T) {
		type nested struct {
			Var shreddedInt64 `parquet:"name=var"`
		}
		type fileRow struct {
			List     []shreddedInt64          `parquet:"name=list, type=LIST"`
			Nullable []*shreddedInt64         `parquet:"name=nullable, type=LIST"`
			Map      map[string]shreddedInt64 `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8"`
			Nested   *nested                  `parquet:"name=nested"`
			Last     *shreddedInt64           `parquet:"name=last"`
		}
		type nestedVariant struct {
			Var types.Variant `parquet:"name=var, type=VARIANT"`
		}
		type row struct {
			List     []types.Variant          `parquet:"name=list, type=LIST, valuetype=VARIANT"`
			Nullable []*types.Variant         `parquet:"name=nullable, type=LIST, valuetype=VARIANT, valuerepetitiontype=OPTIONAL"`
			Map      map[string]types.Variant `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
			Nested   *nestedVariant           `parquet:"name=nested"`
			Last     *types.Variant           `parquet:"name=last, type=VARIANT"`
		}
		n, b := typed(7), untyped("b")
		data := rewriteFooter(t, writeFooterTestParquet(t, new(fileRow),
			fileRow{
				List:     []shreddedInt64{typed(42), untyped("a")},
				Nullable: []*shreddedInt64{&n, nil, &b},
				Map:      map[string]shreddedInt64{"k": typed(5)},
				Nested:   &nested{Var: untyped("n")},
				Last:     common.ToPtr(typed(9)),
			},
			fileRow{},
		), markVariants("element", "value", "var", "last"))

		pr, err := open(t, data, new(row))
		require.NoError(t, err)
		rows := make([]row, 2)
		require.NoError(t, pr.Read(context.Background(), &rows))
		require.NoError(t, pr.ReadStop(context.Background()))
		decode := func(v types.Variant) any {
			decoded, err := types.ConvertVariantValue(v)
			require.NoError(t, err)
			return decoded
		}
		got := []any{}
		for _, r := range rows {
			shape := map[string]any{"list": []any{}, "nullable": []any{}, "map": map[string]any{}}
			for _, v := range r.List {
				shape["list"] = append(shape["list"].([]any), decode(v))
			}
			for _, v := range r.Nullable {
				var d any
				if v != nil {
					d = decode(*v)
				}
				shape["nullable"] = append(shape["nullable"].([]any), d)
			}
			for k, v := range r.Map {
				shape["map"].(map[string]any)[k] = decode(v)
			}
			if r.Nested != nil {
				shape["nested"] = decode(r.Nested.Var)
			}
			if r.Last != nil {
				shape["last"] = decode(*r.Last)
			}
			got = append(got, shape)
		}
		require.Equal(t, []any{
			map[string]any{
				"list": []any{int64(42), "a"}, "nullable": []any{int64(7), nil, "b"},
				"map": map[string]any{"k": int64(5)}, "nested": "n", "last": int64(9),
			},
			map[string]any{"list": []any{}, "nullable": []any{}, "map": map[string]any{}},
		}, got)
	})

	t.Run("errors", func(t *testing.T) {
		type variantRow struct {
			Var types.Variant `parquet:"name=var, type=VARIANT"`
		}
		// The request shreds the VARIANT itself, so its typed_value is matched as written.
		type int32Variant struct {
			Metadata    []byte  `parquet:"name=metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Value       *[]byte `parquet:"name=value, type=BYTE_ARRAY, repetitiontype=OPTIONAL"`
			Typed_value *int32  `parquet:"name=typed_value, type=INT32, repetitiontype=OPTIONAL"`
		}
		type typedOnly struct {
			Typed_value *int64 `parquet:"name=typed_value, type=INT64, repetitiontype=OPTIONAL"`
		}
		type metadataTyped struct {
			Metadata    []byte `parquet:"name=metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Typed_value *int64 `parquet:"name=typed_value, type=INT64, repetitiontype=OPTIONAL"`
		}
		type caseFileRow struct {
			Upper metadataTyped `parquet:"name=VAR"`
			Lower typedOnly     `parquet:"name=var"`
		}
		type fileRow struct {
			Var shreddedInt64 `parquet:"name=var"`
		}
		shredded := rewriteFooter(t, writeFooterTestParquet(t, new(fileRow), fileRow{Var: typed(1)}), markVariants("var"))
		mixedCase := rewriteFooter(t, writeFooterTestParquet(t, new(caseFileRow),
			caseFileRow{Upper: metadataTyped{Metadata: metadata, Typed_value: common.ToPtr(int64(1))}, Lower: typedOnly{Typed_value: common.ToPtr(int64(2))}},
		), markVariants("VAR"))
		tests := map[string]struct {
			data   []byte
			obj    any
			opts   []ReaderOption
			errMsg string
		}{
			"shredded_request": {data: shredded, obj: new(struct {
				Var int32Variant `parquet:"name=var, type=VARIANT"`
			}), errMsg: "column var.typed_value: physical type INT32 in reader schema, INT64 in file"},
			// Folded, var.typed_value would read the plain group var beside the VARIANT VAR.
			"case_conflict": {data: mixedCase, obj: new(variantRow), opts: []ReaderOption{WithCaseInsensitive(true)}, errMsg: "outside the file's VARIANT VAR"},
		}
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				_, err := open(t, tc.data, tc.obj, tc.opts...)
				require.ErrorIs(t, err, perr.ErrSchemaMismatch)
				require.ErrorContains(t, err, tc.errMsg)
			})
		}
	})
}
