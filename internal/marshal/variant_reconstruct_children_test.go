package marshal

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
)

// TestVariantReconstructor_reconstructElementChildren covers LIST elements with struct children
// other than a VARIANT's, which take reconstructElementChildren.
func TestVariantReconstructor_reconstructElementChildren(t *testing.T) {
	t.Run("list_of_struct_elements", func(t *testing.T) {
		// Root.Var is a LIST whose Element holds A int32 and B string, with two
		// values in row 0.

		sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var struct {
				List []struct {
					Element struct {
						A int32  `parquet:"name=A, type=INT32"`
						B string `parquet:"name=B, type=BYTE_ARRAY, convertedtype=UTF8"`
					} `parquet:"name=Element"`
				} `parquet:"name=List, repetitiontype=REPEATED"`
			} `parquet:"name=Var, type=LIST"`
		}))

		tables, tableBgn, tableEnd := leafTables(t, sh, map[string]*layout.Table{
			"Var.List.Element.A": column([]any{int32(10), int32(20)}, []int32{0, 1}, []int32{1, 1}),
			"Var.List.Element.B": column([]any{"hello", "world"}, []int32{0, 1}, []int32{1, 1}),
		})
		r := &variantReconstructor{index: elementAt(t, sh, "Var"), tables: tables, SchemaHandler: sh}

		// Call reconstructValue at the Element group directly so its Go name routes to
		// reconstructElementChildren without the ConvertedType=LIST detour.
		res, err := r.reconstructValue(elementAt(t, sh, "Var.List.Element"), 0, tableBgn, tableEnd, nil)
		require.NoError(t, err)

		slice, ok := res.([]any)
		require.True(t, ok, "expected []any, got %T", res)
		require.Len(t, slice, 2)

		elem0 := slice[0].(map[string]any)
		require.Equal(t, int32(10), elem0["A"])
		require.Equal(t, "hello", elem0["B"])

		elem1 := slice[1].(map[string]any)
		require.Equal(t, int32(20), elem1["A"])
		require.Equal(t, "world", elem1["B"])
	})

	t.Run("list_of_single_field_elements", func(t *testing.T) {
		// Single non-variant child — exercises the len(elementMap)==1 branch in elementFromMap.
		sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var struct {
				List []struct {
					Element struct {
						A int32 `parquet:"name=A, type=INT32"`
					} `parquet:"name=Element"`
				} `parquet:"name=List, repetitiontype=REPEATED"`
			} `parquet:"name=Var, type=LIST"`
		}))

		tables, tableBgn, tableEnd := leafTables(t, sh, map[string]*layout.Table{
			"Var.List.Element.A": column([]any{int32(7), int32(8)}, []int32{0, 1}, []int32{1, 1}),
		})
		r := &variantReconstructor{index: elementAt(t, sh, "Var"), tables: tables, SchemaHandler: sh}

		// Call at the Element group directly to exercise the Element route.
		res, err := r.reconstructValue(elementAt(t, sh, "Var.List.Element"), 0, tableBgn, tableEnd, nil)
		require.NoError(t, err)

		slice, ok := res.([]any)
		require.True(t, ok, "expected []any, got %T", res)
		require.Len(t, slice, 2)

		elem0 := slice[0].(map[string]any)
		require.Equal(t, int32(7), elem0["A"])
		elem1 := slice[1].(map[string]any)
		require.Equal(t, int32(8), elem1["A"])
	})
}
