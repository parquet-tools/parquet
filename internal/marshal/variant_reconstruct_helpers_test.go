package marshal

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

func TestToByteSlice(t *testing.T) {
	t.Run("nil_input_returns_nil", func(t *testing.T) {
		result, err := toByteSlice(nil, "field")
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("byte_slice_passes_through", func(t *testing.T) {
		input := []byte{0x01, 0x02, 0x03}
		result, err := toByteSlice(input, "field")
		require.NoError(t, err)
		require.Equal(t, input, result)
	})

	t.Run("string_converts_to_bytes", func(t *testing.T) {
		result, err := toByteSlice("hello", "field")
		require.NoError(t, err)
		require.Equal(t, []byte("hello"), result)
	})

	t.Run("unexpected_type_returns_error", func(t *testing.T) {
		result, err := toByteSlice(int32(42), "myfield")
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected myfield type")
		require.Nil(t, result)
	})
}

func TestResolveMetadata(t *testing.T) {
	t.Run("nil_val_uses_fallback", func(t *testing.T) {
		fallback := []byte{0xAA, 0xBB}
		result, err := resolveMetadata(nil, fallback)
		require.NoError(t, err)
		require.Equal(t, fallback, result)
	})

	t.Run("non_nil_val_returned_directly", func(t *testing.T) {
		val := []byte{0x01, 0x00, 0x00}
		fallback := []byte{0xAA, 0xBB}
		result, err := resolveMetadata(val, fallback)
		require.NoError(t, err)
		require.Equal(t, val, result)
	})

	t.Run("empty_val_uses_fallback", func(t *testing.T) {
		fallback := []byte{0xCC, 0xDD}
		result, err := resolveMetadata([]byte{}, fallback)
		require.NoError(t, err)
		require.Equal(t, fallback, result)
	})

	t.Run("empty_val_and_empty_fallback_returns_default", func(t *testing.T) {
		result, err := resolveMetadata(nil, nil)
		require.NoError(t, err)
		require.Equal(t, defaultVariantMetadata, result)
	})

	t.Run("invalid_type_returns_error", func(t *testing.T) {
		result, err := resolveMetadata(int32(99), nil)
		require.Error(t, err)
		require.Nil(t, result)
	})
}

func TestMetadataForElements(t *testing.T) {
	inherited := elementMetadata{{1}, {2}}
	got, err := metadataForElements(nil, inherited)
	require.NoError(t, err)
	require.Equal(t, inherited, got)
	got, err = metadataForElements([]any{nil, "own"}, inherited)
	require.NoError(t, err)
	require.Equal(t, elementMetadata{{1}, []byte("own")}, got)
	_, err = metadataForElements([]any{nil, 99}, inherited)
	require.ErrorContains(t, err, "variant element 1 metadata")
	require.Equal(t, defaultVariantMetadata, inherited.at(2))
	require.Equal(t, []byte{1}, inherited[:1].at(2))
}

func TestIsVariantResultNull(t *testing.T) {
	t.Run("empty_value_returns_true", func(t *testing.T) {
		v := types.Variant{Metadata: defaultVariantMetadata, Value: []byte{}}
		require.True(t, isVariantResultNull(v))
	})

	t.Run("single_zero_byte_returns_true", func(t *testing.T) {
		v := types.Variant{Metadata: defaultVariantMetadata, Value: []byte{0x00}}
		require.True(t, isVariantResultNull(v))
	})

	t.Run("non_empty_non_null_returns_false", func(t *testing.T) {
		v := types.Variant{Metadata: defaultVariantMetadata, Value: types.EncodeVariantInt8(42)}
		require.False(t, isVariantResultNull(v))
	})

	t.Run("single_non_zero_byte_returns_false", func(t *testing.T) {
		v := types.Variant{Metadata: defaultVariantMetadata, Value: []byte{0x01}}
		require.False(t, isVariantResultNull(v))
	})
}

func TestBuildVariantResults(t *testing.T) {
	metadata := types.EncodeVariantMetadata([]string{})
	value := types.EncodeVariantInt8(7)

	t.Run("happy_path_with_metadata_value_typed", func(t *testing.T) {
		metadataValues := elementMetadata{metadata}
		valueValues := []any{value}
		typedValueValues := []any{nil}

		results, err := buildVariantResults(1, valueValues, typedValueValues, metadataValues)
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, metadata, results[0].Metadata)
	})

	t.Run("metadata_from_fallback_when_not_provided", func(t *testing.T) {
		results, err := buildVariantResults(1, []any{value}, nil, elementMetadata{metadata})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, metadata, results[0].Metadata)
	})

	t.Run("invalid_value_type_returns_error", func(t *testing.T) {
		metadataValues := elementMetadata{metadata}
		valueValues := []any{int32(99)} // unexpected type for value
		results, err := buildVariantResults(1, valueValues, nil, metadataValues)
		require.Error(t, err)
		require.Nil(t, results)
	})

	t.Run("multiple_elements", func(t *testing.T) {
		val2 := types.EncodeVariantInt8(8)
		metadataValues := elementMetadata{metadata, metadata}
		valueValues := []any{value, val2}

		results, err := buildVariantResults(2, valueValues, nil, metadataValues)
		require.NoError(t, err)
		require.Len(t, results, 2)
	})
}

func TestVariantResultsToAny(t *testing.T) {
	metadata := types.EncodeVariantMetadata([]string{})
	nonNullVariant := types.Variant{Metadata: metadata, Value: types.EncodeVariantInt8(5)}
	nullVariant := types.Variant{Metadata: metadata, Value: types.EncodeVariantNull()}

	t.Run("is_repeated_true_returns_slice_of_any", func(t *testing.T) {
		results := []types.Variant{nonNullVariant, nullVariant}
		result, err := variantResultsToAny(results, true)
		require.NoError(t, err)
		slice, ok := result.([]any)
		require.True(t, ok)
		require.Len(t, slice, 2)
		require.Equal(t, nonNullVariant, slice[0])
		require.Nil(t, slice[1])
	})

	t.Run("is_repeated_false_returns_single_value", func(t *testing.T) {
		results := []types.Variant{nonNullVariant}
		result, err := variantResultsToAny(results, false)
		require.NoError(t, err)
		require.Equal(t, nonNullVariant, result)
	})

	t.Run("is_repeated_false_null_variant_returns_nil", func(t *testing.T) {
		results := []types.Variant{nullVariant}
		result, err := variantResultsToAny(results, false)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("is_repeated_true_all_non_null", func(t *testing.T) {
		val2 := types.Variant{Metadata: metadata, Value: types.EncodeVariantInt8(10)}
		results := []types.Variant{nonNullVariant, val2}
		result, err := variantResultsToAny(results, true)
		require.NoError(t, err)
		slice, ok := result.([]any)
		require.True(t, ok)
		require.Len(t, slice, 2)
		require.Equal(t, nonNullVariant, slice[0])
		require.Equal(t, val2, slice[1])
	})
}

func TestElementFromMap(t *testing.T) {
	metadata := types.EncodeVariantMetadata([]string{})
	value := types.EncodeVariantInt8(42)

	t.Run("metadata_bytes_and_value_routes_to_variant", func(t *testing.T) {
		result := elementFromMap(map[string]any{"Metadata": metadata, "Value": value}, nil)
		v, ok := result.(types.Variant)
		require.True(t, ok)
		require.Equal(t, metadata, v.Metadata)
	})

	t.Run("only_typed_value_routes_to_variant", func(t *testing.T) {
		result := elementFromMap(map[string]any{"Typed_value": int32(5)}, nil)
		_, ok := result.(types.Variant)
		require.True(t, ok)
	})

	t.Run("only_value_routes_to_variant", func(t *testing.T) {
		result := elementFromMap(map[string]any{"Value": value}, nil)
		_, ok := result.(types.Variant)
		require.True(t, ok)
	})

	t.Run("single_non_variant_field_returns_map", func(t *testing.T) {
		m := map[string]any{"FieldA": int32(99)}
		result := elementFromMap(m, nil)
		require.Equal(t, m, result)
	})

	t.Run("multiple_non_variant_fields_returns_map", func(t *testing.T) {
		m := map[string]any{"A": int32(1), "B": "hello"}
		result := elementFromMap(m, nil)
		require.Equal(t, m, result)
	})
}

func TestReconstructElementVariant(t *testing.T) {
	metadata := types.EncodeVariantMetadata([]string{})
	value := types.EncodeVariantInt8(7)

	t.Run("metadata_as_bytes", func(t *testing.T) {
		result := reconstructElementVariant(map[string]any{"Metadata": metadata, "Value": value}, nil)
		v, ok := result.(types.Variant)
		require.True(t, ok)
		require.Equal(t, metadata, v.Metadata)
	})

	t.Run("metadata_as_string", func(t *testing.T) {
		result := reconstructElementVariant(map[string]any{"Metadata": string(metadata)}, nil)
		v, ok := result.(types.Variant)
		require.True(t, ok)
		require.Equal(t, metadata, v.Metadata)
	})

	t.Run("uses_fallback_metadata_when_absent", func(t *testing.T) {
		fallback := types.EncodeVariantMetadata([]string{"x"})
		result := reconstructElementVariant(map[string]any{"Value": value}, fallback)
		v, ok := result.(types.Variant)
		require.True(t, ok)
		require.Equal(t, fallback, v.Metadata)
	})

	t.Run("uses_default_metadata_when_no_fallback", func(t *testing.T) {
		result := reconstructElementVariant(map[string]any{"Value": value}, nil)
		v, ok := result.(types.Variant)
		require.True(t, ok)
		require.Equal(t, defaultVariantMetadata, v.Metadata)
	})

	t.Run("metadata_unexpected_type_falls_back", func(t *testing.T) {
		// Non-bytes/string metadata is ignored; fallback or default is used instead.
		fallback := types.EncodeVariantMetadata([]string{})
		result := reconstructElementVariant(map[string]any{"Metadata": int32(99)}, fallback)
		v, ok := result.(types.Variant)
		require.True(t, ok)
		require.Equal(t, fallback, v.Metadata)
	})
}

func TestShreddedValue(t *testing.T) {
	path := func(names ...string) string {
		return strings.Join(append([]string{"Root", "Var"}, names...), common.ParGoPathDelimiter)
	}
	date, unsigned := format.Type_INT32, format.Type_INT32
	sh := &schema.SchemaHandler{
		MapIndex: map[string]int32{path("Typed_value"): 1, path("TypedValue"): 2, path("Value"): 3, path("Group", "typed_value"): 4},
		SchemaElements: []*format.SchemaElement{
			{Name: "Root"},
			{Name: "typed_value", Type: &date, LogicalType: &format.LogicalType{DATE: format.NewDateType()}},
			{Name: "typed_value", Type: &unsigned, LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32}}},
			{Name: "value"},
			{Name: "typed_value"},
		},
		InPathToExPath: map[string]string{path("TypedValue"): "root\x01var\x01typed_value"},
	}
	encodedDate := types.Variant{Value: []byte{0x2c, 0x42, 0x4e, 0x00, 0x00}}
	r := &variantReconstructor{SchemaHandler: sh}
	require.NoError(t, r.indexShreddedPrimitive(path("Typed_value")))
	require.NoError(t, r.indexShreddedPrimitive(path("Value")))
	require.Len(t, r.primitives, 1)

	tests := map[string]struct {
		path string
		val  any
		want any
	}{
		"date":           {path: path("Typed_value"), val: int32(20034), want: encodedDate},
		"null_date":      {path: path("Typed_value")},
		"repeated_dates": {path: path("Typed_value"), val: []any{int32(20034), nil}, want: []any{encodedDate, nil}},
		"not_typed":      {path: path("Value"), val: int32(20034), want: int32(20034)},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := r.shreddedValue(tc.path, tc.val)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	refused := map[string]struct {
		path    string
		message string
	}{
		"unsigned":         {path("TypedValue"), "typed_value column var.typed_value: INT32 IntType({BitWidth:32 IsSigned:false}) is not a type"},
		"no_physical_type": {path("Group", "typed_value"), "without a physical type"},
		"no_element":       {path("Missing", "typed_value"), "without a physical type"},
	}
	for name, tc := range refused {
		t.Run("refused_"+name, func(t *testing.T) {
			require.ErrorContains(t, (&variantReconstructor{SchemaHandler: sh}).indexShreddedPrimitive(tc.path), tc.message)
		})
	}

	t.Run("bad_value", func(t *testing.T) {
		_, err := r.shreddedValue(path("Typed_value"), []any{int64(1)})
		require.ErrorContains(t, err, "int64 is not a DATE")
	})
}
