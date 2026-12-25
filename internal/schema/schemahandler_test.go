package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestSchemaHandler_GetRootName(t *testing.T) {
	// Create a schema with various field types
	schema, err := NewSchemaHandlerFromStruct(new(struct {
		SimpleField  string `parquet:"name=simple_field, type=BYTE_ARRAY, convertedtype=UTF8"`
		IntField     int32  `parquet:"name=int_field, type=INT32"`
		NestedStruct struct {
			InnerField string `parquet:"name=inner_field, type=BYTE_ARRAY, convertedtype=UTF8"`
		} `parquet:"name=nested_struct"`
	}))
	require.Nil(t, err)

	// A handler carrying only Infos is enough to name the root, and one carrying
	// only SchemaElements must not index into an empty Infos.
	infosOnly := &SchemaHandler{
		Infos: []*Tag{{InName: "Custom_root", ExName: "custom_root"}},
	}
	elementsOnly := &SchemaHandler{
		SchemaElements: []*format.SchemaElement{{Name: "custom_root"}},
	}
	// SchemaElements is populated so the nil tag is reached rather than
	// short-circuited by an emptiness check on the wrong slice.
	nilInfo := &SchemaHandler{
		SchemaElements: []*format.SchemaElement{{Name: "custom_root"}},
		Infos:          []*Tag{nil},
	}

	testCases := []struct {
		name     string
		handler  *SchemaHandler
		expectIn string
		expectEx string
	}{
		{"from-struct", schema, common.ParGoRootInName, common.ParGoRootExName},
		{"empty", &SchemaHandler{}, "", ""},
		{"infos-only", infosOnly, "Custom_root", "custom_root"},
		{"elements-only", elementsOnly, "", ""},
		{"nil-info", nilInfo, "", ""},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expectIn, tc.handler.GetRootInName())
			require.Equal(t, tc.expectEx, tc.handler.GetRootExName())
		})
	}
}

func TestCheckIndexes(t *testing.T) {
	built := func(t *testing.T) *SchemaHandler {
		sh, err := NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT32"},{"Tag":"name=b, type=INT32"}]}`)
		require.NoError(t, err)
		return sh
	}
	tests := []struct {
		name    string
		sh      func(t *testing.T) *SchemaHandler
		wantErr string
	}{
		{"nil", func(*testing.T) *SchemaHandler { return nil }, ""},
		{"never indexed", func(*testing.T) *SchemaHandler {
			return &SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root"}, {Name: "a"}}}
		}, ""},
		{"as built", built, ""},
		{"elements cut", func(t *testing.T) *SchemaHandler {
			sh := built(t)
			sh.SchemaElements = sh.SchemaElements[:2]
			return sh
		}, "schema handler is inconsistent: 2 elements and 3 tags, indexed for 3"},
		{"tags cut", func(t *testing.T) *SchemaHandler {
			sh := built(t)
			sh.Infos = sh.Infos[:1]
			return sh
		}, "schema handler is inconsistent: 3 elements and 1 tags, indexed for 3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckIndexes(tt.sh(t))
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestVariantInfo(t *testing.T) {
	sh, err := NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=id, type=INT32"},
		{"Tag":"name=g","Fields":[{"Tag":"name=v, type=VARIANT, logicaltype=VARIANT, repetitiontype=OPTIONAL"}]}]}`)
	require.NoError(t, err)
	v, err := Lookup(sh, []string{"g", "v"})
	require.NoError(t, err)
	info := VariantInfo(sh, v)
	require.NotNil(t, info)
	require.Equal(t, []string{"g", "v", "metadata"}, []string(ColumnPath(sh, info.MetadataIdx)))
	require.Equal(t, []string{"g", "v", "value"}, []string(ColumnPath(sh, info.ValueIdx)))
	for _, index := range []int32{-1, 0, 1, 2, 99} {
		require.Nil(t, VariantInfo(sh, index), "element %d", index)
	}
	require.Nil(t, VariantInfo(nil, v))
}

func TestVariants(t *testing.T) {
	sh, err := NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=b, type=VARIANT, logicaltype=VARIANT, repetitiontype=OPTIONAL"},
		{"Tag":"name=id, type=INT32"},
		{"Tag":"name=g","Fields":[{"Tag":"name=a, type=VARIANT, logicaltype=VARIANT, repetitiontype=OPTIONAL"}]}]}`)
	require.NoError(t, err)
	b, err := Lookup(sh, []string{"b"})
	require.NoError(t, err)
	a, err := Lookup(sh, []string{"g", "a"})
	require.NoError(t, err)
	// Schema order, not name order.
	require.Equal(t, []int32{b, a}, Variants(sh))
	for _, index := range Variants(sh) {
		require.NotNil(t, VariantInfo(sh, index))
	}

	plain, err := NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT32"}]}`)
	require.NoError(t, err)
	require.Empty(t, Variants(plain))
	require.Nil(t, Variants(nil))
}

func TestSchemaHandler_ValidateEncodingsForDataPageVersion(t *testing.T) {
	t.Run("plain_dictionary_v1_valid", func(t *testing.T) {
		type PlainDictStruct struct {
			Field []byte `parquet:"name=field, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(PlainDictStruct))
		require.NoError(t, err)
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(1))
	})

	t.Run("plain_dictionary_v2_invalid", func(t *testing.T) {
		type PlainDictStruct struct {
			Field []byte `parquet:"name=field, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(PlainDictStruct))
		require.NoError(t, err)
		err = sh.ValidateEncodingsForDataPageVersion(2)
		require.Error(t, err)
		require.Contains(t, err.Error(), "PLAIN_DICTIONARY encoding is deprecated")
	})

	t.Run("delta_encoding_v2_valid", func(t *testing.T) {
		type DeltaStruct struct {
			Field []byte `parquet:"name=field, type=BYTE_ARRAY, encoding=DELTA_BYTE_ARRAY"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(DeltaStruct))
		require.NoError(t, err)
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(2))
	})

	t.Run("delta_byte_array_v1_valid", func(t *testing.T) {
		type DeltaStruct struct {
			Field []byte `parquet:"name=field, type=FIXED_LEN_BYTE_ARRAY, length=4, encoding=DELTA_BYTE_ARRAY"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(DeltaStruct))
		require.NoError(t, err)
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(1))
	})

	t.Run("delta_encoding_v1_invalid", func(t *testing.T) {
		type DeltaStruct struct {
			Field []byte `parquet:"name=field, type=BYTE_ARRAY, encoding=DELTA_LENGTH_BYTE_ARRAY"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(DeltaStruct))
		require.NoError(t, err)
		err = sh.ValidateEncodingsForDataPageVersion(1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "only supported for data page v2")
	})

	t.Run("rle_dictionary_both_versions_valid", func(t *testing.T) {
		type RleDictStruct struct {
			Field []byte `parquet:"name=field, type=BYTE_ARRAY, encoding=RLE_DICTIONARY"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(RleDictStruct))
		require.NoError(t, err)
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(1))
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(2))
	})

	t.Run("plain_both_versions_valid", func(t *testing.T) {
		type PlainStruct struct {
			Field []byte `parquet:"name=field, type=BYTE_ARRAY, encoding=PLAIN"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(PlainStruct))
		require.NoError(t, err)
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(1))
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(2))
	})

	t.Run("multiple_fields_one_invalid", func(t *testing.T) {
		type MixedStruct struct {
			Field1 []byte `parquet:"name=field1, type=BYTE_ARRAY, encoding=PLAIN"`
			Field2 []byte `parquet:"name=field2, type=BYTE_ARRAY, encoding=DELTA_LENGTH_BYTE_ARRAY"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(MixedStruct))
		require.NoError(t, err)
		// v2 should be fine
		require.NoError(t, sh.ValidateEncodingsForDataPageVersion(2))
		// v1 should fail due to DELTA_LENGTH_BYTE_ARRAY
		err = sh.ValidateEncodingsForDataPageVersion(1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Field2")
	})
}

func TestCheckedNames(t *testing.T) {
	sh := &SchemaHandler{Infos: []*Tag{{InName: "ID", ExName: "id"}, nil}}
	for _, tc := range []struct {
		lookup func(int32) (string, error)
		want   string
	}{{sh.GetInName, "ID"}, {sh.GetExName, "id"}} {
		name, err := tc.lookup(0)
		require.NoError(t, err)
		require.Equal(t, tc.want, name)
		for _, idx := range []int32{-1, 1, 2, 2147483647} {
			_, err = tc.lookup(idx)
			require.Error(t, err)
		}
	}
}
