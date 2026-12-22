package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestUseSpecNamesMap(t *testing.T) {
	legacy := mapSchema("map", "key", "value")
	legacy[1].ConvertedType = common.ToPtr(format.ConvertedType_MAP_KEY_VALUE)
	tests := map[string]struct {
		schema []*format.SchemaElement
		inPath []string // of the second field
		exPath []string
	}{
		"custom_names":  {schema: mapSchema("entries", "k", "v"), inPath: []string{"Root", "M", "Key_value", "Value"}, exPath: []string{"root", "m", "key_value", "value"}},
		"swapped_names": {schema: mapSchema("key_value", "value", "key"), inPath: []string{"Root", "M", "Key_value", "Value"}, exPath: []string{"root", "m", "key_value", "value"}},
		"legacy_map":    {schema: legacy, inPath: []string{"Root", "M", "Key_value", "Value"}, exPath: []string{"root", "m", "key_value", "value"}},
		"not_a_map":     {schema: mapSchema("entries", "k", "v", "w"), inPath: []string{"Root", "M", "Entries", "V"}, exPath: []string{"root", "m", "entries", "v"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			original := common.CloneMetadata(tt.schema)
			sh, err := NewSchemaHandlerFromSchemaList(tt.schema)
			require.NoError(t, err)
			// A handler without a cached children map builds one.
			sh.childrenMap = nil
			UseSpecNames(sh)
			require.Equal(t, common.PathToStr(tt.inPath), sh.ExPathToInPath[common.PathToStr(tt.exPath)])
			require.Equal(t, format.ConvertedType_MAP, sh.SchemaElements[1].GetConvertedType())
			lt := sh.SchemaElements[1].LogicalType
			require.Equal(t, name == "legacy_map", lt != nil && lt.IsSetMAP())
			// The caller's elements keep the legacy annotation.
			require.Equal(t, original, tt.schema)
		})
	}
}

func TestUseSpecNamesList(t *testing.T) {
	required, optional, repeated := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	list, mapType := common.ToPtr(format.ConvertedType_LIST), common.ToPtr(format.ConvertedType_MAP)
	root := &format.SchemaElement{Name: "root", NumChildren: common.ToPtr(int32(1))}
	tests := map[string]struct {
		schema []*format.SchemaElement
		want   []string // file names, in schema order
	}{
		"three_level": {
			schema: []*format.SchemaElement{root, listElement("l", optional, list, 1), listElement("bag", repeated, nil, 1), listElement("array_element", optional, nil, 0)},
			want:   []string{"root", "l", "list", "element"},
		},
		"legacy_array": {
			schema: []*format.SchemaElement{root, listElement("l", optional, list, 1), listElement("array", repeated, nil, 1), listElement("x", optional, nil, 0)},
			want:   []string{"root", "l", "array", "x"},
		},
		"legacy_tuple": {
			schema: []*format.SchemaElement{root, listElement("l", optional, list, 1), listElement("l_tuple", repeated, nil, 1), listElement("x", optional, nil, 0)},
			want:   []string{"root", "l", "l_tuple", "x"},
		},
		"two_level": {
			schema: []*format.SchemaElement{root, listElement("l", optional, list, 1), listElement("e", repeated, nil, 0)},
			want:   []string{"root", "l", "e"},
		},
		"nested": {
			schema: []*format.SchemaElement{
				root, listElement("l", optional, list, 1), listElement("bag", repeated, nil, 1),
				listElement("inner", required, list, 1), listElement("b", repeated, nil, 1), listElement("e", optional, nil, 0),
			},
			want: []string{"root", "l", "list", "element", "list", "element"},
		},
		// A LIST renamed as an element or a MAP value keeps its <list>_tuple wrapper the element itself.
		"element_tuple": {
			schema: []*format.SchemaElement{
				root, listElement("l", optional, list, 1), listElement("bag", repeated, nil, 1),
				listElement("inner", required, list, 1), listElement("inner_tuple", repeated, nil, 1), listElement("x", optional, nil, 0),
			},
			want: []string{"root", "l", "list", "element", "element_tuple", "x"},
		},
		// Only a group with one field that is not repeated needs its <list>_tuple name to stay the element.
		"map_value_tuple_leaf": {
			schema: []*format.SchemaElement{
				root, listElement("m", required, mapType, 1), listElement("entries", repeated, nil, 2), listElement("k", required, nil, 0),
				listElement("v", optional, list, 1), listElement("v_tuple", repeated, nil, 0),
			},
			want: []string{"root", "m", "key_value", "key", "value", "v_tuple"},
		},
		"element_tuple_two_fields": {
			schema: []*format.SchemaElement{
				root, listElement("l", optional, list, 1), listElement("bag", repeated, nil, 1),
				listElement("inner", required, list, 1), listElement("inner_tuple", repeated, nil, 2), listElement("x", optional, nil, 0), listElement("y", optional, nil, 0),
			},
			want: []string{"root", "l", "list", "element", "inner_tuple", "x", "y"},
		},
		"element_tuple_repeated_field": {
			schema: []*format.SchemaElement{
				root, listElement("l", optional, list, 1), listElement("bag", repeated, nil, 1),
				listElement("inner", required, list, 1), listElement("inner_tuple", repeated, nil, 1), listElement("x", repeated, nil, 0),
			},
			want: []string{"root", "l", "list", "element", "inner_tuple", "x"},
		},
		"map_value_tuple": {
			schema: []*format.SchemaElement{
				root, listElement("m", required, mapType, 1), listElement("entries", repeated, nil, 2), listElement("k", required, nil, 0),
				listElement("v", optional, list, 1), listElement("v_tuple", repeated, nil, 1), listElement("x", optional, nil, 0),
			},
			want: []string{"root", "m", "key_value", "key", "value", "value_tuple", "x"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			original := common.CloneMetadata(tt.schema)
			sh, err := NewSchemaHandlerFromSchemaList(tt.schema)
			require.NoError(t, err)
			UseSpecNames(sh)
			var got []string
			for _, info := range sh.Infos {
				got = append(got, info.ExName)
			}
			require.Equal(t, tt.want, got)
			require.Equal(t, original, tt.schema)

			// The renamed file reads with the same LIST layout.
			written := common.CloneMetadata(sh.SchemaElements)
			for i, elem := range written {
				elem.Name = got[i]
			}
			reread, err := NewSchemaHandlerFromSchemaList(written)
			require.NoError(t, err)
			for idx := range written {
				require.Equal(t, sh.IsListWrapper(int32(idx)), reread.IsListWrapper(int32(idx)), "element %s", got[idx])
				require.Equal(t, ReadsAsList(sh, int32(idx)), ReadsAsList(reread, int32(idx)), "element %s", got[idx])
			}
		})
	}
}
