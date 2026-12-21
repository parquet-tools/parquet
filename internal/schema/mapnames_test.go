package schema

import (
	"reflect"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

// mapSchema builds root { required group m (MAP) { repeated group <middle> { required int32 <key>; optional int32 <value>; ... } } }.
func mapSchema(middle string, fields ...string) []*format.SchemaElement {
	required, optional, repeated := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	elements := []*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(1))},
		{Name: "m", RepetitionType: &required, ConvertedType: common.ToPtr(format.ConvertedType_MAP), NumChildren: common.ToPtr(int32(1))},
		{Name: middle, RepetitionType: &repeated, NumChildren: common.ToPtr(int32(len(fields)))},
	}
	for i, field := range fields {
		rt := required
		if i > 0 {
			rt = optional
		}
		elements = append(elements, &format.SchemaElement{Name: field, RepetitionType: &rt, Type: common.ToPtr(format.Type_INT32)})
	}
	return elements
}

func TestNewSchemaHandlerFromSchemaListMapNames(t *testing.T) {
	tests := []struct {
		name    string
		schema  []*format.SchemaElement
		wantMap bool
		inPath  []string // of the second field
		exPath  []string
	}{
		{
			name:    "spec_names",
			schema:  mapSchema("key_value", "key", "value"),
			wantMap: true,
			inPath:  []string{"Root", "M", "Key_value", "Value"},
			exPath:  []string{"root", "m", "key_value", "value"},
		},
		{
			name: "impala_names",
			schema: func() []*format.SchemaElement {
				elements := mapSchema("map", "key", "value")
				elements[2].ConvertedType = common.ToPtr(format.ConvertedType_MAP_KEY_VALUE)
				return elements
			}(),
			wantMap: true,
			inPath:  []string{"Root", "M", "Key_value", "Value"},
			exPath:  []string{"root", "m", "map", "value"},
		},
		{
			name:    "custom_names",
			schema:  mapSchema("entries", "k", "v"),
			wantMap: true,
			inPath:  []string{"Root", "M", "Key_value", "Value"},
			exPath:  []string{"root", "m", "entries", "v"},
		},
		{
			// Position, not name, says which field is the key.
			name:    "swapped_names",
			schema:  mapSchema("key_value", "value", "key"),
			wantMap: true,
			inPath:  []string{"Root", "M", "Key_value", "Value"},
			exPath:  []string{"root", "m", "key_value", "key"},
		},
		{
			name: "logical_type_only",
			schema: func() []*format.SchemaElement {
				elements := mapSchema("entries", "k", "v")
				elements[1].ConvertedType = nil
				elements[1].LogicalType = &format.LogicalType{MAP: format.NewMapType()}
				return elements
			}(),
			wantMap: true,
			inPath:  []string{"Root", "M", "Key_value", "Value"},
			exPath:  []string{"root", "m", "entries", "v"},
		},
		{
			name: "legacy_map_key_value",
			schema: func() []*format.SchemaElement {
				elements := mapSchema("map", "key", "value")
				elements[1].ConvertedType = common.ToPtr(format.ConvertedType_MAP_KEY_VALUE)
				return elements
			}(),
			wantMap: true,
			inPath:  []string{"Root", "M", "Key_value", "Value"},
			exPath:  []string{"root", "m", "map", "value"},
		},
		{
			name: "unannotated",
			schema: func() []*format.SchemaElement {
				elements := mapSchema("entries", "k", "v")
				elements[1].ConvertedType = nil
				return elements
			}(),
			inPath: []string{"Root", "M", "Entries", "V"},
			exPath: []string{"root", "m", "entries", "v"},
		},
		{
			name: "required_middle",
			schema: func() []*format.SchemaElement {
				elements := mapSchema("entries", "k", "v")
				elements[2].RepetitionType = common.ToPtr(format.FieldRepetitionType_REQUIRED)
				return elements
			}(),
			inPath: []string{"Root", "M", "Entries", "V"},
			exPath: []string{"root", "m", "entries", "v"},
		},
		{
			name:   "three_fields",
			schema: mapSchema("entries", "k", "v", "w"),
			inPath: []string{"Root", "M", "Entries", "V"},
			exPath: []string{"root", "m", "entries", "v"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromSchemaList(tt.schema)
			require.NoError(t, err)
			require.Equal(t, common.PathToStr(tt.inPath), sh.ExPathToInPath[common.PathToStr(tt.exPath)])
			got, err := sh.GetType(common.PathToStr([]string{"Root", "M"}))
			require.NoError(t, err)
			if tt.wantMap {
				require.Equal(t, reflect.TypeFor[map[int32]*int32](), got)
			} else {
				require.NotEqual(t, reflect.Map, got.Kind())
			}
		})
	}
}

func TestNewSchemaHandlerFromJSONMapNames(t *testing.T) {
	tests := map[string]struct {
		schema string
		inPath []string
		exPath []string
	}{
		"map_type": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=m, type=MAP","Fields":[
				{"Tag":"name=k, type=INT32"},{"Tag":"name=v, type=INT32, repetitiontype=OPTIONAL"}]}]}`,
			inPath: []string{"Root", "M", "Key_value", "Value"},
			exPath: []string{"root", "m", "key_value", "v"},
		},
		"spelled_out": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=m, convertedtype=MAP","Fields":[
				{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[
				{"Tag":"name=k, type=INT32"},{"Tag":"name=v, type=INT32, repetitiontype=OPTIONAL"}]}]}]}`,
			inPath: []string{"Root", "M", "Key_value", "Value"},
			exPath: []string{"root", "m", "entries", "v"},
		},
		"logical_type": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=m, logicaltype=MAP","Fields":[
				{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[
				{"Tag":"name=k, type=INT32"},{"Tag":"name=v, type=INT32, repetitiontype=OPTIONAL"}]}]}]}`,
			inPath: []string{"Root", "M", "Key_value", "Value"},
			exPath: []string{"root", "m", "entries", "v"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromJSON(tt.schema)
			require.NoError(t, err)
			require.Equal(t, common.PathToStr(tt.inPath), sh.ExPathToInPath[common.PathToStr(tt.exPath)])
			got, err := sh.GetType(common.PathToStr([]string{"Root", "M"}))
			require.NoError(t, err)
			require.Equal(t, reflect.TypeFor[map[int32]*int32](), got)
		})
	}
}

func TestUseSpecMapNames(t *testing.T) {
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
			UseSpecMapNames(sh)
			require.Equal(t, common.PathToStr(tt.inPath), sh.ExPathToInPath[common.PathToStr(tt.exPath)])
			require.Equal(t, format.ConvertedType_MAP, sh.SchemaElements[1].GetConvertedType())
			lt := sh.SchemaElements[1].LogicalType
			require.Equal(t, name == "legacy_map", lt != nil && lt.IsSetMAP())
			// The caller's elements keep the legacy annotation.
			require.Equal(t, original, tt.schema)
		})
	}
}

func TestIsMapKeyValue(t *testing.T) {
	sh, err := NewSchemaHandlerFromSchemaList(mapSchema("entries", "k", "v"))
	require.NoError(t, err)
	for idx, want := range map[int32]bool{-1: false, 0: false, 1: false, 2: true, 3: false, 4: false, 5: false} {
		require.Equal(t, want, IsMapKeyValue(sh, idx), "index %d", idx)
	}

	notMap, err := NewSchemaHandlerFromSchemaList(mapSchema("entries", "k", "v", "w"))
	require.NoError(t, err)
	require.False(t, IsMapKeyValue(notMap, 2))

	// An element missing from IndexMap has no parent to check.
	unindexed := &SchemaHandler{SchemaElements: []*format.SchemaElement{{}, {}}}
	require.False(t, IsMapKeyValue(unindexed, 1))
}

func TestKeyOnlyMap(t *testing.T) {
	// A key_value group annotated MAP_KEY_VALUE holds only a required key, so it is no MAP itself.
	nested := mapSchema("key_value", "key")
	nested[2].ConvertedType = common.ToPtr(format.ConvertedType_MAP_KEY_VALUE)
	legacy := mapSchema("map", "key")
	legacy[1].ConvertedType = common.ToPtr(format.ConvertedType_MAP_KEY_VALUE)
	tests := map[string]struct {
		schema []*format.SchemaElement
		inPath []string // of the key, which keeps its names
		exPath []string
	}{
		"custom_names":    {schema: mapSchema("entries", "k"), inPath: []string{"Root", "M", "Entries", "K"}, exPath: []string{"root", "m", "entries", "k"}},
		"annotated_group": {schema: nested, inPath: []string{"Root", "M", "Key_value", "Key"}, exPath: []string{"root", "m", "key_value", "key"}},
		"legacy_map":      {schema: legacy, inPath: []string{"Root", "M", "Map", "Key"}, exPath: []string{"root", "m", "map", "key"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromSchemaList(tt.schema)
			require.NoError(t, err)
			keyPath := common.PathToStr(tt.inPath)
			require.Equal(t, keyPath, sh.ExPathToInPath[common.PathToStr(tt.exPath)])
			require.True(t, IsMapKeyValue(sh, 2))
			require.False(t, IsMapKeyValue(sh, 3))
			pos, ok := MapFieldPosition(sh, 3)
			require.True(t, ok)
			require.Zero(t, pos)
			key, ok := MapField(sh, 1, 0)
			require.True(t, ok)
			require.Equal(t, int32(3), key)
			_, ok = MapField(sh, 1, 1)
			require.False(t, ok)
			// Go has no map type for keys alone, so the MAP reads as its group.
			got, err := sh.GetType(common.PathToStr([]string{"Root", "M"}))
			require.NoError(t, err)
			require.Equal(t, reflect.Struct, got.Kind())
			require.False(t, ReadsAsMap(sh, 1))

			UseSpecMapNames(sh)
			require.Equal(t, keyPath, sh.ExPathToInPath[common.PathToStr([]string{"root", "m", "key_value", "key"})])
			require.Equal(t, format.ConvertedType_MAP, sh.SchemaElements[1].GetConvertedType())
		})
	}
}

func TestMapFieldLookups(t *testing.T) {
	sh, err := NewSchemaHandlerFromSchemaList(mapSchema("entries", "k", "v"))
	require.NoError(t, err)
	for idx, want := range map[int32]int{3: 0, 4: 1} {
		pos, ok := MapFieldPosition(sh, idx)
		require.True(t, ok)
		require.Equal(t, want, pos)
		field, ok := MapField(sh, 1, want)
		require.True(t, ok)
		require.Equal(t, idx, field)
	}
	for _, idx := range []int32{-1, 0, 1, 2, 5} {
		_, ok := MapFieldPosition(sh, idx)
		require.False(t, ok, "index %d", idx)
	}
	for _, idx := range []int32{-1, 0, 2, 3, 5} {
		_, ok := MapField(sh, idx, 0)
		require.False(t, ok, "index %d", idx)
	}
	for _, pos := range []int{-1, 2} {
		_, ok := MapField(sh, 1, pos)
		require.False(t, ok, "position %d", pos)
	}
	// A children map that no longer lists the key finds no position for it.
	stale := *sh
	stale.childrenMap = slices.Clone(sh.childrenMap)
	stale.childrenMap[2] = []int32{4}
	_, ok := MapFieldPosition(&stale, 3)
	require.False(t, ok)
	require.True(t, ReadsAsMap(sh, 1))
	require.False(t, ReadsAsMap(sh, -1))
	require.False(t, ReadsAsList(sh, 1))
}
