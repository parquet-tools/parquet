package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestValidateElements(t *testing.T) {
	required, optional, repeated := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	list, mapType := common.ToPtr(format.ConvertedType_LIST), common.ToPtr(format.ConvertedType_MAP)
	legacyMap := common.ToPtr(format.ConvertedType_MAP_KEY_VALUE)
	root := func(n int32) *format.SchemaElement {
		return &format.SchemaElement{Name: "root", NumChildren: common.ToPtr(n)}
	}
	const notThreeLevel = "a LIST must be three-level: one REPEATED group, not named array or <list>_tuple, holding one OPTIONAL or REQUIRED element"
	tests := map[string]struct {
		schema  []*format.SchemaElement
		wantIdx int32
		errMsg  string
	}{
		"three_level_list": {schema: []*format.SchemaElement{root(1), listElement("l", optional, list, 1), listElement("list", repeated, nil, 1), listElement("element", optional, nil, 0)}},
		"struct_element": {schema: []*format.SchemaElement{
			root(1), listElement("l", required, list, 1), listElement("bag", repeated, nil, 1), listElement("e", required, nil, 2), listElement("x", optional, nil, 0), listElement("y", optional, nil, 0),
		}},
		"map": {schema: []*format.SchemaElement{
			root(1), listElement("m", optional, mapType, 1), listElement("key_value", repeated, nil, 2), listElement("key", required, nil, 0), listElement("value", optional, nil, 0),
		}},
		"key_only_map": {schema: []*format.SchemaElement{root(1), listElement("m", required, mapType, 1), listElement("key_value", repeated, nil, 1), listElement("key", required, nil, 0)}},
		"legacy_map": {schema: []*format.SchemaElement{
			root(1), listElement("m", optional, legacyMap, 1), listElement("map", repeated, nil, 2), listElement("key", required, nil, 0), listElement("value", optional, nil, 0),
		}},
		// Old writers also annotated a MAP's key_value group MAP_KEY_VALUE.
		"annotated_key_value": {schema: []*format.SchemaElement{
			root(1), listElement("m", optional, mapType, 1), listElement("map", repeated, legacyMap, 2), listElement("key", required, nil, 0), listElement("value", optional, nil, 0),
		}},
		// Readers take each of the spec's legacy LIST layouts, but writers must not produce them.
		"two_level_list": {
			schema:  []*format.SchemaElement{root(1), listElement("l", optional, list, 1), listElement("e", repeated, nil, 0)},
			wantIdx: 1, errMsg: notThreeLevel,
		},
		"multi_field_group": {
			schema:  []*format.SchemaElement{root(1), listElement("l", optional, list, 1), listElement("bag", repeated, nil, 2), listElement("x", optional, nil, 0), listElement("y", optional, nil, 0)},
			wantIdx: 1, errMsg: notThreeLevel,
		},
		"repeated_field_in_group": {
			schema:  []*format.SchemaElement{root(1), listElement("l", optional, list, 1), listElement("list", repeated, nil, 1), listElement("element", repeated, nil, 0)},
			wantIdx: 1, errMsg: notThreeLevel,
		},
		"array_group": {
			schema:  []*format.SchemaElement{root(1), listElement("l", optional, list, 1), listElement("array", repeated, nil, 1), listElement("x", optional, nil, 0)},
			wantIdx: 1, errMsg: notThreeLevel,
		},
		"tuple_group": {
			schema:  []*format.SchemaElement{root(1), listElement("l", optional, list, 1), listElement("l_tuple", repeated, nil, 1), listElement("x", optional, nil, 0)},
			wantIdx: 1, errMsg: notThreeLevel,
		},
		"nested_two_level_list": {
			schema:  []*format.SchemaElement{root(1), listElement("l", optional, list, 1), listElement("array", repeated, list, 1), listElement("array", repeated, nil, 0)},
			wantIdx: 1, errMsg: notThreeLevel,
		},
		"list_of_two": {
			schema:  []*format.SchemaElement{root(1), listElement("l", optional, list, 2), listElement("e", repeated, nil, 0), listElement("f", repeated, nil, 0)},
			wantIdx: 1, errMsg: notThreeLevel,
		},
		"repeated_list": {
			schema:  []*format.SchemaElement{root(1), listElement("l", repeated, list, 1), listElement("list", repeated, nil, 1), listElement("element", optional, nil, 0)},
			wantIdx: 1, errMsg: "a LIST must be OPTIONAL or REQUIRED, not REPEATED",
		},
		"repeated_map": {
			schema:  []*format.SchemaElement{root(1), listElement("m", repeated, mapType, 1), listElement("key_value", repeated, nil, 1), listElement("key", required, nil, 0)},
			wantIdx: 1, errMsg: "a MAP must be OPTIONAL or REQUIRED, not REPEATED",
		},
		"map_of_three": {
			schema: []*format.SchemaElement{
				root(1), listElement("m", optional, mapType, 1), listElement("key_value", repeated, nil, 3),
				listElement("key", required, nil, 0), listElement("value", optional, nil, 0), listElement("extra", optional, nil, 0),
			},
			wantIdx: 1, errMsg: "a MAP must hold one REPEATED group of a key and possibly a value",
		},
		"map_not_repeated": {
			schema:  []*format.SchemaElement{root(1), listElement("m", optional, mapType, 1), listElement("key_value", required, nil, 1), listElement("key", required, nil, 0)},
			wantIdx: 1, errMsg: "a MAP must hold one REPEATED group of a key and possibly a value",
		},
		"optional_key": {
			schema: []*format.SchemaElement{
				root(1), listElement("m", optional, mapType, 1), listElement("key_value", repeated, nil, 2), listElement("key", optional, nil, 0), listElement("value", optional, nil, 0),
			},
			wantIdx: 1, errMsg: "a MAP key must be REQUIRED",
		},
		"repeated_value": {
			schema: []*format.SchemaElement{
				root(1), listElement("m", optional, mapType, 1), listElement("key_value", repeated, nil, 2), listElement("key", required, nil, 0), listElement("value", repeated, nil, 0),
			},
			wantIdx: 1, errMsg: "a MAP value must be OPTIONAL or REQUIRED, not REPEATED",
		},
		// A MAP_KEY_VALUE group outside a MAP reads as a MAP, so it needs a MAP's layout.
		"legacy_map_of_two": {
			schema:  []*format.SchemaElement{root(1), listElement("m", optional, legacyMap, 2), listElement("a", required, nil, 0), listElement("b", required, nil, 0)},
			wantIdx: 1, errMsg: "a MAP must hold one REPEATED group of a key and possibly a value",
		},
		// A LIST or MAP on the root would make the root the collection, so no row could be written.
		"annotated_root": {
			schema: []*format.SchemaElement{
				{Name: "root", NumChildren: common.ToPtr(int32(1)), ConvertedType: list}, listElement("list", repeated, nil, 1), listElement("element", optional, nil, 0),
			},
			errMsg: "the root cannot carry an annotation",
		},
		"bad_annotation": {
			schema: []*format.SchemaElement{
				root(2), listElement("x", optional, nil, 0), {Name: "s", Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UTF8)},
			},
			wantIdx: 2, errMsg: "BYTE_ARRAY",
		},
		// The length error leaves naming the column to the caller.
		"zero_length": {
			schema:  []*format.SchemaElement{root(1), {Name: "f", Type: common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY)}},
			wantIdx: 1, errMsg: "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromSchemaList(tt.schema)
			require.NoError(t, err)
			idx, err := ValidateElements(sh)
			if tt.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.errMsg)
			require.NotContains(t, err.Error(), "field [")
			require.Equal(t, tt.wantIdx, idx)
		})
	}
}
