package reader

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
	"github.com/parquet-tools/parquet/internal/writer"
)

func TestConvertToJSONFriendly_OldListFormat(t *testing.T) {
	type inner struct {
		Array []int32 `json:"array"`
	}
	type row struct {
		Array []inner `json:"array"`
	}
	input := row{Array: []inner{{Array: []int32{1, 2}}, {Array: []int32{3}}}}

	testCases := map[string]struct {
		convertedType *format.ConvertedType
		logicalType   *format.LogicalType
		expected      string
	}{
		"converted-type": {common.ToPtr(format.ConvertedType_LIST), nil, `{"array":[[1,2],[3]]}`},
		"logical-type":   {nil, &format.LogicalType{LIST: format.NewListType()}, `{"array":[[1,2],[3]]}`},
		"no-annotation":  {nil, nil, `{"array":[{"array":[1,2]},{"array":[3]}]}`},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			sh, shErr := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
				{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
				{Name: "array", RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED), ConvertedType: tc.convertedType, LogicalType: tc.logicalType, NumChildren: common.ToPtr(int32(1))},
				{Name: "array", RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED), Type: common.ToPtr(format.Type_INT32)},
			})
			require.NoError(t, shErr)
			result, err := ConvertToJSONFriendly(input, sh)
			require.NoError(t, err)
			raw, err := json.Marshal(result)
			require.NoError(t, err)
			require.JSONEq(t, tc.expected, string(raw))
		})
	}
}

// A LIST whose two-level repeated group is itself a two-level list, as in parquet-testing's old_list_structure.
func TestConvertToJSONFriendly_NestedOldListFormat(t *testing.T) {
	type inner struct {
		Array []int32 `json:"array"`
	}
	type outer struct {
		Array []inner `json:"array"`
	}
	type row struct {
		A outer `json:"a"`
	}
	sh, shErr := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
		{Name: "a", RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED), ConvertedType: common.ToPtr(format.ConvertedType_LIST), NumChildren: common.ToPtr(int32(1))},
		{Name: "array", RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED), ConvertedType: common.ToPtr(format.ConvertedType_LIST), NumChildren: common.ToPtr(int32(1))},
		{Name: "array", RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED), Type: common.ToPtr(format.Type_INT32)},
	})
	require.NoError(t, shErr)

	result, err := ConvertToJSONFriendly(row{A: outer{Array: []inner{{Array: []int32{1, 2}}, {Array: []int32{3, 4}}}}}, sh)
	require.NoError(t, err)
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	require.JSONEq(t, `{"a":[[1,2],[3,4]]}`, string(raw))
}

// Each spec backward-compatibility rule that makes the repeated field the element renders v as a list of it.
func TestConvertToJSONFriendly_LegacyListElement(t *testing.T) {
	repeated := common.ToPtr(format.FieldRepetitionType_REPEATED)
	required := common.ToPtr(format.FieldRepetitionType_REQUIRED)
	int32Type := common.ToPtr(format.Type_INT32)
	listGroup := func(annotated bool, children int32) *format.SchemaElement {
		group := &format.SchemaElement{Name: "v", RepetitionType: required, NumChildren: common.ToPtr(children)}
		if annotated {
			group.ConvertedType = common.ToPtr(format.ConvertedType_LIST)
		}
		return group
	}
	type pair struct {
		A int32 `json:"a"`
		B int32 `json:"b"`
	}
	type single struct {
		X int32 `json:"x"`
	}
	type ints struct {
		Element []int32 `json:"element"`
	}

	testCases := map[string]struct {
		schema   []*format.SchemaElement
		input    any
		expected string
	}{
		"rule-1-repeated-leaf": {
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "element", RepetitionType: repeated, Type: int32Type},
			},
			input: struct {
				V struct {
					Element []int32 `json:"element"`
				} `json:"v"`
			}{V: struct {
				Element []int32 `json:"element"`
			}{Element: []int32{1, 2}}},
			expected: `{"v":[1,2]}`,
		},
		"rule-2-multi-field-group": {
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "element", RepetitionType: repeated, NumChildren: common.ToPtr(int32(2))},
				{Name: "a", RepetitionType: required, Type: int32Type},
				{Name: "b", RepetitionType: required, Type: int32Type},
			},
			input: struct {
				V struct {
					Element []pair `json:"element"`
				} `json:"v"`
			}{V: struct {
				Element []pair `json:"element"`
			}{Element: []pair{{A: 1, B: 2}}}},
			expected: `{"v":[{"a":1,"b":2}]}`,
		},
		"rule-3-repeated-only-field": {
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "list", RepetitionType: repeated, NumChildren: common.ToPtr(int32(1))},
				{Name: "element", RepetitionType: repeated, Type: int32Type},
			},
			input: struct {
				V struct {
					List []ints `json:"list"`
				} `json:"v"`
			}{V: struct {
				List []ints `json:"list"`
			}{List: []ints{{Element: []int32{1, 2}}, {Element: []int32{3}}}}},
			expected: `{"v":[{"element":[1,2]},{"element":[3]}]}`,
		},
		"rule-3-empty": {
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "list", RepetitionType: repeated, NumChildren: common.ToPtr(int32(1))},
				{Name: "element", RepetitionType: repeated, Type: int32Type},
			},
			input: struct {
				V struct {
					List []ints `json:"list"`
				} `json:"v"`
			}{V: struct {
				List []ints `json:"list"`
			}{List: []ints{}}},
			expected: `{"v":[]}`,
		},
		"rule-3-null": {
			schema: []*format.SchemaElement{
				{Name: "v", RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL), ConvertedType: common.ToPtr(format.ConvertedType_LIST), NumChildren: common.ToPtr(int32(1))},
				{Name: "list", RepetitionType: repeated, NumChildren: common.ToPtr(int32(1))},
				{Name: "element", RepetitionType: repeated, Type: int32Type},
			},
			input: struct {
				V *struct {
					List []ints `json:"list"`
				} `json:"v"`
			}{},
			expected: `{"v":null}`,
		},
		"rule-4-array-name": {
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "array", RepetitionType: repeated, NumChildren: common.ToPtr(int32(1))},
				{Name: "x", RepetitionType: required, Type: int32Type},
			},
			input: struct {
				V struct {
					Array []single `json:"array"`
				} `json:"v"`
			}{V: struct {
				Array []single `json:"array"`
			}{Array: []single{{X: 7}}}},
			expected: `{"v":[{"x":7}]}`,
		},
		"rule-4-tuple-name": {
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "v_tuple", RepetitionType: repeated, NumChildren: common.ToPtr(int32(1))},
				{Name: "x", RepetitionType: required, Type: int32Type},
			},
			input: struct {
				V struct {
					V_tuple []single `json:"v_tuple"`
				} `json:"v"`
			}{V: struct {
				V_tuple []single `json:"v_tuple"`
			}{V_tuple: []single{{X: 7}}}},
			expected: `{"v":[{"x":7}]}`,
		},
		"three-level-wrapper-keeps-key": {
			// Only a caller-declared struct carries the wrapper; an inferred read yields a slice and renders [1,2].
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "list", RepetitionType: repeated, NumChildren: common.ToPtr(int32(1))},
				{Name: "element", RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL), Type: int32Type},
			},
			input: struct {
				V struct {
					List []struct {
						Element *int32 `json:"element"`
					} `json:"list"`
				} `json:"v"`
			}{V: struct {
				List []struct {
					Element *int32 `json:"element"`
				} `json:"list"`
			}{List: []struct {
				Element *int32 `json:"element"`
			}{{Element: common.ToPtr(int32(1))}, {Element: common.ToPtr(int32(2))}}}},
			expected: `{"v":{"list":[{"element":1},{"element":2}]}}`,
		},
		"non-repeated-child-keeps-key": {
			schema: []*format.SchemaElement{
				listGroup(true, 1),
				{Name: "element", RepetitionType: required, Type: common.ToPtr(format.Type_BYTE_ARRAY)},
			},
			input: struct {
				V struct {
					Element []byte `json:"element"`
				} `json:"v"`
			}{V: struct {
				Element []byte `json:"element"`
			}{Element: []byte("ab")}},
			expected: `{"v":{"element":"YWI="}}`,
		},
		"unannotated-group-keeps-key": {
			schema: []*format.SchemaElement{
				listGroup(false, 1),
				{Name: "element", RepetitionType: repeated, Type: int32Type},
			},
			input: struct {
				V struct {
					Element []int32 `json:"element"`
				} `json:"v"`
			}{V: struct {
				Element []int32 `json:"element"`
			}{Element: []int32{1, 2}}},
			expected: `{"v":{"element":[1,2]}}`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			root := &format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))}
			sh, shErr := schema.NewSchemaHandlerFromSchemaList(append([]*format.SchemaElement{root}, tc.schema...))
			require.NoError(t, shErr)
			result, err := ConvertToJSONFriendly(tc.input, sh)
			require.NoError(t, err)
			raw, err := json.Marshal(result)
			require.NoError(t, err)
			require.JSONEq(t, tc.expected, string(raw))
		})
	}
}

func TestConvertToJSONFriendlyKeyOnlyMap(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=m, repetitiontype=OPTIONAL, convertedtype=MAP","Fields":[
		{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[{"Tag":"name=k, type=BYTE_ARRAY, convertedtype=BSON"}]}]}]}`)
	require.NoError(t, err)
	type entry struct {
		K string `json:"k"`
	}
	doc := string([]byte{5, 0, 0, 0, 0})
	tests := map[string]struct {
		row    any
		want   string
		errMsg string
	}{
		"keys": {row: struct {
			M *struct {
				Entries []entry `json:"entries"`
			} `json:"m"`
		}{M: &struct {
			Entries []entry `json:"entries"`
		}{Entries: []entry{{K: doc}, {K: doc}}}}, want: `{"m":["{}","{}"]}`},
		"pointer_entries": {row: struct {
			M struct {
				Entries []*entry `json:"entries"`
			} `json:"m"`
		}{M: struct {
			Entries []*entry `json:"entries"`
		}{Entries: []*entry{nil, {K: doc}}}}, want: `{"m":[null,"{}"]}`},
		"null": {row: struct {
			M *struct {
				Entries []entry `json:"entries"`
			} `json:"m"`
		}{}, want: `{"m":null}`},
		// A value that does not hold the schema's levels renders as the struct it is.
		"no_entries_field": {row: struct {
			M struct {
				Other []entry `json:"other"`
			} `json:"m"`
		}{}, want: `{"m":{"other":[]}}`},
		"entries_not_slice": {row: struct {
			M struct {
				Entries entry `json:"entries"`
			} `json:"m"`
		}{M: struct {
			Entries entry `json:"entries"`
		}{Entries: entry{K: doc}}}, want: `{"m":{"entries":{"k":"{}"}}}`},
		"entries_not_structs": {row: struct {
			M struct {
				Entries []string `json:"entries"`
			} `json:"m"`
		}{}, want: `{"m":{"entries":[]}}`},
		"no_key_field": {row: struct {
			M struct {
				Entries []struct {
					Other string `json:"other"`
				} `json:"entries"`
			} `json:"m"`
		}{}, want: `{"m":{"entries":[]}}`},
		"bad_key": {row: struct {
			M struct {
				Entries []entry `json:"entries"`
			} `json:"m"`
		}{M: struct {
			Entries []entry `json:"entries"`
		}{Entries: []entry{{K: "not-a-bson-document"}}}}, errMsg: "convert map key 0"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := ConvertToJSONFriendly(tt.row, sh)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
			data, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, tt.want, string(data))
		})
	}

	// Writers must make the key REQUIRED, but a file from one that did not reads a missing key as null.
	optional, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=m, convertedtype=MAP","Fields":[
		{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[{"Tag":"name=k, type=INT32, repetitiontype=OPTIONAL"}]}]}]}`)
	require.NoError(t, err)
	type optionalEntry struct {
		K *int32 `json:"k"`
	}
	got, err := ConvertToJSONFriendly(struct {
		M struct {
			Entries []optionalEntry `json:"entries"`
		} `json:"m"`
	}{M: struct {
		Entries []optionalEntry `json:"entries"`
	}{Entries: []optionalEntry{{}, {K: common.ToPtr(int32(1))}}}}, optional)
	require.NoError(t, err)
	data, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, `{"m":[null,1]}`, string(data))

	// A nil handler describes no MAP or column metadata, so structs render their exported fields as-is.
	got, err = ConvertToJSONFriendly(struct{}{}, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]any{}, got)

	got, err = ConvertToJSONFriendly(struct {
		Name string `json:"name"`
		Nums []int32
	}{Name: "alice", Nums: []int32{1, 2}}, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"name": "alice", "Nums": []any{int32(1), int32(2)}}, got)

	// A key without names is a handler mutated out of step, which no lookup can trust.
	stale, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=m, convertedtype=MAP","Fields":[
		{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[{"Tag":"name=k, type=INT32"}]}]}]}`)
	require.NoError(t, err)
	staleRow := struct {
		M struct {
			Entries []entry `json:"entries"`
		} `json:"m"`
	}{}
	stale.Infos[3] = nil
	_, err = ConvertToJSONFriendly(staleRow, stale)
	require.ErrorContains(t, err, `schema handler is inconsistent: the key of MAP m, element 3, has no path`)
	stale.Infos = stale.Infos[:3]
	_, err = ConvertToJSONFriendly(staleRow, stale)
	require.ErrorContains(t, err, `schema handler is inconsistent: 4 elements and 3 tags, indexed for 4`)

	// A DATE past the end of the elements would otherwise print as its raw day count.
	cut, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT32"},{"Tag":"name=d, type=INT32, convertedtype=DATE"}]}`)
	require.NoError(t, err)
	cut.SchemaElements = cut.SchemaElements[:2]
	_, err = ConvertToJSONFriendly(struct {
		A int32 `json:"a"`
		D int32 `json:"d"`
	}{1, 2}, cut)
	require.ErrorContains(t, err, `schema handler is inconsistent: 2 elements and 3 tags, indexed for 3`)

	// Cutting below a group leaves its cached children pointing past the end.
	for _, tc := range []struct {
		name, schema string
		row          any
	}{
		{"key-only MAP", `{"Tag":"name=m, convertedtype=MAP","Fields":[{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[{"Tag":"name=k, type=INT32"}]}]}`, staleRow},
		{"LIST", `{"Tag":"name=l, type=LIST","Fields":[{"Tag":"name=element, type=INT32"}]}`, struct {
			L []int32 `json:"l"`
		}{[]int32{1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[` + tc.schema + `]}`)
			require.NoError(t, err)
			sh.SchemaElements = sh.SchemaElements[:2]
			_, err = ConvertToJSONFriendly(tc.row, sh)
			require.ErrorContains(t, err, "schema handler is inconsistent: 2 elements")
		})
	}
}

func TestConvertToJSONFriendly_UnexportedFields(t *testing.T) {
	type MixedStruct struct {
		Public  string `json:"public"`
		private string //nolint:unused // intentionally unexported for test
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}))
	require.NoError(t, err)

	input := MixedStruct{Public: "visible"}
	result, err := ConvertToJSONFriendly(input, sh)
	require.NoError(t, err)

	m, ok := result.(map[string]any)
	require.True(t, ok)
	require.Contains(t, m, "public")
	require.Equal(t, "visible", m["public"])
	// Unexported field should not be in the result
	require.NotContains(t, m, "private")
}

func TestConvertToJSONFriendly_Combined(t *testing.T) {
	type DecimalStruct struct {
		Decimal1 int32  `parquet:"name=decimal1, type=INT32, convertedtype=DECIMAL, scale=2, precision=9"`
		Decimal2 int64  `parquet:"name=decimal2, type=INT64, convertedtype=DECIMAL, scale=3, precision=18"`
		Decimal3 []byte `parquet:"name=decimal3, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=4, precision=20"`
		Decimal4 []byte `parquet:"name=decimal4, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12"`
		Decimal5 int32  `parquet:"name=decimal5, type=INT32, logicaltype=DECIMAL, logicaltype.precision=9, logicaltype.scale=2"`
		Name     string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Age      int32  `parquet:"name=age, type=INT32"`
	}
	decimalSchemaHandler, err := schema.NewSchemaHandlerFromStruct(new(DecimalStruct))
	require.NoError(t, err)

	type NestedStruct struct {
		Value int32 `parquet:"name=value, type=INT32, convertedtype=DECIMAL, scale=2, precision=5"`
	}
	type ContainerStruct struct {
		Nested   NestedStruct     `parquet:"name=nested"`
		SliceVal []int32          `parquet:"name=slice_val, type=LIST, valuetype=INT32"`
		MapVal   map[string]int32 `parquet:"name=map_val, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		PtrVal   *int32           `parquet:"name=ptr_val, type=INT32, convertedtype=DECIMAL, scale=1, precision=4"`
	}
	containerSchemaHandler, err := schema.NewSchemaHandlerFromStruct(new(ContainerStruct))
	require.NoError(t, err)

	type SimpleStruct struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	simpleSchemaHandler, err := schema.NewSchemaHandlerFromStruct(new(SimpleStruct))
	require.NoError(t, err)

	type NestedDecimalStruct struct {
		MapWithDecimals  map[string]int32 `parquet:"name=map_with_decimals, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, valueconvertedtype=DECIMAL, valuescale=2, valueprecision=5"`
		ListWithDecimals []int32          `parquet:"name=list_with_decimals, type=LIST, valuetype=INT32, valueconvertedtype=DECIMAL, valuescale=2, valueprecision=5"`
	}
	nestedDecimalSchemaHandler, err := schema.NewSchemaHandlerFromStruct(new(NestedDecimalStruct))
	require.NoError(t, err)

	ptrValue := int32(1234)

	tests := []struct {
		name          string
		input         any
		schemaHandler *schema.SchemaHandler
		expected      any
	}{
		{
			name: "decimal_struct_with_various_types",
			input: DecimalStruct{
				Decimal1: 12345,
				Decimal2: 98765432,
				Decimal3: types.StrIntToBinary("1000000000000000", "BigEndian", 0, true),
				Decimal4: types.StrIntToBinary("9876543210", "BigEndian", 12, true),
				Decimal5: -4444,
				Name:     "TestUser",
				Age:      25,
			},
			schemaHandler: decimalSchemaHandler,
			expected: map[string]any{
				"Decimal1": json.Number("123.45"),
				"Decimal2": json.Number("98765.432"),
				"Decimal3": json.Number("100000000000.0000"),
				"Decimal4": json.Number("98765432.10"),
				"Decimal5": json.Number("-44.44"),
				"Name":     "TestUser",
				"Age":      int32(25),
			},
		},
		{
			name: "nested_structures",
			input: ContainerStruct{
				Nested: NestedStruct{
					Value: 9876,
				},
				SliceVal: []int32{100, 200, 300},
				MapVal: map[string]int32{
					"key1": 111,
					"key2": 222,
				},
				PtrVal: &ptrValue,
			},
			schemaHandler: containerSchemaHandler,
			expected: map[string]any{
				"Nested":   map[string]any{"Value": json.Number("98.76")},
				"SliceVal": []any{int32(100), int32(200), int32(300)},
				"MapVal":   map[string]any{"key1": int32(111), "key2": int32(222)},
				"PtrVal":   json.Number("123.4"),
			},
		},
		{
			name:          "nil_value",
			input:         nil,
			schemaHandler: simpleSchemaHandler,
			expected:      nil,
		},
		{
			name: "slice_of_structs",
			input: []SimpleStruct{
				{Name: "test1"},
				{Name: "test2"},
			},
			schemaHandler: simpleSchemaHandler,
			expected: []any{
				map[string]any{"Name": "test1"},
				map[string]any{"Name": "test2"},
			},
		},
		{
			name: "map_with_string_keys",
			input: map[string]SimpleStruct{
				"key1": {Name: "value1"},
				"key2": {Name: "value2"},
			},
			schemaHandler: simpleSchemaHandler,
			expected: map[string]any{
				"key1": map[string]any{"Name": "value1"},
				"key2": map[string]any{"Name": "value2"},
			},
		},
		{
			name: "map_with_int_keys",
			input: map[int]SimpleStruct{
				5: {Name: "value5"},
				7: {Name: "value7"},
			},
			schemaHandler: simpleSchemaHandler,
			expected: map[string]any{
				"5": map[string]any{"Name": "value5"},
				"7": map[string]any{"Name": "value7"},
			},
		},
		{
			name:          "primitive_int",
			input:         int32(42),
			schemaHandler: simpleSchemaHandler,
			expected:      int32(42),
		},
		{
			name:          "primitive_string",
			input:         "hello",
			schemaHandler: simpleSchemaHandler,
			expected:      "hello",
		},
		{
			name:          "interface_types",
			input:         any(SimpleStruct{Name: "interface_test"}),
			schemaHandler: simpleSchemaHandler,
			expected:      map[string]any{"Name": "interface_test"},
		},
		{
			name:          "nil_interface",
			input:         any(nil),
			schemaHandler: simpleSchemaHandler,
			expected:      nil,
		},
		{
			name:          "pointer_to_struct_through_interface",
			input:         any(&SimpleStruct{Name: "ptr_interface_test"}),
			schemaHandler: simpleSchemaHandler,
			expected:      map[string]any{"Name": "ptr_interface_test"},
		},
		{
			name: "nested_decimals",
			input: NestedDecimalStruct{
				MapWithDecimals: map[string]int32{
					"price1": 12345,
					"price2": -6789,
				},
				ListWithDecimals: []int32{1111, 2222, -3333},
			},
			schemaHandler: nestedDecimalSchemaHandler,
			expected: map[string]any{
				"MapWithDecimals": map[string]any{
					"price1": json.Number("123.45"),
					"price2": json.Number("-67.89"),
				},
				"ListWithDecimals": []any{json.Number("11.11"), json.Number("22.22"), json.Number("-33.33")},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := ConvertToJSONFriendly(tt.input, tt.schemaHandler)
			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestConvertToJSONFriendly_NonFiniteFloat(t *testing.T) {
	type NestedFloat struct {
		Value float64 `parquet:"name=value, type=DOUBLE"`
	}
	type NonFiniteStruct struct {
		FloatVal   float32            `parquet:"name=float_val, type=FLOAT"`
		DoubleVal  float64            `parquet:"name=double_val, type=DOUBLE"`
		Float16Val []byte             `parquet:"name=float16_val, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16"`
		Nested     NestedFloat        `parquet:"name=nested"`
		ListVal    []float64          `parquet:"name=list_val, type=LIST, valuetype=DOUBLE"`
		MapVal     map[string]float64 `parquet:"name=map_val, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=DOUBLE"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(NonFiniteStruct))
	require.NoError(t, err)

	// FLOAT16 NaN, little-endian bit pattern 0x7e00
	float16NaN := string([]byte{0x00, 0x7e})

	input := NonFiniteStruct{
		FloatVal:   float32(math.NaN()),
		DoubleVal:  math.Inf(1),
		Float16Val: []byte(float16NaN),
		Nested:     NestedFloat{Value: math.Inf(-1)},
		ListVal:    []float64{1.5, math.NaN(), math.Inf(1)},
		MapVal:     map[string]float64{"a": math.Inf(-1), "b": 2.5},
	}

	result, err := ConvertToJSONFriendly(input, sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"FloatVal":   "NaN",
		"DoubleVal":  "Infinity",
		"Float16Val": "NaN",
		"Nested":     map[string]any{"Value": "-Infinity"},
		"ListVal":    []any{1.5, "NaN", "Infinity"},
		"MapVal":     map[string]any{"a": "-Infinity", "b": 2.5},
	}, result)

	marshaled, err := json.Marshal(result)
	require.NoError(t, err)
	require.Contains(t, string(marshaled), `"FloatVal":"NaN"`)
}

func TestConvertValueToJSONFriendlyWithContext(t *testing.T) {
	type TestStruct struct {
		Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Value int32  `parquet:"name=value, type=INT32, convertedtype=DECIMAL, scale=2, precision=9"`
	}

	schemaHandler, err := schema.NewSchemaHandlerFromStruct(new(TestStruct))
	require.NoError(t, err)

	ctx := &jsonConverter{}

	tests := []struct {
		name          string
		input         any
		node          int32
		expected      any
		expectError   bool
		useInvalidVal bool
	}{
		{
			name:          "invalid_reflect_value",
			input:         nil, // Will be ignored due to useInvalidVal
			node:          -1,
			expected:      nil,
			expectError:   false,
			useInvalidVal: true,
		},
		{
			name:        "nil_interface",
			input:       (interface{})(nil),
			node:        -1,
			expected:    nil,
			expectError: false,
		},
		{
			name:        "non_nil_interface",
			input:       interface{}("test_string"),
			node:        -1,
			expected:    "test_string",
			expectError: false,
		},
		{
			name:        "nil_pointer",
			input:       (*string)(nil),
			node:        -1,
			expected:    nil,
			expectError: false,
		},
		{
			name: "non_nil_pointer",
			input: func() *string {
				s := "test_string"
				return &s
			}(),
			node:        -1,
			expected:    "test_string",
			expectError: false,
		},
		{
			name:        "slice_conversion",
			input:       []string{"a", "b", "c"},
			node:        -1,
			expected:    []any{"a", "b", "c"},
			expectError: false,
		},
		{
			name: "map_conversion",
			input: map[string]int{
				"key1": 1,
				"key2": 2,
			},
			node: -1,
			expected: map[string]any{
				"key1": 1,
				"key2": 2,
			},
			expectError: false,
		},
		{
			name: "struct_conversion",
			input: TestStruct{
				Name:  "test",
				Value: 1234,
			},
			node: 0,
			expected: map[string]any{
				"Name":  "test",
				"Value": json.Number("12.34"), // Converted due to decimal type
			},
			expectError: false,
		},
		{
			name:        "primitive_conversion",
			input:       int32(42),
			node:        -1,
			expected:    int32(42),
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var val reflect.Value
			if tt.useInvalidVal {
				// Use invalid reflect value directly
				val = reflect.Value{}
			} else {
				val = reflect.ValueOf(tt.input)
			}

			result, err := convertValueToJSONFriendlyWithContext(val, schemaHandler, tt.node, ctx)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, result)
			}
		})
	}
}

func TestConvertToJSONFriendly_NonDefaultRootName(t *testing.T) {
	// Test the fix for hardcoded "Parquet_go_root" assumption
	// Create a schema with a custom root name to verify the fix works

	type TestStruct struct {
		Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Value int32  `parquet:"name=value, type=INT32, convertedtype=DECIMAL, scale=2, precision=9"`
	}

	// Create schema with custom root name
	customRootSchema, err := schema.NewSchemaHandlerFromStruct(new(TestStruct))
	require.NoError(t, err)

	// Change the root name to test non-default scenario
	customRootSchema.Infos[0].InName = "Custom_Root"
	customRootSchema.Infos[0].ExName = "custom_root"

	require.Equal(t, "Custom_Root", customRootSchema.GetRootInName())

	// Test ConvertToJSONFriendly with custom root name
	testData := TestStruct{
		Name:  "TestUser",
		Value: 12345,
	}

	result, err := ConvertToJSONFriendly(testData, customRootSchema)
	require.NoError(t, err)

	expected := map[string]any{
		"Name":  "TestUser",
		"Value": json.Number("123.45"), // Converted due to decimal type
	}
	require.Equal(t, expected, result)
}

func TestConvertValueToJSONFriendlyWithContext_NilCases(t *testing.T) {
	schemaHandler, err := schema.NewSchemaHandlerFromStruct(new(struct{}))
	require.NoError(t, err)

	ctx := &jsonConverter{}

	tests := []struct {
		name        string
		setupValue  func() reflect.Value
		expected    any
		expectError bool
	}{
		{
			name: "nil_interface_value",
			setupValue: func() reflect.Value {
				var nilInterface interface{} = nil
				return reflect.ValueOf(&nilInterface).Elem()
			},
			expected:    nil,
			expectError: false,
		},
		{
			name: "nil_pointer_value",
			setupValue: func() reflect.Value {
				var nilPtr *string = nil
				return reflect.ValueOf(nilPtr)
			},
			expected:    nil,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			val := tt.setupValue()
			result, err := convertValueToJSONFriendlyWithContext(val, schemaHandler, -1, ctx)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, result)
			}
		})
	}
}

func TestConvertToJSONFriendly_WithGeospatialConfig(t *testing.T) {
	type GeoRow struct {
		Geom []byte `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(GeoRow))
	require.NoError(t, err)

	// WKB Point(100, 50) little-endian
	wkbPoint := string([]byte{0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x49, 0x40})

	tests := []struct {
		name     string
		opts     []JSONConvertOption
		expected map[string]any
	}{
		{
			name: "default_uses_hex_mode",
			opts: nil,
			expected: map[string]any{
				"wkb_hex": "010100000000000000000059400000000000004940",
				"crs":     "OGC:CRS84",
			},
		},
		{
			name: "custom_geojson_mode",
			opts: []JSONConvertOption{WithGeospatialConfig(types.NewGeospatialConfig(
				types.WithGeometryJSONMode(types.GeospatialModeGeoJSON),
			))},
			expected: map[string]any{
				"type":       "Feature",
				"geometry":   map[string]any{"type": "Point", "coordinates": []float64{100, 50}},
				"properties": map[string]any{"crs": "OGC:CRS84"},
			},
		},
		{
			name: "custom_base64_mode",
			opts: []JSONConvertOption{WithGeospatialConfig(types.NewGeospatialConfig(
				types.WithGeometryJSONMode(types.GeospatialModeBase64),
			))},
			expected: map[string]any{
				"wkb_b64": "AQEAAAAAAAAAAABZQAAAAAAAAElA",
				"crs":     "OGC:CRS84",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := GeoRow{Geom: []byte(wkbPoint)}
			result, err := ConvertToJSONFriendly(input, sh, tt.opts...)
			require.NoError(t, err)
			resultMap, ok := result.(map[string]any)
			require.True(t, ok)
			require.Equal(t, tt.expected, resultMap["Geom"])
		})
	}
}

func TestConvertToJSONFriendly_LegacyRepeated(t *testing.T) {
	type RepeatedGroup struct {
		Value float64 `parquet:"name=value, type=DOUBLE"`
	}
	type LegacyRepeated struct {
		Scores  []float64       `parquet:"name=scores, type=DOUBLE, repetitiontype=REPEATED"`
		Days    []int32         `parquet:"name=days, type=INT32, convertedtype=DATE, repetitiontype=REPEATED"`
		Amounts []int32         `parquet:"name=amounts, type=INT32, convertedtype=DECIMAL, scale=2, precision=9, repetitiontype=REPEATED"`
		Groups  []RepeatedGroup `parquet:"name=groups, repetitiontype=REPEATED"`
		// A three-level LIST in the same schema must keep using the List/Element path
		Ratios []float64 `parquet:"name=ratios, type=LIST, valuetype=DOUBLE"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(LegacyRepeated))
	require.NoError(t, err)

	input := LegacyRepeated{
		Scores:  []float64{math.NaN(), math.Inf(1), 1.5},
		Days:    []int32{19000},
		Amounts: []int32{12345},
		Groups:  []RepeatedGroup{{Value: math.Inf(-1)}, {Value: 2.5}},
		Ratios:  []float64{math.NaN(), 0.5},
	}

	result, err := ConvertToJSONFriendly(input, sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"Scores":  []any{"NaN", "Infinity", 1.5},
		"Days":    []any{"2022-01-08"},
		"Amounts": []any{json.Number("123.45")},
		"Groups":  []any{map[string]any{"Value": "-Infinity"}, map[string]any{"Value": 2.5}},
		"Ratios":  []any{"NaN", 0.5},
	}, result)

	// The whole point of the conversion: the result must be marshalable
	_, err = json.Marshal(result)
	require.NoError(t, err)
}

// renameSchemaRoot rewrites a schema handler's root name in place, as reading a file whose root
// carries a non-default name would.
func renameSchemaRoot(t *testing.T, sh *schema.SchemaHandler, inName, exName string) {
	t.Helper()

	sh.Infos[0].InName, sh.Infos[0].ExName = inName, exName
	require.Equal(t, inName, sh.GetRootInName())
}

// A root name that is a lexical prefix of a field name must not be mistaken for a rooted path.
func TestConvertToJSONFriendly_RootNamePrefixOfField(t *testing.T) {
	type Amounted struct {
		Amounts []int32   `parquet:"name=amounts, type=INT32, convertedtype=DECIMAL, scale=2, precision=9, repetitiontype=REPEATED"`
		Ascores []float64 `parquet:"name=ascores, type=DOUBLE, repetitiontype=REPEATED"`
		Age     int32     `parquet:"name=age, type=INT32, convertedtype=DATE"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Amounted))
	require.NoError(t, err)

	// "A" is a prefix of every field name above
	renameSchemaRoot(t, sh, "A", "a")

	input := Amounted{
		Amounts: []int32{12345},
		Ascores: []float64{math.NaN(), 1.5},
		Age:     19000,
	}

	result, err := ConvertToJSONFriendly(input, sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"Amounts": []any{json.Number("123.45")},
		"Ascores": []any{"NaN", 1.5},
		"Age":     "2022-01-08",
	}, result)

	_, err = json.Marshal(result)
	require.NoError(t, err)
}

// A repeated group whose own fields are named List and Element must not look like a three-level LIST.
func TestConvertToJSONFriendly_RepeatedGroupNamedLikeList(t *testing.T) {
	type ListGroup struct {
		Element float64 `parquet:"name=element, type=DOUBLE"`
	}
	type Group struct {
		List ListGroup `parquet:"name=list"`
	}
	type Decoy struct {
		Groups []Group `parquet:"name=groups, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Decoy))
	require.NoError(t, err)

	input := Decoy{Groups: []Group{{List: ListGroup{Element: math.NaN()}}}}

	result, err := ConvertToJSONFriendly(input, sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"Groups": []any{map[string]any{"List": map[string]any{"Element": "NaN"}}},
	}, result)

	_, err = json.Marshal(result)
	require.NoError(t, err)
}

// A top-level field with the same name as the root must not be mistaken for the root itself.
func TestConvertToJSONFriendly_RootNameEqualsFieldName(t *testing.T) {
	type Inner struct {
		Value  int32     `parquet:"name=value, type=INT32, convertedtype=DATE"`
		Scores []float64 `parquet:"name=scores, type=DOUBLE, repetitiontype=REPEATED"`
	}
	type Outer struct {
		A Inner `parquet:"name=a"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Outer))
	require.NoError(t, err)
	renameSchemaRoot(t, sh, "A", "a")

	input := Outer{A: Inner{Value: 19000, Scores: []float64{math.NaN()}}}

	result, err := ConvertToJSONFriendly(input, sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"A": map[string]any{
			"Value":  "2022-01-08",
			"Scores": []any{"NaN"},
		},
	}, result)

	_, err = json.Marshal(result)
	require.NoError(t, err)
}

// TestConvertToJSONFriendly_ReportsUnrenderable covers the read path's half of ConvertValue:
// a value the column cannot render is reported rather than handed back as a substitute.
func TestConvertToJSONFriendly_ReportsUnrenderable(t *testing.T) {
	type GeomRow struct {
		Geom []byte `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"`
	}
	type BSONRow struct {
		Doc []byte `parquet:"name=doc, type=BYTE_ARRAY, convertedtype=BSON"`
	}
	type UUIDRow struct {
		ID []byte `parquet:"name=id, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"`
	}
	handler := func(obj any) *schema.SchemaHandler {
		sh, err := schema.NewSchemaHandlerFromStruct(obj)
		require.NoError(t, err)
		return sh
	}
	geoJSON := WithGeospatialConfig(types.NewGeospatialConfig(
		types.WithGeometryJSONMode(types.GeospatialModeGeoJSON),
	))

	tests := []struct {
		name   string
		row    any
		sh     *schema.SchemaHandler
		column string
	}{
		{
			name: "bytes that are not WKB",
			row: struct {
				Geom string `json:"geom"`
			}{Geom: "not-wkb-at-all"},
			sh:     handler(new(GeomRow)),
			column: "Geom",
		},
		{
			name: "a BSON document that does not parse",
			row: struct {
				Doc string `json:"doc"`
			}{Doc: "not-a-bson-document"},
			sh:     handler(new(BSONRow)),
			column: "Doc",
		},
		{
			name: "a UUID of the wrong width",
			row: struct {
				ID string `json:"id"`
			}{ID: "short"},
			sh:     handler(new(UUIDRow)),
			column: "ID",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := ConvertToJSONFriendly(tt.row, tt.sh, geoJSON)

			require.ErrorIs(t, err, types.ErrUnrenderable)
			require.Nil(t, out, "the conversion abandons its output")
			// The wrapper is what makes a report usable against a file, so pin it whole:
			// the bare name passes on "UUID" for a field called ID.
			require.ErrorContains(t, err, "convert field "+tt.column)
		})
	}

	t.Run("a value the column can render", func(t *testing.T) {
		row := struct {
			Geom string `json:"geom"`
		}{Geom: wkbPoint(10.5, 20.3)}
		out, err := ConvertToJSONFriendly(row, handler(new(GeomRow)), geoJSON)

		require.NoError(t, err)
		require.Equal(t, map[string]any{
			"geom": map[string]any{
				"type":       "Feature",
				"geometry":   map[string]any{"type": "Point", "coordinates": []float64{10.5, 20.3}},
				"properties": map[string]any{"crs": "OGC:CRS84"},
			},
		}, out)
	})

	t.Run("one bad value costs the batch", func(t *testing.T) {
		type row struct {
			Geom string `json:"geom"`
		}
		rows := []row{{Geom: wkbPoint(1, 2)}, {Geom: "not-wkb-at-all"}, {Geom: wkbPoint(3, 4)}}
		out, err := ConvertToJSONFriendly(rows, handler(new(GeomRow)), geoJSON)

		require.ErrorIs(t, err, types.ErrUnrenderable)
		require.Nil(t, out, "the readable rows go with it")
		// And says which row, which is what makes a batch failure actionable.
		require.ErrorContains(t, err, "convert row 1")
	})
}

func TestConvertToJSONFriendly_ReportsVariantErrors(t *testing.T) {
	type row struct {
		Value types.Variant `parquet:"name=value, type=VARIANT"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)

	tests := []struct {
		name    string
		variant types.Variant
		errMsg  string
	}{
		{
			name:    "invalid metadata",
			variant: types.Variant{Metadata: []byte{0xff, 0xff}, Value: []byte{0x04}},
			errMsg:  "decode metadata",
		},
		{
			name: "invalid value",
			variant: types.Variant{
				Metadata: types.EncodeVariantMetadata([]string{}),
				Value:    []byte{0x05},
			},
			errMsg: "decode value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := ConvertToJSONFriendly(row{Value: tt.variant}, sh)
			require.ErrorIs(t, err, types.ErrUnrenderable)
			require.ErrorContains(t, err, tt.errMsg)
			require.ErrorContains(t, err, "convert field Value")
			require.Nil(t, out)
		})
	}
}

// wkbPoint spells a little-endian WKB point.
func wkbPoint(x, y float64) string {
	b := binary.LittleEndian.AppendUint32([]byte{1}, 1)
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
	return string(binary.LittleEndian.AppendUint64(b, math.Float64bits(y)))
}

func TestConvertToJSONFriendlyEnforceUTF8(t *testing.T) {
	type MyString string
	type Row struct {
		Text MyString `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)
	for _, text := range []string{"你好", "", "A\xffB"} {
		for _, enabled := range []bool{false, true} {
			got, err := ConvertToJSONFriendly([]Row{{Text: MyString(text)}}, sh, WithEnforceUTF8(enabled))
			if enabled && text == "A\xffB" {
				require.ErrorIs(t, err, types.ErrUnrenderable)
				require.Nil(t, got)
			} else {
				require.NoError(t, err)
				before, err := ConvertToJSONFriendly([]Row{{Text: MyString(text)}}, sh)
				require.NoError(t, err)
				require.Equal(t, before, got)
			}
		}
	}
	got, err := ConvertToJSONFriendly(Row{Text: MyString("\xff")}, sh, WithEnforceUTF8(true), WithEnforceUTF8(false))
	require.NoError(t, err)
	require.NotNil(t, got)
}

func TestConvertToJSONFriendlyEnforceUTF8ByteSlices(t *testing.T) {
	type MyBytes []byte
	type bytesRow struct {
		Text []byte `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	type namedBytesRow struct {
		Text MyBytes `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	tests := []struct {
		name   string
		schema any
		row    func([]byte) any
	}{
		{
			name:   "byte array bytes",
			schema: new(bytesRow),
			row:    func(text []byte) any { return bytesRow{Text: text} },
		},
		{
			name:   "byte array named bytes",
			schema: new(namedBytesRow),
			row:    func(text []byte) any { return namedBytesRow{Text: MyBytes(text)} },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(tt.schema)
			require.NoError(t, err)

			for _, tc := range []struct {
				name    string
				text    []byte
				invalid bool
			}{
				{name: "valid", text: []byte("你好")},
				{name: "nil", text: nil},
				{name: "empty", text: []byte{}},
				{name: "invalid", text: []byte{0xff}, invalid: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got, err := ConvertToJSONFriendly(tt.row(tc.text), sh, WithEnforceUTF8(true))
					if tc.invalid {
						require.ErrorIs(t, err, types.ErrUnrenderable)
						require.Nil(t, got)
					} else {
						// A text column's bytes are its text, whether the field is
						// []byte or a type defined from it, so both render as a string.
						require.NoError(t, err)
						require.Equal(t, string(tc.text), got.(map[string]any)["Text"])
					}

					// The rendering is the column's, so enforcement only decides whether
					// invalid UTF-8 is reported, not what a valid value comes back as.
					got, err = ConvertToJSONFriendly(tt.row(tc.text), sh, WithEnforceUTF8(false))
					require.NoError(t, err)
					require.Equal(t, string(tc.text), got.(map[string]any)["Text"])
				})
			}
		})
	}
}

func TestConvertToJSONFriendlyByteSliceList(t *testing.T) {
	type Row struct {
		Values []byte `parquet:"name=values, type=LIST, valuetype=INT32"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)

	got, err := ConvertToJSONFriendly(Row{Values: []byte{1, 2}}, sh, WithEnforceUTF8(true))
	require.NoError(t, err)
	require.Equal(t, map[string]any{"Values": []any{uint8(1), uint8(2)}}, got)
}

// TestConvertToJSONFriendlyBinaryByteSlices pins base64 for an unannotated byte-backed column.
func TestConvertToJSONFriendlyBinaryByteSlices(t *testing.T) {
	type bytesRow struct {
		Value []byte `parquet:"name=value, type=BYTE_ARRAY"`
	}
	type fixedRow struct {
		Value []byte `parquet:"name=value, type=FIXED_LEN_BYTE_ARRAY, length=2"`
	}

	for _, tt := range []struct {
		name   string
		schema any
		row    any
	}{
		{name: "byte array", schema: new(bytesRow), row: bytesRow{Value: []byte{1, 2}}},
		{name: "fixed", schema: new(fixedRow), row: fixedRow{Value: []byte{1, 2}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(tt.schema)
			require.NoError(t, err)
			for _, tc := range []struct {
				name string
				opts []JSONConvertOption
			}{
				{name: "default"},
				{name: "UTF-8 enforced", opts: []JSONConvertOption{WithEnforceUTF8(true)}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got, err := ConvertToJSONFriendly(tt.row, sh, tc.opts...)
					require.NoError(t, err)
					require.Equal(t, map[string]any{"Value": base64.StdEncoding.EncodeToString([]byte{1, 2})}, got)
				})
			}
		})
	}
}

func TestConvertToJSONFriendlySchemaRoot(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=nested", "Fields": [
				{"Tag": "name=day, type=INT32, convertedtype=DATE"},
				{"Tag": "name=score, type=DOUBLE"}
			]}
		]
	}`
	sh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	require.NoError(t, err)

	type nested struct {
		Day   int32
		Score float64
	}
	rows := []any{nested{Day: 19000, Score: math.NaN()}}

	t.Run("without a matching root nothing resolves", func(t *testing.T) {
		// The contract other callers rely on: an unknown path passes the value through.
		got, err := ConvertToJSONFriendly(rows, sh)
		require.NoError(t, err)
		row := got.([]any)[0].(map[string]any)
		require.Equal(t, int32(19000), row["Day"])
		require.True(t, math.IsNaN(row["Score"].(float64)), "the raw NaN json.Marshal refuses")
	})

	t.Run("a value with no schema to consult is passed through", func(t *testing.T) {
		// A nil handler describes nothing, so there is no root to name paths from.
		got, err := ConvertToJSONFriendly([]any{int32(19000)}, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int32(19000)}, got)
	})

	t.Run("a matching root resolves logical types", func(t *testing.T) {
		type root struct {
			Nested nested
		}
		got, err := ConvertToJSONFriendly([]any{root{Nested: nested{Day: 19000, Score: math.NaN()}}}, sh)
		require.NoError(t, err)
		require.Equal(t, []any{map[string]any{"Nested": map[string]any{"Day": "2022-01-08", "Score": "NaN"}}}, got)
	})
}

// TestConvertToJSONFriendlyPrimitiveByteSlice pins a []byte at a primitive column as one value.
func TestConvertToJSONFriendlyPrimitiveByteSlice(t *testing.T) {
	type row struct {
		Text   []byte `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
		Binary []byte `parquet:"name=binary, type=BYTE_ARRAY"`
		List   []byte `parquet:"name=list, type=LIST, valuetype=INT32"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)

	for _, enforceUTF8 := range []bool{false, true} {
		t.Run(fmt.Sprintf("enforceUTF8=%v", enforceUTF8), func(t *testing.T) {
			got, err := ConvertToJSONFriendly(
				[]any{row{Text: []byte("hi"), Binary: []byte{1, 2}, List: []byte{1, 2}}},
				sh, WithEnforceUTF8(enforceUTF8),
			)
			require.NoError(t, err)
			require.Equal(t, []any{map[string]any{
				"Text":   "hi",
				"Binary": base64.StdEncoding.EncodeToString([]byte{1, 2}),
				// A LIST column keeps its elements, whatever Go type carries them.
				"List": []any{uint8(1), uint8(2)},
			}}, got)
		})
	}
}

func TestConvertToJSONFriendlyInt96ByteSlice(t *testing.T) {
	type bytesRow struct {
		Req  []byte            `parquet:"name=req, type=INT96"`
		Opt  *[]byte           `parquet:"name=opt, type=INT96, repetitiontype=OPTIONAL"`
		Rep  [][]byte          `parquet:"name=rep, type=INT96, repetitiontype=REPEATED"`
		List [][]byte          `parquet:"name=list, type=LIST, valuetype=INT96"`
		Map  map[string][]byte `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT96"`
	}
	type stringRow struct {
		Req  string            `parquet:"name=req, type=INT96"`
		Opt  *string           `parquet:"name=opt, type=INT96, repetitiontype=OPTIONAL"`
		Rep  []string          `parquet:"name=rep, type=INT96, repetitiontype=REPEATED"`
		List []string          `parquet:"name=list, type=LIST, valuetype=INT96"`
		Map  map[string]string `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT96"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(bytesRow))
	require.NoError(t, err)

	ts := int96Timestamp()
	s := string(ts)
	const rendered = "2024-01-02T03:04:05.000000000Z"
	want := map[string]any{
		"Req": rendered, "Opt": rendered, "Rep": []any{rendered}, "List": []any{rendered},
		"Map": map[string]any{"k": rendered},
	}

	for name, row := range map[string]any{
		"bytes":   bytesRow{Req: ts, Opt: &ts, Rep: [][]byte{ts}, List: [][]byte{ts}, Map: map[string][]byte{"k": ts}},
		"strings": stringRow{Req: s, Opt: &s, Rep: []string{s}, List: []string{s}, Map: map[string]string{"k": s}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := ConvertToJSONFriendly(row, sh)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

// TestConvertToJSONFriendlyFixedWidthMismatch reports a value no column of that width can
// hold, which the interpreted rendering of a plain or DECIMAL FIXED_LEN_BYTE_ARRAY used to pass.
func TestConvertToJSONFriendlyFixedWidthMismatch(t *testing.T) {
	type row struct {
		Fixed []byte `parquet:"name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=4"`
		Dec   []byte `parquet:"name=dec, type=FIXED_LEN_BYTE_ARRAY, length=4, convertedtype=DECIMAL, precision=9, scale=2"`
		Ts    []byte `parquet:"name=ts, type=INT96"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)

	_, err = ConvertToJSONFriendly(row{Fixed: []byte("abcd"), Dec: []byte{0, 0, 1, 0}, Ts: int96Timestamp()}, sh)
	require.NoError(t, err)

	for _, tc := range []struct {
		column string
		row    row
		errMsg string
	}{
		{"Fixed", row{Fixed: []byte("abc"), Dec: []byte{0, 0, 1, 0}, Ts: int96Timestamp()}, "is 3 bytes, must be 4"},
		{"Dec", row{Fixed: []byte("abcd"), Dec: []byte{1, 0}, Ts: int96Timestamp()}, "is 2 bytes, must be 4"},
		{"Ts", row{Fixed: []byte("abcd"), Dec: []byte{0, 0, 1, 0}, Ts: int96Timestamp()[:11]}, "is 11 bytes, must be 12"},
	} {
		t.Run(tc.column, func(t *testing.T) {
			_, err := ConvertToJSONFriendly(tc.row, sh)
			require.ErrorIs(t, err, types.ErrUnrenderable)
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

// int96Timestamp returns 2024-01-02 03:04:05 UTC: nanoseconds of the day, then the Julian day.
func int96Timestamp() []byte {
	ts := binary.LittleEndian.AppendUint64(nil, uint64((3*3600+4*60+5)*time.Second))
	return binary.LittleEndian.AppendUint32(ts, 2460312)
}

// TestConvertToJSONFriendlyRepeatedByteArray covers the legacy repeated primitive, whose
// column and values share one schema path.
func TestConvertToJSONFriendlyRepeatedByteArray(t *testing.T) {
	type row struct {
		Bin  [][]byte `parquet:"name=bin, type=BYTE_ARRAY, repetitiontype=REPEATED"`
		Text [][]byte `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)

	got, err := ConvertToJSONFriendly(row{
		Bin:  [][]byte{{1, 2}, {3, 4}},
		Text: [][]byte{[]byte("hi"), []byte("yo")},
	}, sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"Bin": []any{
			base64.StdEncoding.EncodeToString([]byte{1, 2}),
			base64.StdEncoding.EncodeToString([]byte{3, 4}),
		},
		"Text": []any{"hi", "yo"},
	}, got)
}

// TestConvertToJSONFriendlyNamedByteSlice covers a type defined from []byte at the converters.
func TestConvertToJSONFriendlyNamedByteSlice(t *testing.T) {
	type namedBytes []byte
	type row struct {
		Bin  namedBytes `parquet:"name=bin, type=BYTE_ARRAY"`
		Text namedBytes `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
		UUID namedBytes `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, logicaltype=UUID, length=16"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)

	uuid := namedBytes{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}
	got, err := ConvertToJSONFriendly(row{Bin: namedBytes{1, 2}, Text: namedBytes("hi"), UUID: uuid}, sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"Bin":  base64.StdEncoding.EncodeToString([]byte{1, 2}),
		"Text": "hi",
		"UUID": "550e8400-e29b-41d4-a716-446655440000",
	}, got)
}

func TestConvertToJSONFriendlyByteBackedDecimal(t *testing.T) {
	type namedString string
	type namedBytes []byte
	t.Run("string", testDecimalFields[string])
	t.Run("bytes", testDecimalFields[[]byte])
	t.Run("named string", testDecimalFields[namedString])
	t.Run("named bytes", testDecimalFields[namedBytes])
}

func testDecimalFields[T ~string | ~[]byte](t *testing.T) {
	type row[B any] struct {
		Variable B `parquet:"name=variable, type=BYTE_ARRAY, convertedtype=DECIMAL, precision=9, scale=2"`
		Fixed    B `parquet:"name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=4, convertedtype=DECIMAL, precision=9, scale=2"`
	}
	for _, annotation := range []string{"logical", "converted"} {
		t.Run(annotation, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(new(row[[]byte]))
			require.NoError(t, err)
			// Struct tags populate both annotations. Keep only the one under test.
			for _, leaf := range sh.SchemaElements[1:] {
				if annotation == "logical" {
					leaf.ConvertedType = nil
				} else {
					leaf.LogicalType = nil
				}
			}
			input := row[T]{Variable: T("\x01\x00"), Fixed: T("\xff\xff\xff\x00")}
			got, err := ConvertToJSONFriendly(input, sh)
			require.NoError(t, err)
			require.Equal(t, map[string]any{"Variable": json.Number("2.56"), "Fixed": json.Number("-2.56")}, got)
			require.Equal(t, "\xff\xff\xff\x00", string(input.Fixed))

			for _, invalid := range []string{"\x01\x00", "\x00\x00\x00\x01\x00"} {
				input.Fixed = T(invalid)
				_, err = ConvertToJSONFriendly(input, sh)
				require.ErrorIs(t, err, types.ErrUnrenderable)
			}
		})
	}
}

func TestConvertToJSONFriendlyNamedIntegers(t *testing.T) {
	type cents int32
	type ticks int64
	type row struct {
		Price cents `parquet:"name=price, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
		Total ticks `parquet:"name=total, type=INT64, convertedtype=DECIMAL, precision=18, scale=2"`
		Day   cents `parquet:"name=day, type=INT32, convertedtype=DATE"`
		Clock cents `parquet:"name=clock, type=INT32, convertedtype=TIME_MILLIS"`
		Stamp ticks `parquet:"name=stamp, type=INT64, convertedtype=TIMESTAMP_MICROS, isadjustedtoutc=true"`
		Small cents `parquet:"name=small, type=INT32, convertedtype=UINT_8"`
		Big   ticks `parquet:"name=big, type=INT64, convertedtype=UINT_64"`
	}
	// The legacy DATE annotation passes the day count through; the logical one renders the date.
	days := map[string]any{"logical": "2024-01-01", "converted": cents(19723)}
	for _, annotation := range []string{"logical", "converted"} {
		t.Run(annotation, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(new(row))
			require.NoError(t, err)
			// Struct tags populate both annotations. Keep only the one under test.
			for _, leaf := range sh.SchemaElements[1:] {
				if annotation == "logical" {
					leaf.ConvertedType = nil
				} else {
					leaf.LogicalType = nil
				}
			}
			input := row{Price: 256, Total: -256, Day: 19723, Clock: 3723004, Stamp: 1700000000123456, Small: 255, Big: -1}
			got, err := ConvertToJSONFriendly(input, sh)
			require.NoError(t, err)
			require.Equal(t, map[string]any{
				"Price": json.Number("2.56"),
				"Total": json.Number("-2.56"),
				"Day":   days[annotation],
				"Clock": "01:02:03.004",
				"Stamp": "2023-11-14T22:13:20.123456Z",
				"Small": uint8(255),
				"Big":   uint64(18446744073709551615),
			}, got)

			input.Small = 256
			_, err = ConvertToJSONFriendly(input, sh)
			require.ErrorIs(t, err, types.ErrUnrenderable)
		})
	}
}

// statusCode marshals itself wherever a column passes it through unconverted.
type statusCode int32

func (s statusCode) MarshalText() ([]byte, error) { return fmt.Appendf(nil, "S%d", int32(s)), nil }

func TestConvertToJSONFriendlyKeepsIntegerMarshalers(t *testing.T) {
	type row struct {
		Plain  statusCode `parquet:"name=plain, type=INT32"`
		Signed statusCode `parquet:"name=signed, type=INT32, convertedtype=INT_32"`
		Price  statusCode `parquet:"name=price, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	got, err := ConvertToJSONFriendly(row{Plain: 3, Signed: 3, Price: 256}, sh)
	require.NoError(t, err)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	// A column that converts the value renders it by its annotation instead.
	require.JSONEq(t, `{"Plain":"S3","Signed":"S3","Price":2.56}`, string(encoded))
}

func TestConvertToJSONFriendlyStructMapKeys(t *testing.T) {
	type key struct {
		A string `json:"a"`
		B string `json:"b"`
	}
	input := map[key]int{
		{"one b:two", "three"}: 1,
		{"one", "two b:three"}: 2,
	}
	got, err := ConvertToJSONFriendly(input, &schema.SchemaHandler{})
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		`{"a":"one b:two","b":"three"}`: 1,
		`{"a":"one","b":"two b:three"}`: 2,
	}, got)
}

func TestConvertToJSONFriendlyUnencodableMapKey(t *testing.T) {
	type key struct{ Value chan int }
	_, err := ConvertToJSONFriendly(map[key]int{{make(chan int)}: 1}, &schema.SchemaHandler{})
	require.ErrorContains(t, err, "encode struct map key")
}

func TestFormatJSONMapKeyHTML(t *testing.T) {
	got, err := FormatJSONMapKey(map[string]any{"s": "<a&b>"})
	require.NoError(t, err)
	require.Equal(t, `{"s":"<a&b>"}`, got)
}

func TestConvertStructToJSONFriendly(t *testing.T) {
	t.Run("with_path_prefix", func(t *testing.T) {
		type oldListTestStruct struct {
			Array []int32 `json:"array"`
		}
		val := reflect.ValueOf(oldListTestStruct{Array: []int32{42}})
		schemaHandler, err := schema.NewSchemaHandlerFromStruct(new(oldListTestStruct))
		require.NoError(t, err)

		result, err := convertStructToJSONFriendly(val, schemaHandler, -1, &jsonConverter{})
		require.NoError(t, err)
		require.NotNil(t, result)
	})

	t.Run("unexported_fields", func(t *testing.T) {
		type mixedFieldStruct struct {
			ExportedField   int32 `json:"exported"`
			unexportedField int32
		}

		val := reflect.ValueOf(mixedFieldStruct{
			ExportedField:   42,
			unexportedField: 100,
		})

		schemaHandler, err := schema.NewSchemaHandlerFromStruct(new(mixedFieldStruct))
		require.NoError(t, err)
		result, err := convertStructToJSONFriendly(val, schemaHandler, -1, &jsonConverter{})
		require.NoError(t, err)

		resultMap, ok := result.(map[string]any)
		require.True(t, ok)

		require.Contains(t, resultMap, "exported")
		require.Equal(t, int32(42), resultMap["exported"])
		require.NotContains(t, resultMap, "unexportedField")
	})
}

func TestConvertToJSONFriendlyValueMode(t *testing.T) {
	type Row struct {
		Price  int32            `parquet:"name=price, type=INT32, convertedtype=DECIMAL, scale=2, precision=9"`
		Day    int32            `parquet:"name=day, type=INT32, convertedtype=DATE"`
		Name   string           `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Prices []int32          `parquet:"name=prices, type=LIST, valuetype=INT32, valueconvertedtype=DECIMAL, valuescale=2, valueprecision=9"`
		ByDay  map[string]int32 `parquet:"name=by_day, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, valueconvertedtype=DATE"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)
	row := Row{Price: 12345, Day: 19000, Name: "a", Prices: []int32{150}, ByDay: map[string]int32{"k": 19001}}

	interpreted, err := ConvertToJSONFriendly(row, sh)
	require.NoError(t, err)
	explicit, err := ConvertToJSONFriendly(row, sh, WithValueMode(types.ValueModeInterpreted))
	require.NoError(t, err)
	require.Equal(t, interpreted, explicit)

	// Raw mode reaches leaves inside lists and maps too.
	raw, err := ConvertToJSONFriendly(row, sh, WithValueMode(types.ValueModeRaw))
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"Price":  int32(12345),
		"Day":    int32(19000),
		"Name":   "a",
		"Prices": []any{int32(150)},
		"ByDay":  map[string]any{"k": int32(19001)},
	}, raw)
	require.NotEqual(t, interpreted, raw)

	_, err = ConvertToJSONFriendly(row, sh, WithValueMode(types.ValueMode(7)))
	require.ErrorIs(t, err, types.ErrUnsupportedValueMode)
}

// repeatedList and repeatedColumn wrap E in a legacy LIST c whose element inner is a REPEATED three-level LIST.
type (
	repeatedList[E any] struct {
		List []E `parquet:"name=list, repetitiontype=REPEATED"`
	}
	repeatedColumn[E any] struct {
		Inner []repeatedList[E] `parquet:"name=inner, repetitiontype=REPEATED"`
	}
	repeatedRow[E any] struct {
		C *repeatedColumn[E] `parquet:"name=c"`
	}
)

func TestConvertToJSONFriendly_RepeatedList(t *testing.T) {
	type dateElement struct {
		Element *int32 `parquet:"name=element, type=INT32, convertedtype=DATE"`
	}
	type textElement struct {
		Element *string `parquet:"name=element, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	type binaryElement struct {
		Element *[]byte `parquet:"name=element, type=BYTE_ARRAY"`
	}
	type day struct {
		Day int32 `parquet:"name=day, type=INT32, convertedtype=DATE"`
	}
	type structElement struct {
		Element *day `parquet:"name=element"`
	}
	type listElement struct {
		Element *repeatedList[dateElement] `parquet:"name=element"`
	}
	type keyValue struct {
		Key   string `parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`
		Value *int32 `parquet:"name=value, type=INT32, convertedtype=DATE"`
	}
	type mapGroup struct {
		Key_value []keyValue `parquet:"name=key_value, repetitiontype=REPEATED"`
	}
	type mapRow struct {
		C *struct {
			M []mapGroup `parquet:"name=m, repetitiontype=REPEATED"`
		} `parquet:"name=c"`
	}
	date, text, invalid, raw := int32(19723), "hi", "\xff", []byte("hi")
	dates := repeatedRow[dateElement]{C: &repeatedColumn[dateElement]{Inner: []repeatedList[dateElement]{{List: []dateElement{{&date}, {}}}, {}}}}
	ctx := context.Background()
	// read writes row with c, inner and groups annotated, then reads it as obj, or as the inferred type for nil.
	read := func(t *testing.T, row any, groups map[string]format.ConvertedType, obj any) ([]any, *schema.SchemaHandler) {
		t.Helper()
		annotations := map[string]format.ConvertedType{"c": format.ConvertedType_LIST, "inner": format.ConvertedType_LIST}
		maps.Copy(annotations, groups)
		data := rewriteFooter(t, writeFooterTestParquet(t, reflect.New(reflect.TypeOf(row)).Interface(), row), func(footer *format.FileMetaData) {
			for _, element := range footer.Schema {
				if annotation, ok := annotations[element.Name]; ok && element.NumChildren != nil {
					element.ConvertedType = common.ToPtr(annotation)
				}
			}
		})
		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), obj, WithNP(1))
		require.NoError(t, err)
		rows, err := pr.ReadByNumber(ctx, int(pr.GetNumRows()))
		require.NoError(t, err)
		require.NoError(t, pr.ReadStop(ctx))
		return rows, pr.SchemaHandler
	}
	toJSON := func(t *testing.T, rows any, sh *schema.SchemaHandler) string {
		t.Helper()
		friendly, err := ConvertToJSONFriendly(rows, sh)
		require.NoError(t, err)
		got, err := json.Marshal(friendly)
		require.NoError(t, err)
		return string(got)
	}

	tests := map[string]struct {
		row    any
		groups map[string]format.ConvertedType
		opts   []JSONConvertOption
		want   string
		errMsg string
	}{
		"date": {
			row:  dates,
			want: `[{"c":[["2024-01-01",null],[]]}]`,
		},
		"text": {
			row:  repeatedRow[textElement]{C: &repeatedColumn[textElement]{Inner: []repeatedList[textElement]{{List: []textElement{{&text}}}}}},
			want: `[{"c":[["hi"]]}]`,
		},
		"binary": {
			row:  repeatedRow[binaryElement]{C: &repeatedColumn[binaryElement]{Inner: []repeatedList[binaryElement]{{List: []binaryElement{{&raw}}}}}},
			want: `[{"c":[["aGk="]]}]`,
		},
		"struct": {
			row:  repeatedRow[structElement]{C: &repeatedColumn[structElement]{Inner: []repeatedList[structElement]{{List: []structElement{{&day{Day: date}}}}}}},
			want: `[{"c":[[{"day":"2024-01-01"}]]}]`,
		},
		"list": {
			row: repeatedRow[listElement]{C: &repeatedColumn[listElement]{Inner: []repeatedList[listElement]{
				{List: []listElement{{&repeatedList[dateElement]{List: []dateElement{{&date}}}}}},
			}}},
			groups: map[string]format.ConvertedType{"element": format.ConvertedType_LIST},
			want:   `[{"c":[[["2024-01-01"]]]}]`,
		},
		"map": {
			row: mapRow{C: &struct {
				M []mapGroup `parquet:"name=m, repetitiontype=REPEATED"`
			}{M: []mapGroup{{Key_value: []keyValue{{"k", &date}}}}}},
			groups: map[string]format.ConvertedType{"m": format.ConvertedType_MAP},
			want:   `[{"c":[{"k":"2024-01-01"}]}]`,
		},
		"enforce_utf8": {
			row:    repeatedRow[textElement]{C: &repeatedColumn[textElement]{Inner: []repeatedList[textElement]{{List: []textElement{{&invalid}}}}}},
			opts:   []JSONConvertOption{WithEnforceUTF8(true)},
			errMsg: "UTF-8",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			rows, sh := read(t, tc.row, tc.groups, nil)
			if tc.errMsg != "" {
				_, err := ConvertToJSONFriendly(rows, sh, tc.opts...)
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.JSONEq(t, tc.want, toJSON(t, rows, sh))
		})
	}

	// A caller's rows may hold each LIST in an interface.
	t.Run("interface_elements", func(t *testing.T) {
		_, sh := read(t, dates, nil, nil)
		type anyColumn struct {
			Inner []any `json:"inner"`
		}
		rows := []any{struct {
			C *anyColumn `json:"c"`
		}{C: &anyColumn{Inner: []any{[]any{date, nil}, []any{}}}}}
		require.JSONEq(t, `[{"c":[["2024-01-01",null],[]]}]`, toJSON(t, rows, sh))
	})
	// Typed rows hold each LIST as the wrapper struct the tags spell out.
	t.Run("typed_wrapper", func(t *testing.T) {
		type typedRow struct {
			C *struct {
				Inner []repeatedList[dateElement] `parquet:"name=inner, convertedtype=LIST, repetitiontype=REPEATED"`
			} `parquet:"name=c"`
		}
		rows, sh := read(t, dates, nil, new(typedRow))
		require.JSONEq(t, `[{"C":{"Inner":[{"List":[{"Element":"2024-01-01"},{"Element":null}]},{"List":[]}]}}]`, toJSON(t, rows, sh))
	})
}

// Sibling columns that share a file name keep every value, the later ones under a suffixed key.
func TestConvertToJSONFriendly_DuplicateNames(t *testing.T) {
	data := duplicateNameFile(t)
	pr, err := NewParquetReader(t.Context(), bytes.NewReader(data), int64(len(data)), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.Background())) })
	rows, err := pr.ReadByNumber(t.Context(), 2)
	require.NoError(t, err)

	want := `[{"Foo":1,"Foo_1":2,"Bar":3},{"Foo":4,"Foo_1":5,"Bar":6}]`
	friendly, err := ConvertToJSONFriendly(rows, pr.SchemaHandler)
	require.NoError(t, err)
	got, err := json.Marshal(friendly)
	require.NoError(t, err)
	require.JSONEq(t, want, string(got))

	// The inferred row type carries the same keys, so encoding/json no longer drops both Foo fields.
	got, err = json.Marshal(rows)
	require.NoError(t, err)
	require.JSONEq(t, want, string(got))
}

// Suffixes are counted per group: duplicate groups, and duplicate fields inside a group or a LIST element.
func TestConvertToJSONFriendly_NestedDuplicateNames(t *testing.T) {
	type group struct {
		A int32 `parquet:"name=a, type=INT32"`
		B int32 `parquet:"name=b, type=INT32"`
	}
	type item struct {
		X int32 `parquet:"name=x, type=INT32"`
		Y int32 `parquet:"name=y, type=INT32"`
	}
	type record struct {
		G1 group  `parquet:"name=g1"`
		G2 group  `parquet:"name=g2"`
		L  []item `parquet:"name=l, type=LIST"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(record))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, record{group{1, 2}, group{3, 4}, []item{{5, 6}, {7, 8}}}))
	require.NoError(t, pw.WriteStop(ctx))
	data := rewriteFooter(t, buf.Bytes(), func(f *format.FileMetaData) {
		var names []string
		for _, se := range f.Schema {
			names = append(names, se.Name)
		}
		require.Equal(t, []string{"parquet_go_root", "g1", "a", "b", "g2", "a", "b", "l", "list", "element", "x", "y"}, names)
		// g1 and g2 become g, g1's b becomes a, and each element's y becomes x.
		f.Schema[1].Name, f.Schema[3].Name, f.Schema[4].Name, f.Schema[11].Name = "g", "a", "g", "x"
		paths := [][]string{{"g", "a"}, {"g", "a"}, {"g", "a"}, {"g", "b"}, {"l", "list", "element", "x"}, {"l", "list", "element", "x"}}
		for i, chunk := range f.RowGroups[0].Columns {
			chunk.MetaData.PathInSchema = paths[i]
		}
	})
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.Background())) })
	rows, err := pr.ReadByNumber(ctx, 1)
	require.NoError(t, err)

	want := `[{"g":{"a":1,"a_1":2},"g_1":{"a":3,"b":4},"l":[{"x":5,"x_1":6},{"x":7,"x_1":8}]}]`
	friendly, err := ConvertToJSONFriendly(rows, pr.SchemaHandler)
	require.NoError(t, err)
	got, err := json.Marshal(friendly)
	require.NoError(t, err)
	require.JSONEq(t, want, string(got))
	got, err = json.Marshal(rows)
	require.NoError(t, err)
	require.JSONEq(t, want, string(got))
}

// An inferred row renders every file name as its key, even one a json tag would read as options or "skip".
func TestConvertToJSONFriendly_KeysFromFileNames(t *testing.T) {
	type record struct {
		C0 int32 `parquet:"name=c0, type=INT32"`
		C1 int32 `parquet:"name=c1, type=INT32"`
		C2 int32 `parquet:"name=c2, type=INT32"`
		C3 int32 `parquet:"name=c3, type=INT32"`
		C4 int32 `parquet:"name=c4, type=INT32"`
		C5 int32 `parquet:"name=c5, type=INT32"`
		C6 int32 `parquet:"name=c6, type=INT32"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(record))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, record{1, 2, 3, 4, 5, 6, 7}))
	require.NoError(t, pw.WriteStop(ctx))
	names := []string{"a,b", "a", `q"x`, `back\slash`, "-", "a,b", "plain"}
	data := rewriteFooter(t, buf.Bytes(), func(f *format.FileMetaData) {
		for i, chunk := range f.RowGroups[0].Columns {
			f.Schema[i+1].Name, chunk.MetaData.PathInSchema = names[i], []string{names[i]}
		}
	})
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.Background())) })
	rows, err := pr.ReadByNumber(ctx, 1)
	require.NoError(t, err)

	friendly, err := ConvertToJSONFriendly(rows, pr.SchemaHandler)
	require.NoError(t, err)
	got, err := json.Marshal(friendly)
	require.NoError(t, err)
	require.JSONEq(t, `[{"a,b":1,"a":2,"q\"x":3,"back\\slash":4,"-":5,"a,b_1":6,"plain":7}]`, string(got))

	// A caller's own struct keeps the usual json tag reading, even where a tag spells its column's name.
	type own struct {
		ID       int32 `parquet:"name=id, type=INT32" json:"id,omitempty"`
		Renamed  int32 `parquet:"name=amount, type=INT32" json:"total"`
		Untagged int32 `parquet:"name=untagged, type=INT32"`
		Hidden   int32 `parquet:"name=-, type=INT32" json:"-"`
	}
	ownSchema, err := schema.NewSchemaHandlerFromStruct(new(own))
	require.NoError(t, err)
	converted, err := ConvertToJSONFriendly(own{1, 2, 3, 4}, ownSchema)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"id": int32(1), "total": int32(2), "Untagged": int32(3), "Hidden": int32(4)}, converted)
}

// Two groups can share one inferred Go type, so each field's column, and its rendering, is cached per group.
func TestConvertToJSONFriendly_SameTypeInTwoGroups(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=g1","Fields":[{"Tag":"name=d, type=INT32, convertedtype=DATE"}]},
		{"Tag":"name=g2","Fields":[{"Tag":"name=d, type=INT32"}]}]}`)
	require.NoError(t, err)
	rowType := sh.GetTypes()[0]
	require.Equal(t, rowType.Field(0).Type, rowType.Field(1).Type, "both groups infer the same Go type")
	row := reflect.New(rowType).Elem()
	row.Field(0).Field(0).SetInt(1)
	row.Field(1).Field(0).SetInt(1)
	got, err := ConvertToJSONFriendly(row.Interface(), sh)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"g1": map[string]any{"d": "1970-01-02"}, "g2": map[string]any{"d": int32(1)}}, got)
}
