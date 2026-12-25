package reader

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/schema"
)

func TestGetFieldNameFromTag(t *testing.T) {
	tests := []struct {
		name     string
		field    reflect.StructField
		expected string
	}{
		{
			name: "json_tag_with_name",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  `json:"json_name"`,
			},
			expected: "json_name",
		},
		{
			name: "json_tag_with_options",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  `json:"json_name,omitempty"`,
			},
			expected: "json_name",
		},
		{
			name: "json_tag_with_multiple_options",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  `json:"json_name,omitempty,string"`,
			},
			expected: "json_name",
		},
		{
			name: "json_tag_dash_means_skip",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  `json:"-"`,
			},
			expected: "FieldName", // Falls back to struct field name
		},
		{
			name: "json_tag_empty_name",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  `json:",omitempty"`,
			},
			expected: "FieldName", // Falls back to struct field name
		},
		{
			name: "no_json_tag",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  `parquet:"name=field_name"`,
			},
			expected: "FieldName", // Falls back to struct field name
		},
		{
			name: "empty_tag",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  "",
			},
			expected: "FieldName", // Falls back to struct field name
		},
		{
			name: "json_tag_empty",
			field: reflect.StructField{
				Name: "FieldName",
				Tag:  `json:""`,
			},
			expected: "FieldName", // Falls back to struct field name
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := getFieldNameFromTag(tt.field)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestListElementNodes(t *testing.T) {
	type Nested struct {
		Value float64 `parquet:"name=value, type=DOUBLE"`
	}
	type Wrapper struct {
		Element *float64 `parquet:"name=element, type=DOUBLE"`
	}
	type ListGroup struct {
		List []Wrapper `parquet:"name=list, repetitiontype=REPEATED"`
	}
	type PathStruct struct {
		Scores []float64 `parquet:"name=scores, type=DOUBLE, repetitiontype=REPEATED"`
		Ratios []float64 `parquet:"name=ratios, type=LIST, valuetype=DOUBLE"`
		Nested Nested    `parquet:"name=nested"`
		// Tags declare a REPEATED three-level LIST by spelling out its wrapper.
		Repeated []ListGroup `parquet:"name=repeated, convertedtype=LIST, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(PathStruct))
	require.NoError(t, err)

	node := func(path ...string) int32 {
		index, err := schema.Lookup(sh, path)
		require.NoError(t, err)
		return index
	}

	tests := []struct {
		name     string
		node     int32
		expected int32
		list     int32
	}{
		{name: "no node", node: -1, expected: -1, list: -1},
		{name: "three level list uses List/Element", node: node("ratios"), expected: node("ratios", "list", "element"), list: -1},
		{name: "legacy repeated column is its own element", node: node("scores"), expected: node("scores"), list: -1},
		{
			name:     "repeated three level list is its own element and holds a LIST",
			node:     node("repeated"),
			expected: node("repeated"),
			list:     node("repeated", "list", "element"),
		},
		{name: "group without List/Element has no element", node: node("nested"), expected: -1, list: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			element, inner := listElementNodes(sh, tt.node)
			require.Equal(t, tt.expected, element)
			require.Equal(t, tt.list, inner)
		})
	}
}

func TestLookupSchemaElement(t *testing.T) {
	type Row struct {
		Day int32 `parquet:"name=day, type=INT32, convertedtype=DATE"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)

	require.Same(t, sh.SchemaElements[1], lookupSchemaElement(sh, 1))
	for _, node := range []int32{-1, 2} {
		require.Nil(t, lookupSchemaElement(sh, node), node)
	}
	require.Nil(t, lookupSchemaElement(nil, 0))
}

func TestIsPrimitiveByteSlice(t *testing.T) {
	type Row struct {
		Bin   []byte   `parquet:"name=bin, type=BYTE_ARRAY"`
		Fixed []byte   `parquet:"name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=12"`
		Ts    []byte   `parquet:"name=ts, type=INT96"`
		Rep   [][]byte `parquet:"name=rep, type=INT96, repetitiontype=REPEATED"`
		Ints  []byte   `parquet:"name=ints, type=LIST, valuetype=INT32"`
		Num   int32    `parquet:"name=num, type=INT32"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)
	node := func(name string) int32 {
		index, err := schema.Lookup(sh, []string{name})
		require.NoError(t, err)
		return index
	}
	bytesVal := reflect.ValueOf([]byte{1})

	testCases := []struct {
		name string
		val  reflect.Value
		node int32
		want bool
	}{
		{"BYTE_ARRAY", bytesVal, node("bin"), true},
		{"FIXED_LEN_BYTE_ARRAY", bytesVal, node("fixed"), true},
		{"INT96", bytesVal, node("ts"), true},
		{"repeated INT96 shares its values' path", bytesVal, node("rep"), true},
		{"LIST carried in a []byte", bytesVal, node("ints"), false},
		{"INT32 leaf", bytesVal, node("num"), false},
		{"group", bytesVal, 0, false},
		{"no node", bytesVal, -1, false},
		{"not a byte slice", reflect.ValueOf([]int32{1}), node("ts"), false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isPrimitiveByteSlice(tc.val, sh, tc.node))
		})
	}
}
