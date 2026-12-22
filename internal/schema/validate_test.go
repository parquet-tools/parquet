package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestValidateGroupTypes(t *testing.T) {
	one := common.ToPtr(int32(1))
	physical := common.ToPtr(format.Type_INT32)
	for _, tc := range []struct {
		name     string
		elements []*format.SchemaElement
		errMsg   string
	}{
		{"valid", []*format.SchemaElement{{Name: "root", NumChildren: one}, {Name: "group", NumChildren: one}, {Name: "leaf", Type: physical, NumChildren: common.ToPtr(int32(0))}}, ""},
		{"untyped-empty-root", []*format.SchemaElement{{Name: "root"}}, ""},
		{"typed-root-implicit-zero", []*format.SchemaElement{{Name: "root", Type: physical}}, "has physical type INT32"},
		{"typed-root-explicit-zero", []*format.SchemaElement{{Name: "root", Type: physical, NumChildren: common.ToPtr(int32(0))}}, "has physical type INT32"},
		{"typed-root", []*format.SchemaElement{{Name: "root", Type: physical, NumChildren: one}, {Name: "leaf", Type: physical}}, `element 0 ("root") has physical type INT32 and num_children 1`},
		{"typed-group", []*format.SchemaElement{{Name: "root", NumChildren: one}, {Name: "group", Type: physical, NumChildren: one}, {Name: "leaf", Type: physical}}, `element 1 ("group") has physical type INT32 and num_children 1`},
		{"nil-element", []*format.SchemaElement{nil}, "element 0 is nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateGroupTypes(tc.elements)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestSchemaHandler_ValidateUniqueNames(t *testing.T) {
	type nested struct {
		X int32 `parquet:"name=x, type=INT32"`
		Y int32 `parquet:"name=x, type=INT32"`
	}
	type child struct {
		V int32 `parquet:"name=v, type=INT32"`
	}
	jsonSchema := func(a, b string) string {
		return `{"Tag": "name=root", "Fields": [{"Tag": "name=` + a + `, type=INT32"}, {"Tag": "name=` + b + `, type=INT32"}]}`
	}

	testCases := map[string]struct {
		build  func() (*SchemaHandler, error)
		errMsg string
	}{
		"struct-sibling-duplicate": {
			build: func() (*SchemaHandler, error) {
				return NewSchemaHandlerFromStruct(new(struct {
					A int64  `parquet:"name=value, type=INT64"`
					B string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
				}))
			},
			errMsg: `duplicate column name "value" under parquet_go_root`,
		},
		"struct-nested-duplicate": {
			build: func() (*SchemaHandler, error) {
				return NewSchemaHandlerFromStruct(new(struct {
					N nested `parquet:"name=n"`
				}))
			},
			errMsg: `duplicate column name "x" under n`,
		},
		"struct-same-leaf-under-different-parents": {
			build: func() (*SchemaHandler, error) {
				return NewSchemaHandlerFromStruct(new(struct {
					A child `parquet:"name=a"`
					B child `parquet:"name=b"`
				}))
			},
		},
		"json-sibling-duplicate": {
			build:  func() (*SchemaHandler, error) { return NewSchemaHandlerFromJSON(jsonSchema("value", "value")) },
			errMsg: `duplicate column name "value" under root`,
		},
		"json-internal-name-collision": {
			build:  func() (*SchemaHandler, error) { return NewSchemaHandlerFromJSON(jsonSchema("value", "Value")) },
			errMsg: `duplicate column name "Value" under root`,
		},
		"csv-sibling-duplicate": {
			build: func() (*SchemaHandler, error) {
				return NewSchemaHandlerFromMetadata([]string{"name=value, type=INT32", "name=value, type=INT64"})
			},
			errMsg: `duplicate column name "value" under parquet_go_root`,
		},
		"no-infos-falls-back-to-element-names": {
			build: func() (*SchemaHandler, error) {
				sh := &SchemaHandler{SchemaElements: []*format.SchemaElement{
					{Name: "root", NumChildren: common.ToPtr(int32(2))},
					{Name: "value"},
					{Name: "value"},
				}}
				return sh, sh.ValidateUniqueNames()
			},
			errMsg: `duplicate column name "value" under root`,
		},
		"nil-element": {
			build: func() (*SchemaHandler, error) {
				sh := &SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, nil}}
				return sh, sh.ValidateUniqueNames()
			},
			errMsg: "schema element 1 is nil",
		},
		"schema-list-sibling-duplicate": {
			build: func() (*SchemaHandler, error) {
				sh := newSchemaHandlerFromSchemaList([]*format.SchemaElement{
					{Name: "root", NumChildren: common.ToPtr(int32(2))},
					{Name: "value", Type: common.ToPtr(format.Type_INT32)},
					{Name: "value", Type: common.ToPtr(format.Type_INT64)},
				})
				return sh, sh.ValidateUniqueNames()
			},
			errMsg: `duplicate column name "value" under root`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			_, err := tc.build()
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func TestStandaloneSchemaValidation(t *testing.T) {
	type row struct {
		X int32 `parquet:"name=x,type=INT32"`
	}
	for _, input := range []any{row{}, new(row), `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32"}]}`, []string{"name=x,type=INT32"}} {
		require.NoError(t, ValidateSchema(input))
	}
	fields := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, {Name: "x", Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UTF8)}}
	sh, err := NewSchemaHandlerFromSchemaList(fields)
	require.NoError(t, err)
	for _, input := range []any{fields, sh} {
		require.ErrorContains(t, ValidateSchema(input), "BYTE_ARRAY")
		got, err := NewReadSchema(input)
		require.NoError(t, err)
		require.Nil(t, got.SchemaElements[1].ConvertedType)
		require.NotNil(t, fields[1].ConvertedType)
	}
	require.Error(t, ValidateSchema(nil))
	require.ErrorContains(t, ValidateSchema("null"), "null JSON schema node")
	require.Error(t, ValidateSchema([]*format.SchemaElement{fields[1]}))
	require.Error(t, ValidateSchema([]*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(2))}, fields[1], fields[1]}))
	_, err = NewReadSchema([]*format.SchemaElement{nil})
	require.Error(t, err)
	for _, input := range []any{[]string{"name=x,type=INT32,convertedtype=UTF8"}, `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32,logicaltype=STRING"}]}`} {
		require.Error(t, ValidateSchema(input))
		sh, err := NewReadSchema(input)
		require.NoError(t, err)
		require.Nil(t, sh.SchemaElements[1].LogicalType)
	}
	// Readers keep a MAP whose key is optional, but a schema to write with must not have one.
	optionalKey := `{"Tag":"name=root","Fields":[{"Tag":"name=m, convertedtype=MAP","Fields":[{"Tag":"name=kv, repetitiontype=REPEATED","Fields":[{"Tag":"name=k, type=INT32, repetitiontype=OPTIONAL"}]}]}]}`
	require.ErrorContains(t, ValidateSchema(optionalKey), "field [M]: a MAP key must be REQUIRED")
	_, err = NewReadSchema(optionalKey)
	require.NoError(t, err)
	// A LIST or MAP on the root would make the root the collection, so no row could be written.
	for _, tag := range []string{"convertedtype=LIST", "logicaltype=LIST"} {
		rootList := `{"Tag":"name=root, ` + tag + `","Fields":[{"Tag":"name=e, type=INT32, repetitiontype=REPEATED"}]}`
		require.ErrorContains(t, ValidateSchema(rootList), "the root cannot carry an annotation")
		_, err = NewReadSchema(rootList)
		require.NoError(t, err)
	}
}

func TestReadTypedGroup(t *testing.T) {
	for name, lt := range map[string]*format.LogicalType{
		"list": {LIST: &format.ListType{}}, "map": {MAP: &format.MapType{}}, "variant": {VARIANT: &format.VariantType{}}, "legacy list": nil,
	} {
		t.Run(name, func(t *testing.T) {
			group := &format.SchemaElement{Name: "items", NumChildren: common.ToPtr(int32(1)), Type: common.ToPtr(format.Type_INT32), LogicalType: lt}
			if lt == nil {
				group.ConvertedType = common.ToPtr(format.ConvertedType_LIST)
			}
			raw := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, group, {Name: "value", Type: common.ToPtr(format.Type_INT32)}}
			require.Error(t, ValidateSchema(raw))
			sh, err := NewReadSchema(raw)
			require.NoError(t, err)
			got := sh.SchemaElements[1]
			require.Nil(t, got.Type)
			require.Equal(t, lt, got.LogicalType)
			require.Equal(t, group.ConvertedType, got.ConvertedType)
			require.NotNil(t, group.Type)
		})
	}
}

func TestValidatePhysicalLeaf(t *testing.T) {
	for _, pt := range []*format.Type{nil, common.ToPtr(format.Type(999)), common.ToPtr(format.Type(-1))} {
		require.Error(t, ValidateSchema([]*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, {Name: "value", Type: pt}}))
	}
}

func TestValidateDecimalSchema(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		physical                 format.Type
		length, precision, scale int32
		valid                    bool
	}{
		{"zero", format.Type_BYTE_ARRAY, 0, 0, 0, false},
		{"negative precision", format.Type_BYTE_ARRAY, 0, -1, 0, false},
		{"negative scale", format.Type_BYTE_ARRAY, 0, 1, -1, false},
		{"large scale", format.Type_BYTE_ARRAY, 0, 1, 2, false},
		{"variable", format.Type_BYTE_ARRAY, 0, 100, 100, true},
		{"int32", format.Type_INT32, 0, 9, 2, true},
		{"int32 overflow", format.Type_INT32, 0, 10, 2, false},
		{"int64", format.Type_INT64, 0, 18, 0, true},
		{"int64 overflow", format.Type_INT64, 0, 19, 0, false},
		{"one byte", format.Type_FIXED_LEN_BYTE_ARRAY, 1, 2, 0, true},
		{"one byte overflow", format.Type_FIXED_LEN_BYTE_ARRAY, 1, 3, 0, false},
		{"fixed", format.Type_FIXED_LEN_BYTE_ARRAY, 16, 38, 0, true},
		{"fixed overflow", format.Type_FIXED_LEN_BYTE_ARRAY, 16, 39, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leaf := &format.SchemaElement{Name: "amount", Type: &tc.physical, TypeLength: &tc.length, ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL), Precision: &tc.precision, Scale: &tc.scale}
			raw := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, leaf}
			for _, logical := range []bool{false, true} {
				if logical {
					leaf.LogicalType = &format.LogicalType{DECIMAL: &format.DecimalType{Precision: tc.precision, Scale: tc.scale}}
					leaf.Precision = nil
					leaf.Scale = nil
				}
				err := ValidateSchema(raw)
				if tc.valid {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
			}
		})
	}
}
