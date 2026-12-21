package schema

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestApplyFixedTypeLength(t *testing.T) {
	testCases := map[string]struct {
		schema   format.SchemaElement
		info     Tag
		expected *int32
	}{
		"uuid-on-fixed-len": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				LogicalType: &format.LogicalType{UUID: &format.UUIDType{}},
			},
			Tag{},
			common.ToPtr(int32(16)),
		},
		// A UUID on the wrong physical type is rejected by validation, but the width
		// must not be stamped onto the element on the way there.
		"uuid-on-byte-array": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{UUID: &format.UUIDType{}},
			},
			Tag{},
			nil,
		},
		"float16-on-byte-array": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{FLOAT16: &format.Float16Type{}},
			},
			Tag{},
			nil,
		},
		"interval-on-byte-array": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_BYTE_ARRAY),
				ConvertedType: common.ToPtr(format.ConvertedType_INTERVAL),
			},
			Tag{},
			nil,
		},
		"nil-type": {
			format.SchemaElement{
				LogicalType: &format.LogicalType{UUID: &format.UUIDType{}},
			},
			Tag{},
			nil,
		},
		"unannotated": {
			format.SchemaElement{Type: common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY)},
			Tag{},
			nil,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			applyFixedTypeLength(&tc.schema, &tc.info)
			if tc.expected == nil {
				require.Nil(t, tc.schema.TypeLength)
				return
			}
			require.NotNil(t, tc.schema.TypeLength)
			require.Equal(t, *tc.expected, *tc.schema.TypeLength)
		})
	}
}

func TestBuilderGroup(t *testing.T) {
	const schemaFor = `{"Tag":"name=root","Fields":[{"Tag":"%s","Fields":[{"Tag":"name=a, type=INT32"}]}]}`
	tests := map[string]struct {
		tag       string
		errMsg    string
		readErr   bool // a read schema fails too
		converted *format.ConvertedType
	}{
		"plain":                    {tag: "name=g"},
		"map_key_value":            {tag: "name=g, convertedtype=MAP_KEY_VALUE", converted: common.ToPtr(format.ConvertedType_MAP_KEY_VALUE)},
		"primitive_converted_type": {tag: "name=g, convertedtype=UTF8", errMsg: "does not match group or primitive field"},
		"primitive_logical_type":   {tag: "name=g, logicaltype=STRING", errMsg: "does not match group or primitive field"},
		"unknown_converted_type":   {tag: "name=g, convertedtype=BOGUS", errMsg: "convertedtype [BOGUS]", readErr: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			schema := fmt.Sprintf(schemaFor, tt.tag)
			sh, err := NewSchemaHandlerFromJSON(schema)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				// A read schema drops an annotation it cannot use, as for a leaf.
				sh, err = NewReadSchema(schema)
				if tt.readErr {
					require.ErrorContains(t, err, tt.errMsg)
					return
				}
			}
			require.NoError(t, err)
			require.Equal(t, tt.converted, sh.SchemaElements[1].ConvertedType)
			require.Nil(t, sh.SchemaElements[1].Type)
		})
	}

	// JSON tags are checked before this, so only a Tag built in Go reaches it.
	_, err := builder{}.group(&Tag{InName: "G", fieldAttr: fieldAttr{convertedType: "BOGUS"}}, 1)
	require.ErrorContains(t, err, "convertedtype [BOGUS]")
}
