package schema

import (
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
