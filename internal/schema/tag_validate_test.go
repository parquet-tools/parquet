package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestValidateConvertedType(t *testing.T) {
	testCases := map[string]struct {
		schema format.SchemaElement
		errMsg string
	}{
		// BSON requires BYTE_ARRAY
		"bson-byte-array-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_BYTE_ARRAY),
				ConvertedType: common.ToPtr(format.ConvertedType_BSON),
			},
			"",
		},
		"bson-int32-invalid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT32),
				ConvertedType: common.ToPtr(format.ConvertedType_BSON),
			},
			"ConvertedType BSON can only be used with BYTE_ARRAY",
		},

		// ENUM requires BYTE_ARRAY
		"enum-byte-array-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_BYTE_ARRAY),
				ConvertedType: common.ToPtr(format.ConvertedType_ENUM),
			},
			"",
		},
		"enum-float-invalid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_FLOAT),
				ConvertedType: common.ToPtr(format.ConvertedType_ENUM),
			},
			"ConvertedType ENUM can only be used with BYTE_ARRAY",
		},

		// UINT_64 requires INT64
		"uint64-int64-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT64),
				ConvertedType: common.ToPtr(format.ConvertedType_UINT_64),
			},
			"",
		},
		"uint64-int32-invalid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT32),
				ConvertedType: common.ToPtr(format.ConvertedType_UINT_64),
			},
			"ConvertedType UINT_64 can only be used with INT64",
		},

		// TIMESTAMP_MICROS requires INT64
		"timestamp-micros-int64-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT64),
				ConvertedType: common.ToPtr(format.ConvertedType_TIMESTAMP_MICROS),
			},
			"",
		},
		"timestamp-micros-int32-invalid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT32),
				ConvertedType: common.ToPtr(format.ConvertedType_TIMESTAMP_MICROS),
			},
			"ConvertedType TIMESTAMP_MICROS can only be used with INT64",
		},

		// DECIMAL requires INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY
		"decimal-int32-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT32),
				ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL),
			},
			"",
		},
		"decimal-int64-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT64),
				ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL),
			},
			"",
		},
		"decimal-byte-array-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_BYTE_ARRAY),
				ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL),
			},
			"",
		},
		"decimal-fixed-len-byte-array-valid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL),
			},
			"",
		},
		"decimal-float-invalid": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_FLOAT),
				ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL),
			},
			"ConvertedType DECIMAL can only be used with INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY",
		},

		// nil ConvertedType is a no-op
		"nil-converted-type": {
			format.SchemaElement{
				Type:          common.ToPtr(format.Type_INT32),
				ConvertedType: nil,
			},
			"",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := validateConvertedType(&tc.schema)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestValidateLogicalTypePhysicalConstraints(t *testing.T) {
	testCases := map[string]struct {
		schema format.SchemaElement
		errMsg string
	}{
		// FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length 2
		"float16-fixed-len-byte-array-valid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:  common.ToPtr(int32(2)),
				LogicalType: &format.LogicalType{FLOAT16: &format.Float16Type{}},
			},
			"",
		},
		"float16-byte-array-invalid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{FLOAT16: &format.Float16Type{}},
			},
			"LogicalType FLOAT16 can only be used with FIXED_LEN_BYTE_ARRAY",
		},
		"float16-fixed-len-wrong-length-invalid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:  common.ToPtr(int32(8)),
				LogicalType: &format.LogicalType{FLOAT16: &format.Float16Type{}},
			},
			"LogicalType FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length 2",
		},
		"float16-fixed-len-nil-length-invalid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				LogicalType: &format.LogicalType{FLOAT16: &format.Float16Type{}},
			},
			"LogicalType FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length 2",
		},

		// DECIMAL requires INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY
		"decimal-int32-valid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_INT32),
				LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{}},
			},
			"",
		},
		"decimal-int64-valid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_INT64),
				LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{}},
			},
			"",
		},
		"decimal-byte-array-valid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{}},
			},
			"",
		},
		"decimal-fixed-len-byte-array-valid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{}},
			},
			"",
		},
		"decimal-float-invalid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_FLOAT),
				LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{}},
			},
			"LogicalType DECIMAL can only be used with INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY",
		},

		// GEOMETRY and GEOGRAPHY require BYTE_ARRAY
		"geometry-byte-array-valid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{GEOMETRY: &format.GeometryType{}},
			},
			"",
		},
		"geometry-int32-invalid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_INT32),
				LogicalType: &format.LogicalType{GEOMETRY: &format.GeometryType{}},
			},
			"LogicalType GEOMETRY/GEOGRAPHY can only be used with BYTE_ARRAY",
		},
		"geography-byte-array-valid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{GEOGRAPHY: &format.GeographyType{}},
			},
			"",
		},
		"geography-fixed-len-byte-array-invalid": {
			format.SchemaElement{
				Type:        common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				LogicalType: &format.LogicalType{GEOGRAPHY: &format.GeographyType{}},
			},
			"LogicalType GEOMETRY/GEOGRAPHY can only be used with BYTE_ARRAY",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := validateLogicalType(&tc.schema)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestValidateLogicalTime(t *testing.T) {
	testCases := map[string]struct {
		lt     *format.LogicalType
		pT     format.Type
		errMsg string
	}{
		"nil-time": {
			&format.LogicalType{},
			format.Type_INT32,
			"",
		},
		"millis-int32-valid": {
			&format.LogicalType{TIME: &format.TimeType{Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
			format.Type_INT32,
			"",
		},
		"millis-int64-invalid": {
			&format.LogicalType{TIME: &format.TimeType{Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
			format.Type_INT64,
			"LogicalType TIME(MILLIS) can only be used with INT32",
		},
		"micros-int64-valid": {
			&format.LogicalType{TIME: &format.TimeType{Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
			format.Type_INT64,
			"",
		},
		"nanos-int64-valid": {
			&format.LogicalType{TIME: &format.TimeType{Unit: &format.TimeUnit{NANOS: format.NewNanoSeconds()}}},
			format.Type_INT64,
			"",
		},
		"micros-int32-invalid": {
			&format.LogicalType{TIME: &format.TimeType{Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
			format.Type_INT32,
			"LogicalType TIME(MICROS/NANOS) can only be used with INT64",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := validateLogicalTime(tc.lt, &tc.pT)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestValidateLogicalInteger(t *testing.T) {
	testCases := map[string]struct {
		lt     *format.LogicalType
		pT     format.Type
		errMsg string
	}{
		"nil-integer": {
			&format.LogicalType{},
			format.Type_INT32,
			"",
		},
		"bitwidth-32-int32-valid": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 32}},
			format.Type_INT32,
			"",
		},
		"bitwidth-32-int64-invalid": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 32}},
			format.Type_INT64,
			"LogicalType INTEGER(bitwidth<=32) can only be used with INT32",
		},
		"bitwidth-7-int32-invalid": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 7}}, format.Type_INT32, "invalid INTEGER bit width 7",
		},
		"bitwidth-33-int64-invalid": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 33}}, format.Type_INT64, "invalid INTEGER bit width 33",
		},
		"bitwidth-48-int64-invalid": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 48}}, format.Type_INT64, "invalid INTEGER bit width 48",
		},
		"bitwidth-64-int64-valid": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 64}},
			format.Type_INT64,
			"",
		},
		"bitwidth-64-int32-invalid": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 64}},
			format.Type_INT32,
			"LogicalType INTEGER(bitwidth=64) can only be used with INT64",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := validateLogicalInteger(tc.lt, &tc.pT)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestValidateLogicalUnknown(t *testing.T) {
	testCases := map[string]struct {
		schema *format.SchemaElement
		errMsg string
	}{
		"int32-optional-valid": {
			&format.SchemaElement{
				Type:           common.ToPtr(format.Type_INT32),
				RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
				LogicalType:    &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
			"",
		},
		"byte_array-invalid": {
			&format.SchemaElement{
				Type:           common.ToPtr(format.Type_BYTE_ARRAY),
				RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
				LogicalType:    &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
			"LogicalType UNKNOWN can only be used with INT32",
		},
		"int64-invalid": {
			&format.SchemaElement{
				Type:           common.ToPtr(format.Type_INT64),
				RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
				LogicalType:    &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
			"LogicalType UNKNOWN can only be used with INT32",
		},
		"required-invalid": {
			&format.SchemaElement{
				Type:           common.ToPtr(format.Type_INT32),
				RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
				LogicalType:    &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
			"LogicalType UNKNOWN requires OPTIONAL repetition type",
		},
		"nil-repetitiontype-invalid": {
			&format.SchemaElement{
				Type:        common.ToPtr(format.Type_INT32),
				LogicalType: &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
			"LogicalType UNKNOWN requires OPTIONAL repetition type",
		},
		"nil_type": {
			&format.SchemaElement{
				Type:           nil,
				RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
				LogicalType:    &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
			"LogicalType UNKNOWN can only be used with INT32",
		},
		"repeated-invalid": {
			&format.SchemaElement{
				Type:           common.ToPtr(format.Type_INT32),
				RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED),
				LogicalType:    &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
			"LogicalType UNKNOWN requires OPTIONAL repetition type",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := validateLogicalType(tc.schema)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestEffectiveAnnotationCompatibility(t *testing.T) {
	require.Error(t, ValidateSchemaElement(nil))
	require.Error(t, ValidateSchemaElement(&format.SchemaElement{LogicalType: format.NewLogicalType()}))
	require.Error(t, ValidateSchemaElement(&format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType(999))}))
	require.Error(t, ValidateSchemaElement(&format.SchemaElement{Type: common.ToPtr(format.Type_INT64), LogicalType: &format.LogicalType{TIMESTAMP: format.NewTimestampType()}}))
	require.NoError(t, ValidateSchemaElement(&format.SchemaElement{LogicalType: &format.LogicalType{MAP: format.NewMapType()}}))

	se := &format.SchemaElement{Type: common.ToPtr(format.Type_INT32), LogicalType: &format.LogicalType{DATE: format.NewDateType()}, ConvertedType: common.ToPtr(format.ConvertedType_UTF8)}
	require.NoError(t, ValidateSchemaElement(se))
	se.LogicalType = &format.LogicalType{LIST: format.NewListType()}
	require.Error(t, ValidateSchemaElement(se))
	se.LogicalType = nil
	se.ConvertedType = common.ToPtr(format.ConvertedType_MAP)
	require.Error(t, ValidateSchemaElement(se))
	se.Type = nil
	require.NoError(t, ValidateSchemaElement(se))
	se.ConvertedType = common.ToPtr(format.ConvertedType_DATE)
	require.Error(t, ValidateSchemaElement(se))
	se.LogicalType = &format.LogicalType{STRING: format.NewStringType()}
	require.Error(t, ValidateSchemaElement(se))
	se.Type = common.ToPtr(format.Type_INT64)
	se.LogicalType = &format.LogicalType{TIME: format.NewTimeType()}
	require.Error(t, ValidateSchemaElement(se))
}
