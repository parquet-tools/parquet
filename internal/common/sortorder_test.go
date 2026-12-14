package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func Test_IsSignedSortOrder(t *testing.T) {
	tests := []struct {
		name string
		pT   *format.Type
		cT   *format.ConvertedType
		logT *format.LogicalType
		want bool
	}{
		{name: "all nil", want: false},
		{name: "boolean", pT: ToPtr(format.Type_BOOLEAN), want: true},
		{name: "int32", pT: ToPtr(format.Type_INT32), want: true},
		{name: "int64", pT: ToPtr(format.Type_INT64), want: true},
		{name: "float", pT: ToPtr(format.Type_FLOAT), want: true},
		{name: "double", pT: ToPtr(format.Type_DOUBLE), want: true},
		{name: "byte_array", pT: ToPtr(format.Type_BYTE_ARRAY), want: false},
		{name: "fixed_len_byte_array", pT: ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), want: false},
		{name: "int96", pT: ToPtr(format.Type_INT96), want: false},

		// Converted types.
		{name: "utf8", pT: ToPtr(format.Type_BYTE_ARRAY), cT: ToPtr(format.ConvertedType_UTF8), want: false},
		{name: "enum", pT: ToPtr(format.Type_BYTE_ARRAY), cT: ToPtr(format.ConvertedType_ENUM), want: false},
		{name: "json", pT: ToPtr(format.Type_BYTE_ARRAY), cT: ToPtr(format.ConvertedType_JSON), want: false},
		{name: "bson", pT: ToPtr(format.Type_BYTE_ARRAY), cT: ToPtr(format.ConvertedType_BSON), want: false},
		{name: "interval", pT: ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), cT: ToPtr(format.ConvertedType_INTERVAL), want: false},
		{name: "uint_8", pT: ToPtr(format.Type_INT32), cT: ToPtr(format.ConvertedType_UINT_8), want: false},
		{name: "uint_16", pT: ToPtr(format.Type_INT32), cT: ToPtr(format.ConvertedType_UINT_16), want: false},
		{name: "uint_32", pT: ToPtr(format.Type_INT32), cT: ToPtr(format.ConvertedType_UINT_32), want: false},
		{name: "uint_64", pT: ToPtr(format.Type_INT64), cT: ToPtr(format.ConvertedType_UINT_64), want: false},
		{name: "int_8", pT: ToPtr(format.Type_INT32), cT: ToPtr(format.ConvertedType_INT_8), want: true},
		{name: "int_64", pT: ToPtr(format.Type_INT64), cT: ToPtr(format.ConvertedType_INT_64), want: true},
		{name: "decimal converted", pT: ToPtr(format.Type_INT32), cT: ToPtr(format.ConvertedType_DECIMAL), want: true},
		{name: "date converted", pT: ToPtr(format.Type_INT32), cT: ToPtr(format.ConvertedType_DATE), want: true},
		{name: "time_millis", pT: ToPtr(format.Type_INT32), cT: ToPtr(format.ConvertedType_TIME_MILLIS), want: true},
		{name: "timestamp_micros", pT: ToPtr(format.Type_INT64), cT: ToPtr(format.ConvertedType_TIMESTAMP_MICROS), want: true},

		// Logical types.
		{name: "string logical", pT: ToPtr(format.Type_BYTE_ARRAY), logT: &format.LogicalType{STRING: format.NewStringType()}, want: false},
		{name: "uuid logical", pT: ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), logT: &format.LogicalType{UUID: format.NewUUIDType()}, want: false},
		{name: "unsigned integer logical", pT: ToPtr(format.Type_INT32), logT: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: false}}, want: false},
		{name: "signed integer logical", pT: ToPtr(format.Type_INT32), logT: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: true}}, want: true},
		{name: "decimal logical", pT: ToPtr(format.Type_INT32), logT: &format.LogicalType{DECIMAL: &format.DecimalType{Scale: 2, Precision: 9}}, want: true},
		{name: "date logical", pT: ToPtr(format.Type_INT32), logT: &format.LogicalType{DATE: format.NewDateType()}, want: true},
		{name: "timestamp logical", pT: ToPtr(format.Type_INT64), logT: &format.LogicalType{TIMESTAMP: &format.TimestampType{}}, want: true},
		{name: "float16 logical", pT: ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), logT: &format.LogicalType{FLOAT16: format.NewFloat16Type()}, want: true},
		{name: "unknown logical", pT: ToPtr(format.Type_INT32), logT: &format.LogicalType{UNKNOWN: format.NewNullType()}, want: false},
		{name: "variant logical", pT: ToPtr(format.Type_BYTE_ARRAY), logT: &format.LogicalType{VARIANT: &format.VariantType{}}, want: false},
		{name: "geometry logical", pT: ToPtr(format.Type_BYTE_ARRAY), logT: &format.LogicalType{GEOMETRY: format.NewGeometryType()}, want: false},
		{name: "geography logical", pT: ToPtr(format.Type_BYTE_ARRAY), logT: &format.LogicalType{GEOGRAPHY: format.NewGeographyType()}, want: false},

		// Converted type takes precedence over logical type, mirroring
		// FindFuncTable, when the two disagree on signedness.
		{
			name: "converted unsigned wins over logical signed",
			pT:   ToPtr(format.Type_INT64),
			cT:   ToPtr(format.ConvertedType_UINT_64),
			logT: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: true}},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, IsSignedSortOrder(tt.pT, tt.cT, tt.logT))
		})
	}
}
