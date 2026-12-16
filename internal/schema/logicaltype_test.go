package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestNewLogicalTypeFromConvertedType(t *testing.T) {
	testCases := map[string]struct {
		schema   format.SchemaElement
		tag      Tag
		expected *format.LogicalType
	}{
		"nil-schema": {format.SchemaElement{}, Tag{}, nil},
		"int8": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_INT_8)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 8, IsSigned: true}},
		},
		"int16": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_INT_16)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 16, IsSigned: true}},
		},
		"int32": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_INT_32)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: true}},
		},
		"int64": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_INT_64)},
			Tag{fieldAttr: fieldAttr{Type: "INT64"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: true}},
		},
		"uint8": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UINT_8)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 8, IsSigned: false}},
		},
		"uint16": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UINT_16)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 16, IsSigned: false}},
		},
		"uint32": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UINT_32)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: false}},
		},
		"uint64": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_UINT_64)},
			Tag{fieldAttr: fieldAttr{Type: "INT64"}},
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: false}},
		},
		"decimal": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL)},
			Tag{fieldAttr: fieldAttr{Type: "INT32", Precision: 10, Scale: 9}},
			&format.LogicalType{DECIMAL: &format.DecimalType{Precision: 10, Scale: 9}},
		},
		"date": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_DATE)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{DATE: &format.DateType{}},
		},
		"time-millis": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_TIME_MILLIS)},
			Tag{fieldAttr: fieldAttr{Type: "INT64", isAdjustedToUTC: true}},
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
		},
		"time-micros-defaults-to-utc": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_TIME_MICROS)},
			Tag{fieldAttr: fieldAttr{Type: "INT64"}},
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
		},
		"time-micros-explicitly-local": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_TIME_MICROS)},
			Tag{fieldAttr: fieldAttr{Type: "INT64", isAdjustedToUTC: false, isAdjustedToUTCSet: true}},
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: false, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
		},
		"timestamp-millis": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_TIMESTAMP_MILLIS)},
			Tag{fieldAttr: fieldAttr{Type: "INT64", isAdjustedToUTC: true}},
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
		},
		"timestamp-micros-defaults-to-utc": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_TIMESTAMP_MICROS)},
			Tag{fieldAttr: fieldAttr{Type: "INT64"}},
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
		},
		"timestamp-micros-explicitly-local": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT64), ConvertedType: common.ToPtr(format.ConvertedType_TIMESTAMP_MICROS)},
			Tag{fieldAttr: fieldAttr{Type: "INT64", isAdjustedToUTC: false, isAdjustedToUTCSet: true}},
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: false, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
		},
		"bson": {
			format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY), ConvertedType: common.ToPtr(format.ConvertedType_BSON)},
			Tag{fieldAttr: fieldAttr{Type: "BYTE_ARRAY"}},
			&format.LogicalType{BSON: &format.BsonType{}},
		},
		"enum": {
			format.SchemaElement{Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_ENUM)},
			Tag{fieldAttr: fieldAttr{Type: "INT32"}},
			&format.LogicalType{ENUM: &format.EnumType{}},
		},
		"json": {
			format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY), ConvertedType: common.ToPtr(format.ConvertedType_JSON)},
			Tag{fieldAttr: fieldAttr{Type: "BYTE_ARRAY"}},
			&format.LogicalType{JSON: &format.JsonType{}},
		},
		"list": {
			format.SchemaElement{Type: nil, ConvertedType: common.ToPtr(format.ConvertedType_LIST)},
			Tag{fieldAttr: fieldAttr{Type: "BYTE_ARRAY"}},
			&format.LogicalType{LIST: &format.ListType{}},
		},
		"map": {
			format.SchemaElement{Type: nil, ConvertedType: common.ToPtr(format.ConvertedType_MAP)},
			Tag{fieldAttr: fieldAttr{Type: "BYTE_ARRAY"}},
			&format.LogicalType{MAP: &format.MapType{}},
		},
		"utf8": {
			format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY), ConvertedType: common.ToPtr(format.ConvertedType_UTF8)},
			Tag{fieldAttr: fieldAttr{Type: "BYTE_ARRAY"}},
			&format.LogicalType{STRING: &format.StringType{}},
		},
		"interval": {
			format.SchemaElement{Type: nil, ConvertedType: common.ToPtr(format.ConvertedType_INTERVAL)},
			Tag{fieldAttr: fieldAttr{}},
			nil,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual := newLogicalTypeFromConvertedType(&tc.schema, &tc.tag)
			require.Equal(t, tc.expected, actual)
		})
	}
}

func TestConvertedTypeFromLogicalType(t *testing.T) {
	testCases := map[string]struct {
		logicalType *format.LogicalType
		expected    *format.ConvertedType
	}{
		"nil": {nil, nil},
		"string": {
			&format.LogicalType{STRING: &format.StringType{}},
			common.ToPtr(format.ConvertedType_UTF8),
		},
		"map": {
			&format.LogicalType{MAP: &format.MapType{}},
			common.ToPtr(format.ConvertedType_MAP),
		},
		"list": {
			&format.LogicalType{LIST: &format.ListType{}},
			common.ToPtr(format.ConvertedType_LIST),
		},
		"enum": {
			&format.LogicalType{ENUM: &format.EnumType{}},
			common.ToPtr(format.ConvertedType_ENUM),
		},
		"decimal": {
			&format.LogicalType{DECIMAL: &format.DecimalType{Precision: 10, Scale: 2}},
			common.ToPtr(format.ConvertedType_DECIMAL),
		},
		"date": {
			&format.LogicalType{DATE: &format.DateType{}},
			common.ToPtr(format.ConvertedType_DATE),
		},
		"time-millis": {
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
			common.ToPtr(format.ConvertedType_TIME_MILLIS),
		},
		"time-micros": {
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
			common.ToPtr(format.ConvertedType_TIME_MICROS),
		},
		"time-nanos": {
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{NANOS: format.NewNanoSeconds()}}},
			nil, // NANOS has no corresponding ConvertedType
		},
		"time-nil-unit": {
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true}},
			nil,
		},
		"timestamp-millis": {
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
			common.ToPtr(format.ConvertedType_TIMESTAMP_MILLIS),
		},
		"timestamp-micros": {
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
			common.ToPtr(format.ConvertedType_TIMESTAMP_MICROS),
		},
		"timestamp-nanos": {
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{NANOS: format.NewNanoSeconds()}}},
			nil, // NANOS has no corresponding ConvertedType
		},
		"timestamp-nil-unit": {
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true}},
			nil,
		},
		"timestamp-millis-local": {
			&format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: false, Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
			common.ToPtr(format.ConvertedType_TIMESTAMP_MILLIS), // the spec requires the legacy annotation on local timestamps too
		},
		"time-micros-local": {
			&format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: false, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}},
			common.ToPtr(format.ConvertedType_TIME_MICROS), // the spec requires the legacy annotation on local times too
		},
		"int8": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 8, IsSigned: true}},
			common.ToPtr(format.ConvertedType_INT_8),
		},
		"int16": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 16, IsSigned: true}},
			common.ToPtr(format.ConvertedType_INT_16),
		},
		"int32": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: true}},
			common.ToPtr(format.ConvertedType_INT_32),
		},
		"int64": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: true}},
			common.ToPtr(format.ConvertedType_INT_64),
		},
		"uint8": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 8, IsSigned: false}},
			common.ToPtr(format.ConvertedType_UINT_8),
		},
		"uint16": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 16, IsSigned: false}},
			common.ToPtr(format.ConvertedType_UINT_16),
		},
		"uint32": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: false}},
			common.ToPtr(format.ConvertedType_UINT_32),
		},
		"uint64": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: false}},
			common.ToPtr(format.ConvertedType_UINT_64),
		},
		"integer-invalid-bitwidth": {
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 4, IsSigned: true}},
			nil,
		},
		"json": {
			&format.LogicalType{JSON: &format.JsonType{}},
			common.ToPtr(format.ConvertedType_JSON),
		},
		"bson": {
			&format.LogicalType{BSON: &format.BsonType{}},
			common.ToPtr(format.ConvertedType_BSON),
		},
		"uuid": {
			&format.LogicalType{UUID: &format.UUIDType{}},
			nil, // UUID has no corresponding ConvertedType
		},
		"float16": {
			&format.LogicalType{FLOAT16: &format.Float16Type{}},
			nil, // FLOAT16 has no corresponding ConvertedType
		},
		"variant": {
			&format.LogicalType{VARIANT: &format.VariantType{}},
			nil, // VARIANT has no corresponding ConvertedType
		},
		"geometry": {
			&format.LogicalType{GEOMETRY: &format.GeometryType{}},
			nil, // GEOMETRY has no corresponding ConvertedType
		},
		"geography": {
			&format.LogicalType{GEOGRAPHY: &format.GeographyType{}},
			nil, // GEOGRAPHY has no corresponding ConvertedType
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual := convertedTypeFromLogicalType(tc.logicalType)
			require.Equal(t, tc.expected, actual)
		})
	}
}

func TestGetLogicalTypeFromTag(t *testing.T) {
	tests := []struct {
		name     string
		tag      *Tag
		hasType  bool
		validate func(t *testing.T, lt *format.LogicalType)
	}{
		{
			name:    "nil_logicaltype_fields",
			tag:     &Tag{},
			hasType: false,
		},
		{
			name: "empty_logicaltype_fields",
			tag: &Tag{
				fieldAttr: fieldAttr{
					logicalTypeFields: map[string]string{},
				},
			},
			hasType: false,
		},
		{
			name: "variant_logicaltype",
			tag: &Tag{
				fieldAttr: fieldAttr{
					logicalTypeFields: map[string]string{
						"logicaltype": "VARIANT",
					},
				},
			},
			hasType: true,
			validate: func(t *testing.T, lt *format.LogicalType) {
				require.True(t, lt.IsSetVARIANT())
			},
		},
		{
			name: "variant_with_specification_version",
			tag: &Tag{
				fieldAttr: fieldAttr{
					logicalTypeFields: map[string]string{
						"logicaltype":                       "VARIANT",
						"logicaltype.specification_version": "1",
					},
				},
			},
			hasType: true,
			validate: func(t *testing.T, lt *format.LogicalType) {
				require.True(t, lt.IsSetVARIANT())
				require.Equal(t, int8(1), lt.GetVARIANT().GetSpecificationVersion())
			},
		},
		{
			name: "string_logicaltype",
			tag: &Tag{
				fieldAttr: fieldAttr{
					logicalTypeFields: map[string]string{
						"logicaltype": "STRING",
					},
				},
			},
			hasType: true,
			validate: func(t *testing.T, lt *format.LogicalType) {
				require.True(t, lt.IsSetSTRING())
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result, err := GetLogicalTypeFromTag(tc.tag)
			require.NoError(t, err)
			if tc.hasType {
				require.NotNil(t, result)
				if tc.validate != nil {
					tc.validate(t, result)
				}
			} else {
				require.Nil(t, result)
			}
		})
	}
}

func TestPrepareForWrite(t *testing.T) {
	legacy := &format.SchemaElement{ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL), Precision: common.ToPtr(int32(9)), Scale: common.ToPtr(int32(2))}
	modern := &format.SchemaElement{LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{Precision: 10, Scale: 3}}}
	uuid := &format.SchemaElement{LogicalType: &format.LogicalType{UUID: format.NewUUIDType()}, ConvertedType: common.ToPtr(format.ConvertedType_UTF8)}
	sh := SchemaHandler{SchemaElements: []*format.SchemaElement{legacy, modern, uuid}}
	sh.PrepareForWrite()
	require.Equal(t, &format.DecimalType{Precision: 9, Scale: 2}, sh.SchemaElements[0].LogicalType.DECIMAL)
	require.Equal(t, format.ConvertedType_DECIMAL, sh.SchemaElements[1].GetConvertedType())
	require.Equal(t, int32(10), sh.SchemaElements[1].GetPrecision())
	require.Equal(t, int32(3), sh.SchemaElements[1].GetScale())
	require.Nil(t, sh.SchemaElements[2].ConvertedType)
	require.Nil(t, legacy.LogicalType)
	require.Nil(t, modern.ConvertedType)
	require.NotNil(t, uuid.ConvertedType)
}
