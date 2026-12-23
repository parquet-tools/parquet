package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestNewLogicalTypeFromFieldsMap(t *testing.T) {
	v1 := int8(1)
	crs := "OGC:CRS84"
	testCases := map[string]struct {
		fields   map[string]string
		expected format.LogicalType
		errMsg   string
	}{
		"missing-logicaltype": {map[string]string{}, format.LogicalType{}, "missing logicaltype"},
		"string": {
			map[string]string{"logicaltype": "STRING"},
			format.LogicalType{STRING: &format.StringType{}},
			"",
		},
		"list": {
			map[string]string{"logicaltype": "LIST"},
			format.LogicalType{LIST: &format.ListType{}},
			"",
		},
		"map": {
			map[string]string{"logicaltype": "MAP"},
			format.LogicalType{MAP: &format.MapType{}},
			"",
		},
		"enum": {
			map[string]string{"logicaltype": "ENUM"},
			format.LogicalType{ENUM: &format.EnumType{}},
			"",
		},
		"date": {
			map[string]string{"logicaltype": "DATE"},
			format.LogicalType{DATE: &format.DateType{}},
			"",
		},
		"json": {
			map[string]string{"logicaltype": "JSON"},
			format.LogicalType{JSON: &format.JsonType{}},
			"",
		},
		"bson": {
			map[string]string{"logicaltype": "BSON"},
			format.LogicalType{BSON: &format.BsonType{}},
			"",
		},
		"uuid": {
			map[string]string{"logicaltype": "UUID"},
			format.LogicalType{UUID: &format.UUIDType{}},
			"",
		},
		"decimal-bad-precision": {
			map[string]string{"logicaltype": "DECIMAL"},
			format.LogicalType{DECIMAL: &format.DecimalType{}},
			"parse logicaltype.precision value",
		},
		"decimal-bad-scale": {
			map[string]string{"logicaltype": "DECIMAL", "logicaltype.precision": "10"},
			format.LogicalType{DECIMAL: &format.DecimalType{}},
			"parse logicaltype.scale value",
		},
		"decimal-good": {
			map[string]string{"logicaltype": "DECIMAL", "logicaltype.precision": "10", "logicaltype.scale": "2"},
			format.LogicalType{DECIMAL: &format.DecimalType{Precision: 10, Scale: 2}},
			"",
		},
		"time-bad-adjustutc": {
			map[string]string{"logicaltype": "TIME"},
			format.LogicalType{TIME: &format.TimeType{}},
			"parse logicaltype.isadjustedtoutc as bool",
		},
		"time-bad-unit": {
			map[string]string{"logicaltype": "TIME", "logicaltype.isadjustedtoutc": "true"},
			format.LogicalType{TIME: &format.TimeType{}},
			"logicaltype time error, unknown unit:",
		},
		"time-good": {
			map[string]string{"logicaltype": "TIME", "logicaltype.isadjustedtoutc": "true", "logicaltype.unit": "MILLIS"},
			format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
			"",
		},
		"timestamp-bad-adjustutc": {
			map[string]string{"logicaltype": "TIMESTAMP"},
			format.LogicalType{TIME: &format.TimeType{}},
			"parse logicaltype.isadjustedtoutc as bool",
		},
		"timestamp-bad-unit": {
			map[string]string{"logicaltype": "TIMESTAMP", "logicaltype.isadjustedtoutc": "true"},
			format.LogicalType{TIME: &format.TimeType{}},
			"logicaltype time error, unknown unit:",
		},
		"timestamp-good": {
			map[string]string{"logicaltype": "TIMESTAMP", "logicaltype.isadjustedtoutc": "true", "logicaltype.unit": "MILLIS"},
			format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}},
			"",
		},
		"integer-bad-bitwidth": {
			map[string]string{"logicaltype": "INTEGER"},
			format.LogicalType{INTEGER: &format.IntType{}},
			"parse logicaltype.bitwidth as int32",
		},
		"integer-invalid-bitwidth": {
			map[string]string{"logicaltype": "INTEGER", "logicaltype.bitwidth": "24", "logicaltype.issigned": "true"},
			format.LogicalType{INTEGER: &format.IntType{}},
			"invalid INTEGER bit width 24",
		},
		"integer-bad-signed": {
			map[string]string{"logicaltype": "INTEGER", "logicaltype.bitwidth": "64"},
			format.LogicalType{INTEGER: &format.IntType{}},
			"parse logicaltype.issigned as boolean:",
		},
		"integer-good": {
			map[string]string{"logicaltype": "INTEGER", "logicaltype.bitwidth": "64", "logicaltype.issigned": "true"},
			format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: true}},
			"",
		},
		"bad-logicaltype": {
			map[string]string{"logicaltype": "foobar"},
			format.LogicalType{STRING: &format.StringType{}},
			"unknown logicaltype:",
		},
		// Newly added logical types
		"float16": {
			map[string]string{"logicaltype": "FLOAT16"},
			format.LogicalType{FLOAT16: &format.Float16Type{}},
			"",
		},
		"variant-with-version": {
			map[string]string{"logicaltype": "VARIANT", "logicaltype.specification_version": "1"},
			format.LogicalType{VARIANT: &format.VariantType{SpecificationVersion: &v1}},
			"",
		},
		"geometry-with-crs": {
			map[string]string{"logicaltype": "GEOMETRY", "logicaltype.crs": "OGC:CRS84"},
			format.LogicalType{GEOMETRY: &format.GeometryType{CRS: &crs}},
			"",
		},
		"geography-with-crs-and-algo": {
			map[string]string{"logicaltype": "GEOGRAPHY", "logicaltype.crs": "OGC:CRS84", "logicaltype.algorithm": "VINCENTY"},
			format.LogicalType{GEOGRAPHY: &format.GeographyType{CRS: &crs, Algorithm: format.EdgeInterpolationAlgorithmPtr(format.EdgeInterpolationAlgorithm_VINCENTY)}},
			"",
		},
		"geography-bad-algo": {
			map[string]string{"logicaltype": "GEOGRAPHY", "logicaltype.algorithm": "UNKNOWN"},
			format.LogicalType{GEOGRAPHY: &format.GeographyType{}},
			"logicaltype geography error, unknown algorithm:",
		},
		"unknown": {
			map[string]string{"logicaltype": "UNKNOWN"},
			format.LogicalType{UNKNOWN: &format.NullType{}},
			"",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual, err := newLogicalTypeFromFieldsMap(tc.fields)
			if tc.errMsg == "" {
				require.NoError(t, err)
				require.Equal(t, tc.expected, *actual)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestNewTimeUnitFromString(t *testing.T) {
	testCases := map[string]struct {
		unit     string
		expected format.TimeUnit
		errMsg   string
	}{
		"MILLIS": {"MILLIS", format.TimeUnit{MILLIS: format.NewMilliSeconds()}, ""},
		"MICROS": {"MICROS", format.TimeUnit{MICROS: format.NewMicroSeconds()}, ""},
		"NANOS":  {"NANOS", format.TimeUnit{NANOS: format.NewNanoSeconds()}, ""},
		"foobar": {"foobar", format.TimeUnit{}, "logicaltype time error, unknown unit:"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual, err := newTimeUnitFromString(tc.unit)
			if tc.errMsg == "" {
				require.NoError(t, err)
				require.Equal(t, tc.expected, *actual)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestNewEdgeInterpolationAlgorithmFromString(t *testing.T) {
	tests := []struct {
		in     string
		want   format.EdgeInterpolationAlgorithm
		errStr string
	}{
		{"SPHERICAL", format.EdgeInterpolationAlgorithm_SPHERICAL, ""},
		{"VINCENTY", format.EdgeInterpolationAlgorithm_VINCENTY, ""},
		{"THOMAS", format.EdgeInterpolationAlgorithm_THOMAS, ""},
		{"ANDOYER", format.EdgeInterpolationAlgorithm_ANDOYER, ""},
		{"KARNEY", format.EdgeInterpolationAlgorithm_KARNEY, ""},
		{"", 0, ""},
		{"bad", 0, "unknown algorithm:"},
	}
	for _, tc := range tests {
		got, err := newEdgeInterpolationAlgorithmFromString(tc.in)
		if tc.errStr == "" {
			require.NoError(t, err)
			if tc.in == "" {
				require.Nil(t, got)
			} else {
				require.NotNil(t, got)
				require.Equal(t, tc.want, *got)
			}
		} else {
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errStr)
		}
	}
}
