package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestFindFuncTable(t *testing.T) {
	testCases := map[string]struct {
		pT       *format.Type
		cT       *format.ConvertedType
		lT       *format.LogicalType
		expected FuncTable
	}{
		"BOOLEAN-nil-nil":                   {ToPtr(format.Type_BOOLEAN), nil, nil, boolFuncTable{}},
		"INT32-nil-nil":                     {ToPtr(format.Type_INT32), nil, nil, int32FuncTable{}},
		"INT64-nil-nil":                     {ToPtr(format.Type_INT64), nil, nil, int64FuncTable{}},
		"INT96-nil-nil":                     {ToPtr(format.Type_INT96), nil, nil, int96FuncTable{}},
		"FLOAT-nil-nil":                     {ToPtr(format.Type_FLOAT), nil, nil, float32FuncTable{}},
		"DOUBLE-nil-nil":                    {ToPtr(format.Type_DOUBLE), nil, nil, float64FuncTable{}},
		"BYTE_ARRAY-nil-nil":                {ToPtr(format.Type_BYTE_ARRAY), nil, nil, stringFuncTable{}},
		"FIXED_LEN_BYTE_ARRAY-nil-nil":      {ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), nil, nil, stringFuncTable{}},
		"BYTE_ARRAY-UTF8-nil":               {ToPtr(format.Type_BYTE_ARRAY), ToPtr(format.ConvertedType_UTF8), nil, stringFuncTable{}},
		"BYTE_ARRAY-BSON-nil":               {ToPtr(format.Type_BYTE_ARRAY), ToPtr(format.ConvertedType_BSON), nil, stringFuncTable{}},
		"BYTE_ARRAY-JSON-nil":               {ToPtr(format.Type_BYTE_ARRAY), ToPtr(format.ConvertedType_JSON), nil, stringFuncTable{}},
		"logical enum overrides decimal":    {ToPtr(format.Type_BYTE_ARRAY), ToPtr(format.ConvertedType_DECIMAL), &format.LogicalType{ENUM: format.NewEnumType()}, stringFuncTable{}},
		"BYTE_ARRAY-ENUM-nil":               {ToPtr(format.Type_BYTE_ARRAY), ToPtr(format.ConvertedType_ENUM), nil, stringFuncTable{}},
		"INT32-INT_8-nil":                   {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_INT_8), nil, int32FuncTable{}},
		"INT32-INT_16-nil":                  {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_INT_16), nil, int32FuncTable{}},
		"INT32-INT_32-nil":                  {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_INT_32), nil, int32FuncTable{}},
		"INT64-INT_64-nil":                  {ToPtr(format.Type_INT64), ToPtr(format.ConvertedType_INT_64), nil, int64FuncTable{}},
		"INT32-UINT_8-nil":                  {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_UINT_8), nil, uint32FuncTable{}},
		"INT32-UINT_16-nil":                 {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_UINT_16), nil, uint32FuncTable{}},
		"INT32-UINT_32-nil":                 {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_UINT_32), nil, uint32FuncTable{}},
		"INT64-UINT_64-nil":                 {ToPtr(format.Type_INT64), ToPtr(format.ConvertedType_UINT_64), nil, uint64FuncTable{}},
		"INT32-DATE-nil":                    {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_DATE), nil, int32FuncTable{}},
		"INT64-TIME_MILLIS-nil":             {ToPtr(format.Type_INT64), ToPtr(format.ConvertedType_TIME_MILLIS), nil, int32FuncTable{}},
		"INT64-TIME_MICROS-nil":             {ToPtr(format.Type_INT64), ToPtr(format.ConvertedType_TIME_MICROS), nil, int64FuncTable{}},
		"FIXED_LEN_BYTE_ARRAY-INTERVAL-nil": {ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), ToPtr(format.ConvertedType_INTERVAL), nil, intervalFuncTable{}},
		"BYTE_ARRAY-DECIMAL-nil":            {ToPtr(format.Type_BYTE_ARRAY), ToPtr(format.ConvertedType_DECIMAL), nil, decimalStringFuncTable{}},
		"FIXED_LEN_BYTE_ARRAY-DECIMAL-nil":  {ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), ToPtr(format.ConvertedType_DECIMAL), nil, decimalStringFuncTable{}},
		"INT32-DECIMAL-nil":                 {ToPtr(format.Type_INT32), ToPtr(format.ConvertedType_DECIMAL), nil, int32FuncTable{}},
		"INT64-DECIMAL-nil":                 {ToPtr(format.Type_INT64), ToPtr(format.ConvertedType_DECIMAL), nil, int64FuncTable{}},
		"INT32-nil-TIME":                    {ToPtr(format.Type_INT32), nil, &format.LogicalType{TIME: &format.TimeType{}}, int32FuncTable{}},
		"INT64-nil-TIMESTAMP":               {ToPtr(format.Type_INT64), nil, &format.LogicalType{TIME: &format.TimeType{}}, int64FuncTable{}},
		"INT64-nil-DATE":                    {ToPtr(format.Type_INT64), nil, &format.LogicalType{DATE: &format.DateType{}}, int32FuncTable{}},
		"INT32-nil-INTEGER-signed":          {ToPtr(format.Type_INT32), nil, &format.LogicalType{INTEGER: &format.IntType{IsSigned: true}}, int32FuncTable{}},
		"INT64-nil-INTEGER-signed":          {ToPtr(format.Type_INT64), nil, &format.LogicalType{INTEGER: &format.IntType{IsSigned: true}}, int64FuncTable{}},
		"INT32-nil-INTEGER-unsigned":        {ToPtr(format.Type_INT32), nil, &format.LogicalType{INTEGER: &format.IntType{}}, uint32FuncTable{}},
		"INT64-nil-INTEGER-unsigned":        {ToPtr(format.Type_INT64), nil, &format.LogicalType{INTEGER: &format.IntType{}}, uint64FuncTable{}},
		"BYTE_ARRAY-nil-DECIMAL":            {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{DECIMAL: &format.DecimalType{}}, decimalStringFuncTable{}},
		"FIXED_LEN_BYTE_ARRAY-nil-DECIMAL":  {ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), nil, &format.LogicalType{DECIMAL: &format.DecimalType{}}, decimalStringFuncTable{}},
		"INT32-nil-DECIMAL":                 {ToPtr(format.Type_INT32), nil, &format.LogicalType{DECIMAL: &format.DecimalType{}}, int32FuncTable{}},
		"INT64-nil-DECIMAL":                 {ToPtr(format.Type_INT64), nil, &format.LogicalType{DECIMAL: &format.DecimalType{}}, int64FuncTable{}},
		"BYTE_ARRAY-nil-BSON":               {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{BSON: &format.BsonType{}}, stringFuncTable{}},
		"BYTE_ARRAY-nil-JSON":               {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{JSON: &format.JsonType{}}, stringFuncTable{}},
		"BYTE_ARRAY-nil-STRING":             {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{STRING: &format.StringType{}}, stringFuncTable{}},
		"BYTE_ARRAY-nil-UUID":               {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{UUID: &format.UUIDType{}}, stringFuncTable{}},
		// FLOAT16 logical type on FIXED_LEN_BYTE_ARRAY should use numeric ordering (float16FuncTable)
		"FIXED_LEN_BYTE_ARRAY-nil-FLOAT16": {
			ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), nil, &format.LogicalType{FLOAT16: &format.Float16Type{}}, float16FuncTable{},
		},
		// Treat VARIANT/GEOMETRY/GEOGRAPHY as binary
		"BYTE_ARRAY-nil-VARIANT":   {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{VARIANT: &format.VariantType{}}, stringFuncTable{}},
		"BYTE_ARRAY-nil-GEOMETRY":  {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{GEOMETRY: &format.GeometryType{}}, stringFuncTable{}},
		"BYTE_ARRAY-nil-GEOGRAPHY": {ToPtr(format.Type_BYTE_ARRAY), nil, &format.LogicalType{GEOGRAPHY: &format.GeographyType{}}, stringFuncTable{}},
		// UNKNOWN logical type falls back to the physical type's func table
		"INT32-nil-UNKNOWN": {ToPtr(format.Type_INT32), nil, &format.LogicalType{UNKNOWN: format.NewNullType()}, int32FuncTable{}},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual, err := FindFuncTable(tc.pT, tc.cT, tc.lT)
			require.NoError(t, err)
			require.Equal(t, tc.expected, actual)
		})
	}

	t.Run("bad", func(t *testing.T) {
		_, err := FindFuncTable(nil, nil, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "all types are nil")
		_, err = FindFuncTable(nil, nil, &format.LogicalType{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "find func table for given types")
		// TIME/TIMESTAMP with nil physical type must propagate error, not silently return nil table
		_, err = FindFuncTable(nil, nil, &format.LogicalType{TIME: &format.TimeType{}})
		require.Error(t, err)
		_, err = FindFuncTable(nil, nil, &format.LogicalType{TIMESTAMP: &format.TimestampType{}})
		require.Error(t, err)
		// INTEGER(signed) with nil physical type must propagate error
		_, err = FindFuncTable(nil, nil, &format.LogicalType{INTEGER: &format.IntType{IsSigned: true}})
		require.Error(t, err)
	})
}

func TestLogicalOrder(t *testing.T) {
	for _, tc := range []struct {
		name      string
		logical   *format.LogicalType
		converted format.ConvertedType
		signed    bool
	}{
		{"signed", &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: true}}, format.ConvertedType_UINT_32, true},
		{"unsigned", &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32}}, format.ConvertedType_INT_32, false},
		{"legacy", nil, format.ConvertedType_UINT_32, false},
		{"unknown", &format.LogicalType{UNKNOWN: format.NewNullType()}, format.ConvertedType_UINT_32, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pt := format.Type_INT32
			table, err := FindFuncTable(&pt, &tc.converted, tc.logical)
			require.NoError(t, err)
			require.Equal(t, tc.signed, table.LessThan(int32(-1), int32(0)))
		})
	}
}
