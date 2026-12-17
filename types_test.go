package parquet_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

func TestBinaryOutputs(t *testing.T) {
	ts := time.Unix(123, 456).UTC()
	raw := parquet.TimeToINT96(ts)
	require.IsType(t, []byte{}, raw)
	got, err := parquet.DecodeINT96(raw)
	require.NoError(t, err)
	require.Equal(t, ts, got)
	require.Equal(t, []byte{0, 60}, parquet.Float32ToFloat16(1))
	pt := format.Type_BYTE_ARRAY
	v, err := parquet.StrToParquetType("YWJj", &pt, nil, 0, 0)
	require.NoError(t, err)
	require.Equal(t, []byte("abc"), v)
}

func TestBinaryConversions(t *testing.T) {
	pt := format.Type_BYTE_ARRAY
	utf8 := format.ConvertedType_UTF8
	text := &format.LogicalType{STRING: format.NewStringType()}
	enum := &format.LogicalType{ENUM: format.NewEnumType()}
	for _, tc := range []struct {
		name      string
		converted *format.ConvertedType
		logical   *format.LogicalType
		want      any
	}{
		{"binary", nil, nil, []byte("abc")},
		{"legacy UTF8", &utf8, nil, "abc"},
		{"STRING", nil, text, "abc"},
		{"ENUM", nil, enum, "abc"},
		{"converted ENUM", format.ConvertedTypePtr(format.ConvertedType_ENUM), nil, "abc"},
		{"JSON", nil, &format.LogicalType{JSON: format.NewJsonType()}, "abc"},
		{"converted JSON", format.ConvertedTypePtr(format.ConvertedType_JSON), nil, "abc"},
		{"logical overrides legacy", &utf8, &format.LogicalType{BSON: format.NewBsonType()}, []byte("abc")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := parquet.InterfaceToParquetTypeWithLogical([]byte("abc"), &pt, tc.converted, tc.logical)
			require.NoError(t, err)
			require.Equal(t, tc.want, v)
		})
	}
	fixed := format.Type_FIXED_LEN_BYTE_ARRAY
	v, err := parquet.InterfaceToParquetType("abc", &fixed)
	require.NoError(t, err)
	require.Equal(t, []byte("abc"), v)
	raw, err := parquet.ParseFloat16String("1")
	require.NoError(t, err)
	require.Equal(t, []byte{0, 60}, raw)
	v, err = parquet.StrToParquetTypeWithLogical("1", &fixed, nil, &format.LogicalType{FLOAT16: format.NewFloat16Type()}, 2, 0)
	require.NoError(t, err)
	require.Equal(t, raw, v)
	interval, err := parquet.ParseIntervalString("1 day")
	require.NoError(t, err)
	intervalText, err := parquet.FormatInterval(interval)
	require.NoError(t, err)
	require.Equal(t, "1 day", intervalText)
	ts, err := parquet.ParseINT96String("2000-01-01T00:00:00Z")
	require.NoError(t, err)
	got, err := parquet.INT96ToTime(ts)
	require.NoError(t, err)
	require.Equal(t, 2000, got.Year())
}

func TestFixedWidthAPI(t *testing.T) {
	var scale int32 = 2
	integerText, err := parquet.DECIMAL_INT_ToString(123, 3, scale)
	require.NoError(t, err)
	require.Equal(t, "1.23", integerText)
	binaryText, err := parquet.DECIMAL_BYTE_ARRAY_ToString([]byte{123}, 3, scale)
	require.NoError(t, err)
	require.Equal(t, "1.23", binaryText)
	decimalNumber, err := parquet.ConvertDecimalValue(int32(123), format.TypePtr(format.Type_INT32), 3, scale)
	require.NoError(t, err)
	require.Equal(t, json.Number("1.23"), decimalNumber)
	integerBytes, err := parquet.StrIntToBinary("123", "BigEndian", scale, true)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 123}, integerBytes)
	decimalText, err := parquet.FormatDecimalBytes([]byte{123}, 3, scale)
	require.NoError(t, err)
	require.Equal(t, "1.23", decimalText)
	_, ids := parquet.EncodeVariantMetadataSorted([]string{"b", "a"})
	require.Equal(t, map[string]uint32{"a": 0, "b": 1}, ids)
	for _, id := range []uint32{0, 255, 256, 65535, 65536, 0xffffffff} {
		b, err := parquet.EncodeVariantObject([]uint32{id}, [][]byte{parquet.EncodeVariantNull()})
		require.NoError(t, err)
		require.NotEmpty(t, b)
		if id == 0xffffffff {
			require.Equal(t, []byte{255, 255, 255, 255}, b[2:6])
		}
	}
}
