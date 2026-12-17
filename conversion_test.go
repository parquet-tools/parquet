package parquet_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

func TestCheckedConversions(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"interval", func() error { _, err := parquet.FormatInterval([]byte{0}); return err }},
		{"legacy interval", func() error { _, err := parquet.IntervalToString(nil); return err }},
		{"float16", func() error { _, err := parquet.ConvertFloat16LogicalValue([]byte{1}); return err }},
		{"uuid", func() error { _, err := parquet.ConvertUUIDValue("bad"); return err }},
		{"bson", func() error { _, err := parquet.ConvertBSONLogicalValue([]byte{1}); return err }},
		{"geometry", func() error { _, err := parquet.ConvertGeometryLogicalValue(1, nil, nil); return err }},
		{"geography", func() error { _, err := parquet.ConvertGeographyLogicalValue(1, nil, nil); return err }},
		{"wkb", func() error { _, err := parquet.WKBGeometryType(nil); return err }},
		{"date", func() error { _, err := parquet.ConvertDateLogicalValue("bad"); return err }},
		{"time", func() error { _, err := parquet.ConvertTimeLogicalValue(int32(1), nil); return err }},
		{"timestamp", func() error { _, err := parquet.ConvertTimestampValue(int64(1), format.ConvertedType_DATE); return err }},
		{"integer", func() error {
			_, err := parquet.ConvertIntegerLogicalValue(int32(256), format.TypePtr(format.Type_INT32), &format.IntType{BitWidth: 8})
			return err
		}},
		{"integer type", func() error { _, err := parquet.ConvertIntegerLogicalValue(int32(0), nil, nil); return err }},
		{"decimal", func() error { _, err := parquet.ConvertDecimalValue(int32(1), nil, 1, 0); return err }},
		{"bad decimal", func() error {
			_, err := parquet.ConvertDecimalValue(false, format.TypePtr(format.Type_INT32), 1, 0)
			return err
		}},
		{"scale", func() error { _, err := parquet.DECIMAL_INT_ToString(1, 2, 3); return err }},
		{"empty", func() error { _, err := parquet.DECIMAL_BYTE_ARRAY_ToString(nil, 1, 0); return err }},
		{"variant", func() error { _, err := parquet.EncodeVariantObject(nil, [][]byte{{0}}); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Error(t, tc.run()) })
	}
	f, err := parquet.ConvertFloat16LogicalValue([]byte{0, 60})
	require.NoError(t, err)
	require.Equal(t, float32(1), f)
	kind, err := parquet.WKBGeometryType([]byte{1, 1, 0, 0, 0})
	require.NoError(t, err)
	require.Equal(t, int32(1), kind)
	d, err := parquet.DECIMAL_INT_ToString(123, 3, 2)
	require.NoError(t, err)
	require.Equal(t, "1.23", d)
	d, err = parquet.DECIMAL_BYTE_ARRAY_ToString([]byte{123}, 3, 2)
	require.NoError(t, err)
	require.Equal(t, "1.23", d)
	v, err := parquet.ConvertDecimalValue(int32(123), format.TypePtr(format.Type_INT32), 3, 2)
	require.NoError(t, err)
	require.Equal(t, "1.23", fmt.Sprint(v))
	for _, v := range []any{nil, int32(1)} {
		_, err = parquet.ConvertDateLogicalValue(v)
		require.NoError(t, err)
	}
	_, err = parquet.ConvertTimeLogicalValue(int32(1), &format.TimeType{Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}})
	require.NoError(t, err)
	_, err = parquet.ConvertTimestampValue(int64(1), format.ConvertedType_TIMESTAMP_MICROS)
	require.NoError(t, err)
}

func TestCheckedBinaryInteger(t *testing.T) {
	for _, tc := range []struct {
		num, order string
		length     int32
		signed     bool
		want       []byte
	}{
		{"-128", "BigEndian", 1, true, []byte{128}},
		{"128", "LittleEndian", 2, true, []byte{128, 0}},
		{"255", "LittleEndian", 1, false, []byte{255}},
		{"x", "BigEndian", 0, true, nil},
		{"1", "bad", 0, true, nil},
		{"1", "BigEndian", -1, true, nil},
		{"-1", "BigEndian", 1, false, nil},
		{"256", "BigEndian", 1, false, nil},
		{"128", "BigEndian", 1, true, nil},
		{"-129", "BigEndian", 1, true, nil},
	} {
		b, err := parquet.StrIntToBinary(tc.num, tc.order, tc.length, tc.signed)
		if tc.want == nil {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.want, b)
	}
}

func TestCheckedPhysicalType(t *testing.T) {
	_, err := parquet.ParquetTypeToGoReflectType(nil, nil)
	require.ErrorIs(t, err, parquet.ErrInvalidSchemaElement)
	_, err = parquet.ParquetTypeToGoReflectType(format.TypePtr(format.Type_BOOLEAN), nil)
	require.NoError(t, err)
}

func TestPhysicalValueChecks(t *testing.T) {
	for _, tc := range []struct {
		pt       format.Type
		width    int8
		value    any
		expected error
	}{
		{format.Type_INT32, 64, int32(1), parquet.ErrInvalidSchemaElement},
		{format.Type_INT64, 32, int64(1), parquet.ErrInvalidSchemaElement},
		{format.Type_INT64, 7, int64(1), parquet.ErrInvalidSchemaElement},
		{format.Type_INT64, 64, "bad", parquet.ErrUnrenderable},
		{format.Type_INT64, 64, int64(1), nil},
	} {
		_, err := parquet.ConvertIntegerLogicalValue(tc.value, &tc.pt, &format.IntType{BitWidth: tc.width})
		require.ErrorIs(t, err, tc.expected)
	}
	_, err := parquet.ConvertTimeLogicalValue(int64(1), &format.TimeType{Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}})
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	_, err = parquet.ConvertTimestampValue("bad", format.ConvertedType_TIMESTAMP_MILLIS)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	_, err = parquet.FormatDecimalBytes([]byte{1}, 2, -1)
	require.ErrorIs(t, err, parquet.ErrInvalidSchemaElement)
	pt := format.Type_INT32
	_, err = parquet.ConvertDecimalValue(nil, &pt, 1, 0)
	require.NoError(t, err)
	_, err = parquet.ConvertDecimalValue(int32(1), &pt, 1, 2)
	require.ErrorIs(t, err, parquet.ErrInvalidSchemaElement)
	_, err = parquet.ConvertDecimalValue(json.Number("3"), &pt, 1, 0)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	for _, val := range []any{[]byte{}, ""} {
		_, err = parquet.ConvertDecimalValue(val, format.TypePtr(format.Type_BYTE_ARRAY), 1, 0)
		require.ErrorIs(t, err, parquet.ErrUnrenderable)
	}
}

func TestEncodeVariantObject(t *testing.T) {
	one, two := parquet.EncodeVariantInt32(1), parquet.EncodeVariantInt32(2)
	null := parquet.EncodeVariantNull()
	for _, tc := range []struct {
		name    string
		ids     []uint32
		values  [][]byte
		message string
	}{
		{"nil", []uint32{0}, [][]byte{nil}, "empty"},
		{"empty", []uint32{0, 1}, [][]byte{one, {}}, "empty"},
		{"duplicate", []uint32{0, 0}, [][]byte{one, two}, "duplicate field ID 0"},
		{"nonadjacent", []uint32{2, 0, 2}, [][]byte{one, null, two}, "duplicate field ID 2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := parquet.EncodeVariantObject(tc.ids, tc.values)
			require.ErrorContains(t, err, tc.message)
			require.Nil(t, b)
		})
	}
	for _, tc := range []struct {
		ids    []uint32
		values [][]byte
		want   map[string]any
	}{
		{nil, nil, map[string]any{}},
		{[]uint32{1, 0}, [][]byte{null, parquet.EncodeVariantString("ok")}, map[string]any{"a": nil, "b": "ok"}},
	} {
		b, err := parquet.EncodeVariantObject(tc.ids, tc.values)
		require.NoError(t, err)
		got, err := parquet.ConvertVariantValue(parquet.Variant{Metadata: parquet.EncodeVariantMetadata([]string{"b", "a"}), Value: b})
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
}

func TestDecimalAnnotationValidation(t *testing.T) {
	pt := format.Type_INT32
	ct := format.ConvertedType_DECIMAL
	for _, tc := range []struct {
		name             string
		precision, scale int32
		wantErr          error
	}{
		{"scale exceeds precision", 1, 2, parquet.ErrInvalidSchemaElement},
		{"negative scale", 1, -1, parquet.ErrInvalidSchemaElement},
		{"zero precision", 0, 0, parquet.ErrInvalidSchemaElement},
		{"negative precision", -1, 0, parquet.ErrInvalidSchemaElement},
		{"scale equals precision", 1, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			val := int32(1)
			want, err := parquet.ConvertDecimalValue(val, &pt, tc.precision, tc.scale)
			require.ErrorIs(t, err, tc.wantErr)
			if tc.wantErr != nil {
				require.Equal(t, val, want)
			} else {
				require.Equal(t, json.Number("0.1"), want)
			}
			logical := &format.LogicalType{DECIMAL: &format.DecimalType{Precision: tc.precision, Scale: tc.scale}}
			for name, se := range map[string]*format.SchemaElement{
				"logical":   {Type: &pt, LogicalType: logical},
				"converted": {Type: &pt, ConvertedType: &ct, Precision: &tc.precision, Scale: &tc.scale},
			} {
				t.Run(name, func(t *testing.T) {
					got, err := parquet.ConvertValue(val, se)
					require.ErrorIs(t, err, tc.wantErr)
					require.Equal(t, want, got)
				})
			}
		})
	}
}
