package schema

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func typePtr(t format.Type) *format.Type { return &t }
func int32Ptr(v int32) *int32            { return &v }
func convertedTypePtr(t format.ConvertedType) *format.ConvertedType {
	return &t
}

func int32Bytes(v int32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, uint32(v))
	return b
}

func int64Bytes(v int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(v))
	return b
}

func float32Bytes(v float32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, math.Float32bits(v))
	return b
}

func float64Bytes(v float64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, math.Float64bits(v))
	return b
}

func TestDecodeStatisticsMinMax(t *testing.T) {
	tests := []struct {
		name    string
		se      *format.SchemaElement
		stats   *format.Statistics
		wantMin any
		wantMax any
		wantErr bool
	}{
		{
			name:    "nil statistics",
			se:      &format.SchemaElement{Type: typePtr(format.Type_INT32)},
			stats:   nil,
			wantMin: nil,
			wantMax: nil,
		},
		{
			name:    "nil schema element",
			se:      nil,
			stats:   &format.Statistics{MinValue: int32Bytes(1), MaxValue: int32Bytes(9)},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name:    "nil type in schema element",
			se:      &format.SchemaElement{},
			stats:   &format.Statistics{MinValue: int32Bytes(1), MaxValue: int32Bytes(9)},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name:    "empty min and max",
			se:      &format.SchemaElement{Type: typePtr(format.Type_INT32)},
			stats:   &format.Statistics{},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name:    "absent minimum",
			se:      &format.SchemaElement{Type: typePtr(format.Type_INT32)},
			stats:   &format.Statistics{MinValue: nil, MaxValue: int32Bytes(9)},
			wantMin: nil,
			wantMax: int32(9),
		},
		{
			name:    "INT32",
			se:      &format.SchemaElement{Type: typePtr(format.Type_INT32)},
			stats:   &format.Statistics{MinValue: int32Bytes(-5), MaxValue: int32Bytes(42)},
			wantMin: int32(-5),
			wantMax: int32(42),
		},
		{
			name:    "INT64",
			se:      &format.SchemaElement{Type: typePtr(format.Type_INT64)},
			stats:   &format.Statistics{MinValue: int64Bytes(-100), MaxValue: int64Bytes(9999)},
			wantMin: int64(-100),
			wantMax: int64(9999),
		},
		{
			name:    "FLOAT",
			se:      &format.SchemaElement{Type: typePtr(format.Type_FLOAT)},
			stats:   &format.Statistics{MinValue: float32Bytes(1.5), MaxValue: float32Bytes(3.14)},
			wantMin: float32(1.5),
			wantMax: float32(3.14),
		},
		{
			name:    "DOUBLE",
			se:      &format.SchemaElement{Type: typePtr(format.Type_DOUBLE)},
			stats:   &format.Statistics{MinValue: float64Bytes(1.5), MaxValue: float64Bytes(3.14)},
			wantMin: float64(1.5),
			wantMax: float64(3.14),
		},
		{
			name: "BYTE_ARRAY",
			se:   &format.SchemaElement{Type: typePtr(format.Type_BYTE_ARRAY)},
			stats: &format.Statistics{
				MinValue: []byte("apple"),
				MaxValue: []byte("zebra"),
			},
			wantMin: []byte("apple"),
			wantMax: []byte("zebra"),
		},
		{
			name: "BYTE_ARRAY empty minimum",
			se:   &format.SchemaElement{Type: typePtr(format.Type_BYTE_ARRAY)},
			stats: &format.Statistics{
				MinValue: []byte{},
				MaxValue: []byte("zebra"),
			},
			wantMin: []byte(""),
			wantMax: []byte("zebra"),
		},
		{
			name: "STRING empty minimum and maximum",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{STRING: format.NewStringType()},
			},
			stats: &format.Statistics{
				MinValue: []byte{},
				MaxValue: []byte{},
			},
			wantMin: "",
			wantMax: "",
		},
		{
			name: "FIXED_LEN_BYTE_ARRAY",
			se:   &format.SchemaElement{Type: typePtr(format.Type_FIXED_LEN_BYTE_ARRAY), TypeLength: int32Ptr(4)},
			stats: &format.Statistics{
				MinValue: []byte{0x00, 0x01, 0x02, 0x03},
				MaxValue: []byte{0xaa, 0xbb, 0xcc, 0xdd},
			},
			wantMin: []byte("\x00\x01\x02\x03"),
			wantMax: []byte("\xaa\xbb\xcc\xdd"),
		},
		{
			name: "BOOLEAN",
			se:   &format.SchemaElement{Type: typePtr(format.Type_BOOLEAN)},
			stats: &format.Statistics{
				MinValue: []byte{0x00},
				MaxValue: []byte{0x01},
			},
			wantMin: false,
			wantMax: true,
		},
		{
			name: "INT96",
			se:   &format.SchemaElement{Type: typePtr(format.Type_INT96)},
			stats: &format.Statistics{
				MinValue: []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
				MaxValue: []byte{1, 0, 0, 0, 0, 0, 0, 0, 100, 35, 0, 0},
			},
			wantMin: []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
			wantMax: []byte{1, 0, 0, 0, 0, 0, 0, 0, 100, 35, 0, 0},
		},
		{
			name:    "invalid physical minimum",
			se:      &format.SchemaElement{Type: typePtr(format.Type_INT32)},
			stats:   &format.Statistics{MinValue: []byte{1, 2, 3}, MaxValue: int32Bytes(9)},
			wantMin: nil,
			wantMax: int32(9),
		},
		{
			name:    "invalid physical maximum",
			se:      &format.SchemaElement{Type: typePtr(format.Type_DOUBLE)},
			stats:   &format.Statistics{MinValue: float64Bytes(1.5), MaxValue: []byte{1, 2, 3}},
			wantMin: float64(1.5),
			wantMax: nil,
		},
		{
			name: "compact unannotated BYTE_ARRAY",
			se:   &format.SchemaElement{Type: typePtr(format.Type_BYTE_ARRAY)},
			stats: &format.Statistics{
				MinValue: []byte{0xff},
				MaxValue: []byte{0xff, 0xff, 0x01},
			},
			wantMin: []byte("\xff"),
			wantMax: []byte("\xff\xff\x01"),
		},
		{
			name: "compact unannotated FIXED_LEN_BYTE_ARRAY",
			se:   &format.SchemaElement{Type: typePtr(format.Type_FIXED_LEN_BYTE_ARRAY), TypeLength: int32Ptr(4)},
			stats: &format.Statistics{
				MinValue: []byte{0x01},
				MaxValue: []byte{0xfe, 0xff},
			},
			wantMin: []byte("\x01"),
			wantMax: []byte("\xfe\xff"),
		},
		{
			name:    "invalid oversized FIXED_LEN_BYTE_ARRAY minimum",
			se:      &format.SchemaElement{Type: typePtr(format.Type_FIXED_LEN_BYTE_ARRAY), TypeLength: int32Ptr(4)},
			stats:   &format.Statistics{MinValue: make([]byte, 5), MaxValue: make([]byte, 4)},
			wantMin: nil,
			wantMax: make([]byte, 4),
		},
		{
			name:    "unknown physical type",
			se:      &format.SchemaElement{Type: typePtr(format.Type(99))},
			stats:   &format.Statistics{MinValue: []byte{1}, MaxValue: []byte{2}},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name: "invalid UTF8 minimum",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_BYTE_ARRAY),
				ConvertedType: convertedTypePtr(format.ConvertedType_UTF8),
			},
			stats:   &format.Statistics{MinValue: []byte{0xff}, MaxValue: []byte("zebra")},
			wantMin: nil,
			wantMax: "zebra",
		},
		{
			name: "invalid JSON maximum",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{JSON: format.NewJsonType()},
			},
			stats:   &format.Statistics{MinValue: []byte(`{"a":1}`), MaxValue: []byte(`{"z":`)},
			wantMin: `{"a":1}`,
			wantMax: nil,
		},
		{
			name: "invalid BSON minimum",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{BSON: format.NewBsonType()},
			},
			stats:   &format.Statistics{MinValue: []byte{5, 0, 0}, MaxValue: []byte{5, 0, 0, 0, 0}},
			wantMin: nil,
			wantMax: []byte{5, 0, 0, 0, 0},
		},
		{
			name: "invalid UUID maximum",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:    int32Ptr(16),
				LogicalType:   &format.LogicalType{UUID: format.NewUUIDType()},
				ConvertedType: nil,
			},
			stats:   &format.Statistics{MinValue: make([]byte, 16), MaxValue: make([]byte, 15)},
			wantMin: make([]byte, 16),
			wantMax: nil,
		},
		{
			name: "invalid DECIMAL minimum",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:    int32Ptr(4),
				ConvertedType: convertedTypePtr(format.ConvertedType_DECIMAL),
				Precision:     int32Ptr(9),
			},
			stats:   &format.Statistics{MinValue: []byte{1, 2, 3}, MaxValue: []byte{1, 2, 3, 4}},
			wantMin: nil,
			wantMax: []byte{1, 2, 3, 4},
		},
		{
			name: "invalid empty binary DECIMAL minimum",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_BYTE_ARRAY),
				ConvertedType: convertedTypePtr(format.ConvertedType_DECIMAL),
				Precision:     int32Ptr(9),
			},
			stats:   &format.Statistics{MinValue: []byte{}, MaxValue: []byte{0}},
			wantMin: nil,
			wantMax: []byte("\x00"),
		},
		{
			name: "logical DECIMAL",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{Precision: 4, Scale: 2}},
			},
			stats:   &format.Statistics{MinValue: []byte{0}, MaxValue: []byte{1}},
			wantMin: []byte("\x00"),
			wantMax: []byte("\x01"),
		},
		{
			name: "invalid FLOAT16 maximum",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:  int32Ptr(2),
				LogicalType: &format.LogicalType{FLOAT16: format.NewFloat16Type()},
			},
			stats:   &format.Statistics{MinValue: []byte{0, 0}, MaxValue: []byte{0}},
			wantMin: []byte{0, 0},
			wantMax: nil,
		},
		{
			name: "unsupported GEOMETRY bounds",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{GEOMETRY: format.NewGeometryType()},
			},
			stats:   &format.Statistics{MinValue: []byte{1, 2}, MaxValue: []byte{3, 4}},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name: "unsupported GEOGRAPHY bounds",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{GEOGRAPHY: format.NewGeographyType()},
			},
			stats:   &format.Statistics{MinValue: []byte{1, 2}, MaxValue: []byte{3, 4}},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name: "unsupported unknown logical bounds",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_BYTE_ARRAY),
				LogicalType: format.NewLogicalType(),
			},
			stats:   &format.Statistics{MinValue: []byte("a"), MaxValue: []byte("z")},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name: "unsupported INTERVAL bounds",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:    int32Ptr(12),
				ConvertedType: convertedTypePtr(format.ConvertedType_INTERVAL),
			},
			stats:   &format.Statistics{MinValue: make([]byte, 12), MaxValue: make([]byte, 12)},
			wantMin: nil,
			wantMax: nil,
		},
		{
			name:  "incompatible STRING with valid UTF-8 bytes",
			se:    &format.SchemaElement{Type: typePtr(format.Type_INT32), LogicalType: &format.LogicalType{STRING: format.NewStringType()}},
			stats: &format.Statistics{MinValue: int32Bytes(1), MaxValue: int32Bytes(9)},
		},
		{
			name: "DATE uses physical validation",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_INT32),
				LogicalType: &format.LogicalType{DATE: format.NewDateType()},
			},
			stats:   &format.Statistics{MinValue: int32Bytes(1), MaxValue: int32Bytes(9)},
			wantMin: int32(1),
			wantMax: int32(9),
		},
		{
			name: "INTEGER uses physical validation",
			se: &format.SchemaElement{
				Type:        typePtr(format.Type_INT32),
				LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: true}},
			},
			stats:   &format.Statistics{MinValue: int32Bytes(1), MaxValue: int32Bytes(9)},
			wantMin: int32(1),
			wantMax: int32(9),
		},
		{
			name: "converted DATE uses physical validation",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_INT32),
				ConvertedType: convertedTypePtr(format.ConvertedType_DATE),
			},
			stats:   &format.Statistics{MinValue: int32Bytes(1), MaxValue: int32Bytes(9)},
			wantMin: int32(1),
			wantMax: int32(9),
		},
		{
			name: "converted JSON",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_BYTE_ARRAY),
				ConvertedType: convertedTypePtr(format.ConvertedType_JSON),
			},
			stats:   &format.Statistics{MinValue: []byte(`{"a":1}`), MaxValue: []byte(`{"z":9}`)},
			wantMin: `{"a":1}`,
			wantMax: `{"z":9}`,
		},
		{
			name: "converted BSON",
			se: &format.SchemaElement{
				Type:          typePtr(format.Type_BYTE_ARRAY),
				ConvertedType: convertedTypePtr(format.ConvertedType_BSON),
			},
			stats:   &format.Statistics{MinValue: []byte{5, 0, 0, 0, 0}, MaxValue: []byte{5, 0, 0, 0, 0}},
			wantMin: []byte{5, 0, 0, 0, 0},
			wantMax: []byte{5, 0, 0, 0, 0},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			min, max, err := DecodeStatisticsMinMax(tc.se, tc.stats)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantMin, min)
			require.Equal(t, tc.wantMax, max)
		})
	}
}

func TestLogicalStatisticsValidation(t *testing.T) {
	se := &format.SchemaElement{Type: typePtr(format.Type_BYTE_ARRAY), ConvertedType: convertedTypePtr(format.ConvertedType_JSON), LogicalType: &format.LogicalType{STRING: format.NewStringType()}}
	require.True(t, validStatisticsValue(se, []byte("plain text")))
	se.LogicalType = nil
	require.False(t, validStatisticsValue(se, []byte("plain text")))
}
