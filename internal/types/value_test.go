package types

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

// TestStrToParquetTypeWithLogical_TextLogicalTypes covers a text column carrying only a
// logical type, which fell through to the BYTE_ARRAY scan and was read as base64.
func TestStrToParquetTypeWithLogical_TextLogicalTypes(t *testing.T) {
	byteArray := format.Type_BYTE_ARRAY
	logicalTypes := map[string]*format.LogicalType{
		"STRING": {STRING: format.NewStringType()},
		"ENUM":   {ENUM: format.NewEnumType()},
		"JSON":   {JSON: format.NewJsonType()},
	}

	for name, lT := range logicalTypes {
		t.Run(name, func(t *testing.T) {
			for _, value := range []string{"hello", "TEST", "null", ""} {
				for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
					got, err := StrToParquetTypeWithLogical(value, &byteArray, nil, lT, 0, 0, WithValueMode(mode))
					require.NoError(t, err, "%s in %s mode", value, mode)
					require.Equal(t, value, got, "%s in %s mode", value, mode)
				}
			}
		})
	}
}

// TestStrToParquetTypeNilPhysicalType pins that a schema with no physical type is reported
// rather than dereferenced, whatever the annotation.
func TestStrToParquetTypeNilPhysicalType(t *testing.T) {
	decimalLT := format.NewLogicalType()
	decimalLT.DECIMAL = &format.DecimalType{Precision: 9, Scale: 2}
	timeLT := format.NewLogicalType()
	timeLT.TIME = &format.TimeType{Unit: &format.TimeUnit{MILLIS: format.NewMilliSeconds()}}

	logicalTypes := map[string]*format.LogicalType{
		"none":    nil,
		"STRING":  {STRING: format.NewStringType()},
		"DATE":    {DATE: format.NewDateType()},
		"UUID":    {UUID: format.NewUUIDType()},
		"FLOAT16": {FLOAT16: format.NewFloat16Type()},
		"INTEGER": createIntegerLogicalType(32, true),
		"DECIMAL": decimalLT,
		"TIME":    timeLT,
	}
	convertedTypes := map[string]*format.ConvertedType{
		"none":    nil,
		"UTF8":    format.ConvertedTypePtr(format.ConvertedType_UTF8),
		"DATE":    format.ConvertedTypePtr(format.ConvertedType_DATE),
		"INT_32":  format.ConvertedTypePtr(format.ConvertedType_INT_32),
		"UINT_8":  format.ConvertedTypePtr(format.ConvertedType_UINT_8),
		"DECIMAL": format.ConvertedTypePtr(format.ConvertedType_DECIMAL),
	}

	for name, cT := range convertedTypes {
		t.Run("StrToParquetType/"+name, func(t *testing.T) {
			_, err := StrToParquetType("42", nil, cT, 0, 0)
			require.ErrorContains(t, err, "without a physical type")
		})
	}

	// The wrapper has to check ahead of the logical types, which reach for the physical
	// type at their own pace: DECIMAL dereferenced it, STRING and DATE returned a value
	// no column could hold, and UUID and FLOAT16 complained about the length instead.
	for name, lT := range logicalTypes {
		t.Run("StrToParquetTypeWithLogical/"+name, func(t *testing.T) {
			for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
				_, err := StrToParquetTypeWithLogical("42", nil, nil, lT, 16, 2, WithValueMode(mode))
				require.ErrorContains(t, err, "without a physical type", "%s mode", mode)
			}
		})
		t.Run("JSONTypeToParquetTypeWithLogical/"+name, func(t *testing.T) {
			for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
				_, err := JSONTypeToParquetTypeWithLogical(
					reflect.ValueOf("42"), nil, nil, lT, 16, 2, WithValueMode(mode),
				)
				require.ErrorContains(t, err, "without a physical type", "%s mode", mode)
			}
		})
	}
}

// readSE builds a schema element for the read path; length is set only when non-zero so an
// unannotated BYTE_ARRAY keeps an unset TypeLength.
func readSE(pT format.Type, cT *format.ConvertedType, lT *format.LogicalType, length int32) *format.SchemaElement {
	e := &format.SchemaElement{Type: &pT, ConvertedType: cT, LogicalType: lT}
	if length > 0 {
		e.TypeLength = &length
	}
	return e
}

// TestConvertValueReportsWhatItCannotRender is the reason ConvertValue exists.
// ConvertToJSONType returns a value for anything, so a column holding bytes it cannot
// render came back as a substitute: malformed BSON as base64, unparseable WKB as a
// wkb_hex map, a mis-sized UUID or FLOAT16 as the raw bytes. A caller could not tell
// those from a value that really rendered.
func TestConvertValueReportsWhatItCannotRender(t *testing.T) {
	ct := format.ConvertedTypePtr
	tests := []struct {
		name string
		val  any
		se   *format.SchemaElement
		opts []ValueOption
		// substitute is what the deprecated ConvertToJSONType still returns.
		substitute any
		errMsg     string
	}{
		{
			name: "BSON that does not parse", val: "not-bson",
			se:         readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_BSON), nil, 0),
			substitute: "bm90LWJzb24=", errMsg: "BSON",
		},
		{
			name: "BSON truncated", val: "\x05\x00",
			se:         readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_BSON), nil, 0),
			substitute: "BQA=", errMsg: "BSON",
		},
		{
			// GEOMETRY renders as hex by default, where a wkb_hex map is the rendering
			// asked for rather than a substitute; GeoJSON is the mode that can fail.
			name: "GEOMETRY that is not WKB", val: "not-wkb",
			se:         readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOMETRY: format.NewGeometryType()}, 0),
			opts:       []ValueOption{WithGeospatialConfig(NewGeospatialConfig(WithGeometryJSONMode(GeospatialModeGeoJSON)))},
			substitute: map[string]any{"wkb_hex": "6e6f742d776b62", "crs": "OGC:CRS84"},
			errMsg:     "GEOMETRY",
		},
		{
			// A geospatial column whose value is not bytes at all cannot render either.
			name: "GEOMETRY that is not bytes", val: 42,
			se:         readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOMETRY: format.NewGeometryType()}, 0),
			opts:       []ValueOption{WithGeospatialConfig(NewGeospatialConfig(WithGeometryJSONMode(GeospatialModeGeoJSON)))},
			substitute: 42, errMsg: "GEOMETRY",
		},
		{
			name: "GEOGRAPHY that is not WKB", val: "\x01\x99",
			se:         readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOGRAPHY: format.NewGeographyType()}, 0),
			substitute: map[string]any{"wkb_hex": "0199", "crs": "OGC:CRS84", "algorithm": "SPHERICAL"},
			errMsg:     "GEOGRAPHY",
		},
		{
			name: "UUID of the wrong width", val: "short",
			se:         readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{UUID: format.NewUUIDType()}, common.UUIDByteLen),
			substitute: "short", errMsg: "UUID",
		},
		{
			name: "FLOAT16 of the wrong width", val: "x",
			se:         readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{FLOAT16: format.NewFloat16Type()}, common.Float16ByteLen),
			substitute: "x", errMsg: "FLOAT16",
		},
		{
			name: "INTERVAL of the wrong width", val: "abc",
			se:         readSE(format.Type_FIXED_LEN_BYTE_ARRAY, ct(format.ConvertedType_INTERVAL), nil, common.IntervalByteLen),
			substitute: "abc", errMsg: "INTERVAL",
		},
		{
			name: "INT96 that is too short", val: "abc",
			se:         readSE(format.Type_INT96, nil, nil, 0),
			substitute: "abc", errMsg: "INT96",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ConvertValue(tt.val, tt.se, tt.opts...)
			require.ErrorContains(t, err, tt.errMsg)

			// The deprecated wrapper keeps every substitution, so no caller changes.
			//nolint:staticcheck // exercising the deprecated path is the point
			require.Equal(t, tt.substitute, convertForTest(tt.val, tt.se, tt.opts...))
		})
	}
}

// TestConvertValueRendersWhatItCan pins that the strict path is only strict about failure:
// every value the column really holds renders exactly as it always did.
func TestConvertValueRendersWhatItCan(t *testing.T) {
	ct := format.ConvertedTypePtr
	bsonDoc := "\x05\x00\x00\x00\x00"
	tests := []struct {
		name string
		val  any
		se   *format.SchemaElement
	}{
		{"BSON", bsonDoc, readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_BSON), nil, 0)},
		{"UUID", string(make([]byte, common.UUIDByteLen)), readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{UUID: format.NewUUIDType()}, common.UUIDByteLen)},
		{"FLOAT16", "\x00\x3c", readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{FLOAT16: format.NewFloat16Type()}, common.Float16ByteLen)},
		{"INTERVAL", string(make([]byte, common.IntervalByteLen)), readSE(format.Type_FIXED_LEN_BYTE_ARRAY, ct(format.ConvertedType_INTERVAL), nil, common.IntervalByteLen)},
		{"INT96", string(make([]byte, 12)), readSE(format.Type_INT96, nil, nil, 0)},
		{"DATE", int32(19723), readSE(format.Type_INT32, ct(format.ConvertedType_DATE), nil, 0)},
		{"UTF8", "hello", readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_UTF8), nil, 0)},
		{"unannotated BYTE_ARRAY", "\x00\xff", readSE(format.Type_BYTE_ARRAY, nil, nil, 0)},
		{"INT32", int32(42), readSE(format.Type_INT32, nil, nil, 0)},
		{"nil", nil, readSE(format.Type_INT32, nil, nil, 0)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ConvertValue(tt.val, tt.se)
			require.NoError(t, err)
			//nolint:staticcheck // the wrapper must agree wherever the strict path succeeds
			require.Equal(t, convertForTest(tt.val, tt.se), got)
		})
	}
}

// TestConvertValueRawMode covers the read side of the value mode. Raw renders the physical
// value the column stores, so that what the reader emits is what the writer takes back in
// the same mode: base64 for a byte-backed column, the underlying number otherwise, and
// text verbatim where the annotation says the column holds text.
func TestConvertValueRawMode(t *testing.T) {
	ct := format.ConvertedTypePtr
	raw := WithValueMode(ValueModeRaw)

	tests := []struct {
		name string
		val  any
		se   *format.SchemaElement
		want any
	}{
		{
			"UUID", string(make([]byte, common.UUIDByteLen)),
			readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{UUID: format.NewUUIDType()}, common.UUIDByteLen),
			"AAAAAAAAAAAAAAAAAAAAAA==",
		},
		{
			"FLOAT16", "\x00\x3c",
			readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{FLOAT16: format.NewFloat16Type()}, common.Float16ByteLen),
			"ADw=",
		},
		{
			"INTERVAL", string(make([]byte, common.IntervalByteLen)),
			readSE(format.Type_FIXED_LEN_BYTE_ARRAY, ct(format.ConvertedType_INTERVAL), nil, common.IntervalByteLen),
			"AAAAAAAAAAAAAAAA",
		},
		{"INT96", string(make([]byte, 12)), readSE(format.Type_INT96, nil, nil, 0), "AAAAAAAAAAAAAAAA"},
		{"BSON", "\x05\x00\x00\x00\x00", readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_BSON), nil, 0), "BQAAAAA="},
		{"GEOMETRY", "\x01\x02", readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOMETRY: format.NewGeometryType()}, 0), "AQI="},
		{"unannotated BYTE_ARRAY", "\x00\xff", readSE(format.Type_BYTE_ARRAY, nil, nil, 0), "AP8="},
		{"UTF8 stays text", "hello", readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_UTF8), nil, 0), "hello"},
		{"ENUM stays text", "TEST", readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_ENUM), nil, 0), "TEST"},
		{"DATE as its day count", int32(19723), readSE(format.Type_INT32, ct(format.ConvertedType_DATE), nil, 0), int32(19723)},
		{
			"TIMESTAMP as its tick count", int64(1703462400000),
			readSE(format.Type_INT64, ct(format.ConvertedType_TIMESTAMP_MILLIS), nil, 0), int64(1703462400000),
		},
		{
			"UINT_64 as the physical int64", int64(-1),
			readSE(format.Type_INT64, ct(format.ConvertedType_UINT_64), nil, 0), int64(-1),
		},
		{"BOOLEAN", true, readSE(format.Type_BOOLEAN, nil, nil, 0), true},
		{"DOUBLE", 1.5, readSE(format.Type_DOUBLE, nil, nil, 0), 1.5},
		{"FLOAT", float32(1.5), readSE(format.Type_FLOAT, nil, nil, 0), float32(1.5)},
		// NaN and the infinities have no JSON number form, so raw quotes them the way
		// the interpreted path does; a bare Go NaN is a value json.Marshal refuses.
		{"DOUBLE NaN", math.NaN(), readSE(format.Type_DOUBLE, nil, nil, 0), "NaN"},
		{"DOUBLE +Inf", math.Inf(1), readSE(format.Type_DOUBLE, nil, nil, 0), "Infinity"},
		{"DOUBLE -Inf", math.Inf(-1), readSE(format.Type_DOUBLE, nil, nil, 0), "-Infinity"},
		{"FLOAT NaN", float32(math.NaN()), readSE(format.Type_FLOAT, nil, nil, 0), "NaN"},
		{"nil", nil, readSE(format.Type_INT32, nil, nil, 0), nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ConvertValue(tt.val, tt.se, raw)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

// TestConvertValueRawModeErrors covers the two things raw rendering cannot do: a schema
// with no physical type says nothing about what the column holds, and a byte-backed column
// whose value is not bytes has none to encode.
func TestConvertValueRawModeErrors(t *testing.T) {
	raw := WithValueMode(ValueModeRaw)

	_, err := ConvertValue("x", &format.SchemaElement{}, raw)
	require.ErrorIs(t, err, ErrInvalidSchemaElement)
	require.NotErrorIs(t, err, ErrUnrenderable)
	require.ErrorContains(t, err, "without a physical type")

	_, err = ConvertValue(42, readSE(format.Type_BYTE_ARRAY, nil, nil, 0), raw)
	require.ErrorIs(t, err, ErrUnrenderable)
	require.ErrorContains(t, err, "not bytes")
}

// TestConvertValueRawWidths covers the widths raw mode checks. A byte-backed column whose
// width the format or the schema fixes is checked against it, as the interpreted path
// checks UUID, FLOAT16 and INTERVAL; base64 of the wrong number of bytes would otherwise
// read back as a value the column cannot hold.
func TestConvertValueRawWidths(t *testing.T) {
	raw := WithValueMode(ValueModeRaw)
	ct := format.ConvertedTypePtr

	tests := []struct {
		name string
		se   *format.SchemaElement
		good int
	}{
		{"FIXED_LEN_BYTE_ARRAY", readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, nil, 8), 8},
		{"INT96", readSE(format.Type_INT96, nil, nil, 0), 12},
		{"UUID", readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil,
			&format.LogicalType{UUID: format.NewUUIDType()}, common.UUIDByteLen), common.UUIDByteLen},
		{"FLOAT16", readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil,
			&format.LogicalType{FLOAT16: format.NewFloat16Type()}, common.Float16ByteLen), common.Float16ByteLen},
		{"INTERVAL", readSE(format.Type_FIXED_LEN_BYTE_ARRAY, ct(format.ConvertedType_INTERVAL),
			nil, common.IntervalByteLen), common.IntervalByteLen},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ConvertValue(string(make([]byte, tt.good)), tt.se, raw)
			require.NoError(t, err)

			for _, n := range []int{tt.good - 1, tt.good + 1} {
				got, err := ConvertValue(string(make([]byte, n)), tt.se, raw)
				require.ErrorIs(t, err, ErrUnrenderable, "%d bytes", n)
				require.ErrorContains(t, err, "must be", "%d bytes", n)
				// The value that comes back with the error is the base64 the column
				// reads as in this mode, not the bytes: a caller that logs and carries
				// on has one shape for the column, and one json.Marshal can carry.
				require.Equal(t, base64.StdEncoding.EncodeToString(make([]byte, n)), got, "%d bytes", n)
			}
		})
	}

	// An unannotated BYTE_ARRAY has no fixed width, so any length renders.
	for _, n := range []int{0, 1, 100} {
		_, err := ConvertValue(string(make([]byte, n)), readSE(format.Type_BYTE_ARRAY, nil, nil, 0), raw)
		require.NoError(t, err, "%d bytes", n)
	}

	decimalSE := readSE(format.Type_FIXED_LEN_BYTE_ARRAY, ct(format.ConvertedType_DECIMAL), nil, 8)
	decimalSE.Precision = common.ToPtr(int32(18))
	// A width the schema fixes but the annotation does not is reported in both modes, as no
	// column of that width can hold the value. Interpreted mode still hands back what it
	// rendered, base64 or a decimal, alongside the error.
	for _, tc := range []struct {
		se   *format.SchemaElement
		want any
	}{
		{readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, nil, 8), base64.StdEncoding.EncodeToString([]byte("short"))},
		{decimalSE, nil},
	} {
		for _, v := range []any{"short", []byte("short")} {
			_, err := ConvertValue(v, tc.se, raw)
			require.ErrorIs(t, err, ErrUnrenderable)

			got, err := ConvertValue(v, tc.se)
			require.ErrorIs(t, err, ErrUnrenderable)
			require.ErrorContains(t, err, "is 5 bytes, must be 8")
			if tc.want != nil {
				require.Equal(t, tc.want, got)
			}
		}
	}

	// A text annotation is the exception in both directions: raw carries the string
	// verbatim rather than base64, and rawStrToParquetType takes it back the same way
	// without measuring it, so there is no width here to disagree about. Interpreted mode
	// renders text verbatim too, and measures it no more than raw mode does.
	for _, textSE := range []*format.SchemaElement{
		readSE(format.Type_FIXED_LEN_BYTE_ARRAY, ct(format.ConvertedType_UTF8), nil, 8),
		readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{STRING: format.NewStringType()}, 8),
	} {
		for _, v := range []any{"short", []byte("short")} {
			for _, opts := range [][]ValueOption{{raw}, nil} {
				got, err := ConvertValue(v, textSE, opts...)
				require.NoError(t, err)
				require.Equal(t, "short", got)
			}
		}
	}
}

// TestRawModeRoundTrip is the symmetry the mode exists for: what the read path renders in
// raw mode is what the write path takes back, for every column kind, including the ones
// with no interpreted write form at all.
func TestRawModeRoundTrip(t *testing.T) {
	ct := format.ConvertedTypePtr
	raw := WithValueMode(ValueModeRaw)

	tests := []struct {
		name   string
		values []any
		se     *format.SchemaElement
	}{
		{"unannotated BYTE_ARRAY", []any{"", "\x00\xff", "hello"}, readSE(format.Type_BYTE_ARRAY, nil, nil, 0)},
		{"UTF8", []any{"hello", "TEST"}, readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_UTF8), nil, 0)},
		{"ENUM", []any{"ACTIVE", "AAAA"}, readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_ENUM), nil, 0)},
		{
			"UUID",
			[]any{string(make([]byte, common.UUIDByteLen))},
			readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{UUID: format.NewUUIDType()}, common.UUIDByteLen),
		},
		{
			"FLOAT16",
			[]any{"\x00\x3c", "\xff\x7b"},
			readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{FLOAT16: format.NewFloat16Type()}, common.Float16ByteLen),
		},
		{
			"INTERVAL",
			[]any{string(make([]byte, common.IntervalByteLen))},
			readSE(format.Type_FIXED_LEN_BYTE_ARRAY, ct(format.ConvertedType_INTERVAL), nil, common.IntervalByteLen),
		},
		{"INT96", []any{string(make([]byte, 12))}, readSE(format.Type_INT96, nil, nil, 0)},
		{"BSON", []any{"\x05\x00\x00\x00\x00"}, readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_BSON), nil, 0)},
		{"GEOMETRY", []any{"\x01\x02\x03"}, readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOMETRY: format.NewGeometryType()}, 0)},
		{"DATE", []any{int32(0), int32(-1), int32(19723)}, readSE(format.Type_INT32, ct(format.ConvertedType_DATE), nil, 0)},
		{
			"TIMESTAMP_MILLIS",
			[]any{int64(0), int64(-1), int64(1703462400000)},
			readSE(format.Type_INT64, ct(format.ConvertedType_TIMESTAMP_MILLIS), nil, 0),
		},
		{"INT32", []any{int32(0), int32(-2147483648)}, readSE(format.Type_INT32, nil, nil, 0)},
		{"BOOLEAN", []any{true, false}, readSE(format.Type_BOOLEAN, nil, nil, 0)},
		{"DOUBLE", []any{0.0, -1.5, math.MaxFloat64}, readSE(format.Type_DOUBLE, nil, nil, 0)},
		{"FLOAT", []any{float32(0), float32(-1.5)}, readSE(format.Type_FLOAT, nil, nil, 0)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, want := range tt.values {
				rendered, err := ConvertValue(want, tt.se, raw)
				require.NoError(t, err, "%#v", want)

				// Whatever raw renders has to be encodable; a bare NaN is not.
				_, jsonErr := json.Marshal(rendered)
				require.NoError(t, jsonErr, "%#v renders as %#v", want, rendered)

				text, ok := rendered.(string)
				if !ok {
					text = fmt.Sprintf("%v", rendered)
				}
				got, err := StrToParquetTypeWithLogical(text, tt.se.Type, tt.se.ConvertedType,
					tt.se.LogicalType, int(tt.se.GetTypeLength()), int(tt.se.GetScale()), raw)
				require.NoError(t, err, "%#v rendered as %q", want, text)
				require.Equal(t, want, got, "rendered as %q", text)
			}
		})
	}
}

// TestConvertValueRejectsUnsupportedMode pins that the read path refuses a mode outside the
// two defined ones, as the write helpers do, rather than quietly rendering interpreted.
func TestConvertValueRejectsUnsupportedMode(t *testing.T) {
	se := readSE(format.Type_BYTE_ARRAY, format.ConvertedTypePtr(format.ConvertedType_UTF8), nil, 0)
	_, err := ConvertValue("x", se, WithValueMode(ValueMode(99)))
	require.ErrorIs(t, err, ErrUnsupportedValueMode)
	require.ErrorContains(t, err, "unsupported value mode 99")
}

// TestConvertValueEmptyBSON covers a BSON column holding no bytes. bson.Unmarshal rejects
// that as EOF, so it is not a valid empty document and the strict path says so.
func TestConvertValueEmptyBSON(t *testing.T) {
	se := readSE(format.Type_BYTE_ARRAY, format.ConvertedTypePtr(format.ConvertedType_BSON), nil, 0)

	got, err := ConvertValue("", se)
	require.ErrorContains(t, err, "document is empty")
	require.Equal(t, "{}", got)
}

// TestConvertValueGeospatialNonBytes covers a geospatial column whose value is not bytes at
// all. Hex and base64 render any bytes, but a value that has none cannot be rendered in any
// mode, so every mode reports it rather than passing the value through.
func TestConvertValueGeospatialNonBytes(t *testing.T) {
	modes := map[string]GeospatialJSONMode{
		"hex": GeospatialModeHex, "base64": GeospatialModeBase64,
		"geojson": GeospatialModeGeoJSON, "hybrid": GeospatialModeHybrid,
	}
	geometry := readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOMETRY: format.NewGeometryType()}, 0)
	geography := readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOGRAPHY: format.NewGeographyType()}, 0)

	for name, mode := range modes {
		t.Run(name, func(t *testing.T) {
			_, err := ConvertValue(42, geometry, WithGeospatialConfig(NewGeospatialConfig(WithGeometryJSONMode(mode))))
			require.ErrorContains(t, err, "GEOMETRY")
			_, err = ConvertValue(42, geography, WithGeospatialConfig(NewGeospatialConfig(WithGeographyJSONMode(mode))))
			require.ErrorContains(t, err, "GEOGRAPHY")
		})
	}

	// Real bytes that are not WKB still render in the modes that do not read them.
	for _, mode := range []GeospatialJSONMode{GeospatialModeHex, GeospatialModeBase64} {
		_, err := ConvertValue("not-wkb", geometry, WithGeospatialConfig(NewGeospatialConfig(WithGeometryJSONMode(mode))))
		require.NoError(t, err)
	}
}

// TestConvertValueReturnsSubstituteWithError pins the contract the reader depends on: the
// value returned alongside an error is the substitute ConvertToJSONType produces, not nil.
// Go convention would let a maintainer treat it as meaningless and return nil, which would
// quietly change what the reader hands back for every unrenderable value.
func TestConvertValueReturnsSubstituteWithError(t *testing.T) {
	ct := format.ConvertedTypePtr
	cases := []struct {
		name string
		val  any
		se   *format.SchemaElement
	}{
		{"BSON", "not-bson", readSE(format.Type_BYTE_ARRAY, ct(format.ConvertedType_BSON), nil, 0)},
		{"UUID", "short", readSE(format.Type_FIXED_LEN_BYTE_ARRAY, nil, &format.LogicalType{UUID: format.NewUUIDType()}, common.UUIDByteLen)},
		{"INT96", "abc", readSE(format.Type_INT96, nil, nil, 0)},
		{"GEOGRAPHY", "\x01\x99", readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{GEOGRAPHY: format.NewGeographyType()}, 0)},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ConvertValue(tt.val, tt.se)
			require.Error(t, err)
			require.ErrorIs(t, err, ErrUnrenderable)
			//nolint:staticcheck // the value half must equal what the deprecated path returns
			require.Equal(t, convertForTest(tt.val, tt.se), got)
		})
	}
}

// TestConvertValueNilSchemaElement covers a call with nothing to render against. Raw mode
// makes the point plainest: without a schema element there is no way to know whether the
// value stays text or becomes base64.
func TestConvertValueNilSchemaElement(t *testing.T) {
	got, err := ConvertValue("hello", nil, WithValueMode(ValueModeRaw))
	require.ErrorIs(t, err, ErrInvalidSchemaElement)
	require.NotErrorIs(t, err, ErrUnrenderable)
	require.ErrorContains(t, err, "without a schema element")
	require.Equal(t, "hello", got)

	// A nil value needs no schema to render as nil.
	got, err = ConvertValue(nil, nil)
	require.NoError(t, err)
	require.Nil(t, got)

	//nolint:staticcheck // the deprecated path keeps passing the value through
	require.Equal(t, "hello", convertForTest("hello", nil))
}

// TestConvertValueChecksModeBeforeValue pins that an unusable mode is reported even where
// there is nothing to render, since it describes the call rather than the value.
func TestConvertValueChecksModeBeforeValue(t *testing.T) {
	se := readSE(format.Type_INT32, nil, nil, 0)
	for _, val := range []any{nil, int32(1)} {
		_, err := ConvertValue(val, se, WithValueMode(ValueMode(99)))
		require.ErrorIs(t, err, ErrUnsupportedValueMode, "%#v", val)
	}
}

// TestConvertValueINT96Width covers an INT96 that is not exactly 12 bytes. INT96ToTime only
// rejects what is too short, so a longer value was rendering as the timestamp its first 12
// bytes spell. Either byte form is accepted, as for every other byte-backed column.
func TestFixedLenByteArrayWidthError(t *testing.T) {
	flba, ba := format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_BYTE_ARRAY
	type named []byte
	testCases := []struct {
		name   string
		val    any
		pT     *format.Type
		length int
		errMsg string
	}{
		{"exact string", "abcd", &flba, 4, ""},
		{"exact []byte", []byte("abcd"), &flba, 4, ""},
		{"short string", "abc", &flba, 4, "is 3 bytes, must be 4"},
		{"long []byte", []byte("abcde"), &flba, 4, "is 5 bytes, must be 4"},
		{"named []byte", named("abc"), &flba, 4, "is 3 bytes, must be 4"},
		{"not bytes", int32(1), &flba, 4, ""},
		{"no width declared", "abc", &flba, 0, ""},
		{"BYTE_ARRAY has no width", "abc", &ba, 4, ""},
		{"no physical type", "abc", nil, 4, ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := fixedLenByteArrayWidthError(tc.val, tc.pT, tc.length)
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrUnrenderable)
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

func TestConvertValueINT96Width(t *testing.T) {
	se := readSE(format.Type_INT96, nil, nil, 0)

	// One byte short, one byte over, and well over: INT96ToTime rejects only the first,
	// so the other two were rendering from bytes the value happened to begin with.
	for _, n := range []int{11, 13, 20} {
		for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
			_, err := ConvertValue(string(make([]byte, n)), se, WithValueMode(mode))
			require.ErrorIs(t, err, ErrUnrenderable, "%d bytes, %s", n, mode)
			require.ErrorContains(t, err, "must be 12", "%d bytes, %s", n, mode)
		}
	}

	// The width check changes two of the deprecated wrapper's outputs, both toward
	// correctness: a longer value used to render as the timestamp its first twelve bytes
	// spell, and a []byte used to pass straight through.
	//nolint:staticcheck // pinning the deprecated path's new output
	require.Equal(t, string(make([]byte, 20)), convertForTest(string(make([]byte, 20)), se))
	//nolint:staticcheck
	require.Equal(t, "-4713-11-24T00:00:00.000000000Z", convertForTest(make([]byte, 12), se))

	fromString, err := ConvertValue(string(make([]byte, 12)), se)
	require.NoError(t, err)
	fromBytes, err := ConvertValue(make([]byte, 12), se)
	require.NoError(t, err)
	require.Equal(t, fromString, fromBytes)
}

// TestConvertValueNarrowInteger covers an annotation that narrows what the column can hold
// below its physical type. The raw scan rejects a value outside it, so rendering one out
// unreported would hand a caller a value raw mode cannot write back; interpreted mode
// renders the cast the column has always produced, which loses the value, and reports it
// for the same reason.
func TestConvertValueNarrowInteger(t *testing.T) {
	raw := WithValueMode(ValueModeRaw)
	ct := format.ConvertedTypePtr
	int32Type := format.TypePtr(format.Type_INT32)

	tests := []struct {
		name string
		cT   *format.ConvertedType
		lT   *format.LogicalType
		// inRange renders in both modes; outside is reported in both, with the cast
		// interpreted mode has always returned as its substitution.
		inRange    int32
		outside    int32
		substitute any
		label      string
	}{
		{"UINT_8", ct(format.ConvertedType_UINT_8), nil, 255, 256, uint8(0), "UINT_8"},
		{"INT_8", ct(format.ConvertedType_INT_8), nil, -128, -129, int8(127), "INT_8"},
		{"UINT_16", ct(format.ConvertedType_UINT_16), nil, 65535, 65536, uint16(0), "UINT_16"},
		{
			"INTEGER(16, true)", nil,
			&format.LogicalType{INTEGER: &format.IntType{BitWidth: 16, IsSigned: true}},
			32767, 32768, int16(-32768), "INT_16",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			se := readSE(format.Type_INT32, tt.cT, tt.lT, 0)

			got, err := ConvertValue(tt.inRange, se, raw)
			require.NoError(t, err)
			require.Equal(t, tt.inRange, got)

			got, err = ConvertValue(tt.outside, se, raw)
			require.ErrorIs(t, err, ErrUnrenderable)
			require.ErrorContains(t, err, tt.label)
			require.Equal(t, tt.outside, got)

			// The scan rejects exactly what the rendering reports, which is what the
			// mode promises: what raw reads out, raw writes back.
			_, err = StrToParquetTypeWithLogical(
				strconv.FormatInt(int64(tt.outside), 10), int32Type, tt.cT, tt.lT, 0, 0, raw,
			)
			require.ErrorContains(t, err, tt.label)

			// Interpreted mode wraps the value into the annotation's width, so it is
			// the mode that loses it; the cast stays as the substitution.
			got, err = ConvertValue(tt.outside, se)
			require.ErrorIs(t, err, ErrUnrenderable)
			require.ErrorContains(t, err, tt.label)
			require.Equal(t, tt.substitute, got)

			//nolint:staticcheck // the substitution must survive
			require.Equal(t, tt.substitute, convertForTest(tt.outside, se))
		})
	}
}

// TestConvertValueNoPhysicalType covers a schema element carrying no physical type. Raw
// rendering is a reading of that type and nothing else, so it reports one for any column;
// interpreted rendering reads it in one place only, the DECIMAL converter, which takes it
// by pointer and panicked rather than reporting anything.
func TestConvertValueNoPhysicalType(t *testing.T) {
	ct := format.ConvertedTypePtr

	decimals := []*format.SchemaElement{
		{ConvertedType: ct(format.ConvertedType_DECIMAL)},
		{LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{Precision: 9, Scale: 2}}},
	}
	for _, se := range decimals {
		for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
			got, err := ConvertValue(int32(123), se, WithValueMode(mode))
			require.ErrorIs(t, err, ErrInvalidSchemaElement, "%s", mode)
			require.NotErrorIs(t, err, ErrUnrenderable, "%s", mode)
			require.Equal(t, int32(123), got, "%s", mode)
		}
		//nolint:staticcheck // the substitution must survive
		require.Equal(t, int32(123), convertForTest(int32(123), se))
	}

	// Every other annotation renders what it always has: none of their converters read
	// the physical type, and a rendering that stopped would be a change of its own.
	others := []struct {
		name     string
		val      any
		se       *format.SchemaElement
		expected any
	}{
		{"nothing but a name", int32(7), &format.SchemaElement{}, int32(7)},
		{
			"DATE", int32(19723),
			&format.SchemaElement{LogicalType: &format.LogicalType{DATE: format.NewDateType()}},
			"2024-01-01",
		},
		{
			"TIME_MILLIS", int32(3600000),
			&format.SchemaElement{ConvertedType: ct(format.ConvertedType_TIME_MILLIS)},
			"01:00:00.000",
		},
		{
			"UINT_8", int32(200),
			&format.SchemaElement{ConvertedType: ct(format.ConvertedType_UINT_8)}, uint8(200),
		},
		{
			"UUID", string(make([]byte, common.UUIDByteLen)),
			&format.SchemaElement{LogicalType: &format.LogicalType{UUID: format.NewUUIDType()}},
			"00000000-0000-0000-0000-000000000000",
		},
	}

	for _, tt := range others {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ConvertValue(tt.val, tt.se)
			require.NoError(t, err)
			require.Equal(t, tt.expected, got)

			// Raw rendering has nothing to read the value as without the type.
			got, err = ConvertValue(tt.val, tt.se, WithValueMode(ValueModeRaw))
			require.ErrorIs(t, err, ErrInvalidSchemaElement)
			require.Equal(t, tt.val, got)
		})
	}
}

// TestConvertValueNoPhysicalTypeAcrossAnnotations sweeps the annotations a hand-built
// schema element can carry without a physical type. The DECIMAL converter dereferences it;
// the rest must render or report rather than panic.
func TestConvertValueNoPhysicalTypeAcrossAnnotations(t *testing.T) {
	ct := format.ConvertedTypePtr
	elements := []*format.SchemaElement{
		{},
		{ConvertedType: ct(format.ConvertedType_UTF8)},
		{ConvertedType: ct(format.ConvertedType_DATE)},
		{ConvertedType: ct(format.ConvertedType_TIME_MICROS)},
		{ConvertedType: ct(format.ConvertedType_TIMESTAMP_MILLIS)},
		{ConvertedType: ct(format.ConvertedType_INT_8)},
		{ConvertedType: ct(format.ConvertedType_UINT_64)},
		{ConvertedType: ct(format.ConvertedType_INTERVAL)},
		{ConvertedType: ct(format.ConvertedType_BSON)},
		{ConvertedType: ct(format.ConvertedType_DECIMAL)},
		{LogicalType: &format.LogicalType{STRING: format.NewStringType()}},
		{LogicalType: &format.LogicalType{UUID: format.NewUUIDType()}},
		{LogicalType: &format.LogicalType{FLOAT16: format.NewFloat16Type()}},
		{LogicalType: &format.LogicalType{GEOMETRY: format.NewGeometryType()}},
		{LogicalType: &format.LogicalType{GEOGRAPHY: format.NewGeographyType()}},
		{LogicalType: &format.LogicalType{BSON: format.NewBsonType()}},
		{LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 16, IsSigned: true}}},
		{LogicalType: &format.LogicalType{DECIMAL: &format.DecimalType{Precision: 9, Scale: 2}}},
	}

	for _, se := range elements {
		for _, val := range []any{int32(1), int64(1), string(make([]byte, common.UUIDByteLen)), 1.5} {
			for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
				require.NotPanics(t, func() {
					_, _ = ConvertValue(val, se, WithValueMode(mode))
				})
				require.NotPanics(t, func() {
					//nolint:staticcheck // the deprecated path must not panic either
					_ = convertForTest(val, se)
				})
			}
		}
	}
}

// TestConvertValueRawTextBytes covers a text column whose value arrives as []byte rather
// than string. Raw mode promises the rendering writes back as it was read, and []byte goes
// through a JSON encoder as base64, which the raw write path would store as its own text.
func TestConvertValueRawTextBytes(t *testing.T) {
	for _, annotation := range []string{"UTF8", "ENUM", "JSON", "STRING"} {
		t.Run(annotation, func(t *testing.T) {
			var se *format.SchemaElement
			switch annotation {
			case "UTF8":
				se = readSE(format.Type_BYTE_ARRAY, format.ConvertedTypePtr(format.ConvertedType_UTF8), nil, 0)
			case "ENUM":
				se = readSE(format.Type_BYTE_ARRAY, format.ConvertedTypePtr(format.ConvertedType_ENUM), nil, 0)
			case "JSON":
				se = readSE(format.Type_BYTE_ARRAY, format.ConvertedTypePtr(format.ConvertedType_JSON), nil, 0)
			case "STRING":
				se = readSE(format.Type_BYTE_ARRAY, nil, &format.LogicalType{STRING: format.NewStringType()}, 0)
			}

			for _, val := range []any{"hello", []byte("hello")} {
				rendered, err := ConvertValue(val, se, WithValueMode(ValueModeRaw))
				require.NoError(t, err, "%T", val)
				require.Equal(t, "hello", rendered, "%T", val)

				encoded, err := json.Marshal(rendered)
				require.NoError(t, err)
				require.JSONEq(t, `"hello"`, string(encoded), "%T", val)

				// And it scans back to the bytes it was read from.
				pT := format.Type_BYTE_ARRAY
				back, err := StrToParquetTypeWithLogical("hello", &pT, se.ConvertedType, se.LogicalType, 0, 0, WithValueMode(ValueModeRaw))
				require.NoError(t, err)
				require.Equal(t, "hello", back)
			}
		})
	}
}

// TestConvertValueUnsignedUpperHalf pins the readings of a UINT_32 or UINT_64 value above
// the signed maximum, which parquet stores as a negative physical value. Interpreted mode
// renders the unsigned number; raw mode carries the physical one, since that is what writes
// back. Neither is reported: the value is one the column holds.
func TestConvertValueUnsignedUpperHalf(t *testing.T) {
	tests := []struct {
		name        string
		pT          format.Type
		cT          format.ConvertedType
		bitWidth    int8
		val         any
		interpreted any
		raw         any
	}{
		{"UINT_64 max", format.Type_INT64, format.ConvertedType_UINT_64, 64, int64(-1), uint64(1<<64 - 1), int64(-1)},
		{"UINT_64 above MaxInt64", format.Type_INT64, format.ConvertedType_UINT_64, 64, int64(-2), uint64(1<<64 - 2), int64(-2)},
		{"UINT_32 max", format.Type_INT32, format.ConvertedType_UINT_32, 32, int32(-1), uint32(1<<32 - 1), int32(-1)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for spelling, se := range map[string]*format.SchemaElement{
				"converted": readSE(tt.pT, format.ConvertedTypePtr(tt.cT), nil, 0),
				"logical":   readSE(tt.pT, nil, &format.LogicalType{INTEGER: &format.IntType{BitWidth: tt.bitWidth}}, 0),
			} {
				got, err := ConvertValue(tt.val, se)
				require.NoError(t, err, spelling)
				require.Equal(t, tt.interpreted, got, spelling)

				got, err = ConvertValue(tt.val, se, WithValueMode(ValueModeRaw))
				require.NoError(t, err, spelling)
				require.Equal(t, tt.raw, got, spelling)
			}
		})
	}
}

// TestConvertValueDecimalPrecisionUnchecked pins that DECIMAL precision, the maximum number
// of digits the annotation declares, is not what "a value the column's annotation cannot
// hold" covers: the checks are on the width a physical type or schema element fixes, which
// precision is not. A DECIMAL(2,0) holding 123 renders its digits rather than being
// reported. Changing that is a decision this test is here to make deliberate.
func TestConvertValueDecimalPrecisionUnchecked(t *testing.T) {
	se := readSE(format.Type_INT32, nil, &format.LogicalType{
		DECIMAL: &format.DecimalType{Precision: 2, Scale: 0},
	}, 0)

	rendered, err := ConvertValue(int32(123), se)
	require.NoError(t, err)
	require.Equal(t, json.Number("123"), rendered)
}

func TestValidateTextUTF8WrongType(t *testing.T) {
	se := readSE(format.Type_BYTE_ARRAY, format.ConvertedTypePtr(format.ConvertedType_UTF8), nil, 0)
	_, err := ConvertValue(42, se, WithEnforceUTF8(true))
	require.ErrorIs(t, err, ErrUnrenderable)
	require.ErrorContains(t, err, "not a string or bytes")
}

func TestValidateTextUTF8ErrorContext(t *testing.T) {
	se := readSE(format.Type_BYTE_ARRAY, format.ConvertedTypePtr(format.ConvertedType_UTF8), nil, 0)
	_, err := ConvertValue("valid-prefix-\xff-and-more-than-eight-bytes", se, WithEnforceUTF8(true))
	require.ErrorIs(t, err, ErrUnrenderable)
	require.ErrorContains(t, err, "invalid UTF-8 at byte 13 near ff2d616e642d6d6f")
	require.NotContains(t, err.Error(), "re-than-eight")
	require.Equal(t, len("valid UTF-8"), firstInvalidUTF8([]byte("valid UTF-8")))
}

// TestValueBytes covers the representations a byte-backed column accepts.
func TestValueBytes(t *testing.T) {
	type namedBytes []byte
	type namedString string

	testCases := []struct {
		name  string
		value any
		want  []byte
		ok    bool
	}{
		{name: "bytes", value: []byte("hi"), want: []byte("hi"), ok: true},
		{name: "string", value: "hi", want: []byte("hi"), ok: true},
		{name: "named bytes", value: namedBytes("hi"), want: []byte("hi"), ok: true},
		{name: "named string", value: namedString("hi"), want: []byte("hi"), ok: true},
		{name: "a number is not bytes", value: 42},
		{name: "nil is not bytes", value: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := valueBytes(tc.value)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// TestValueInteger covers the representations an INT32 or INT64 column accepts.
func TestValueInteger(t *testing.T) {
	type namedInt32 int32
	type namedInt64 int64

	testCases := []struct {
		name   string
		value  any
		want32 int32
		ok32   bool
		want64 int64
		ok64   bool
	}{
		{name: "int32", value: int32(-7), want32: -7, ok32: true},
		{name: "named int32", value: namedInt32(-7), want32: -7, ok32: true},
		{name: "int64", value: int64(-7), want64: -7, ok64: true},
		{name: "named int64", value: namedInt64(-7), want64: -7, ok64: true},
		{name: "a narrower integer is neither", value: int16(-7)},
		{name: "a string is neither", value: "7"},
		{name: "nil is neither", value: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got32, ok := valueInt32(tc.value)
			require.Equal(t, tc.ok32, ok)
			require.Equal(t, tc.want32, got32)
			got64, ok := valueInt64(tc.value)
			require.Equal(t, tc.ok64, ok)
			require.Equal(t, tc.want64, got64)
		})
	}
}

// TestConvertValueNamedIntegers pins that named int32 and int64 values convert as built-ins and keep their type on pass-through.
func TestConvertValueNamedIntegers(t *testing.T) {
	type cents int32
	type ticks int64
	ct := format.ConvertedTypePtr
	integer := createIntegerLogicalType
	timeOf := func(unit *format.TimeUnit) *format.LogicalType {
		return &format.LogicalType{TIME: &format.TimeType{Unit: unit}}
	}
	timestampOf := func(unit *format.TimeUnit) *format.LogicalType {
		return &format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: unit}}
	}
	millis := &format.TimeUnit{MILLIS: format.NewMilliSeconds()}
	micros := &format.TimeUnit{MICROS: format.NewMicroSeconds()}
	nanos := &format.TimeUnit{NANOS: format.NewNanoSeconds()}
	decimal := &format.LogicalType{DECIMAL: &format.DecimalType{Precision: 9, Scale: 2}}
	decimalSE := func(pT format.Type, cT *format.ConvertedType, lT *format.LogicalType) *format.SchemaElement {
		se := readSE(pT, cT, lT, 0)
		se.Precision, se.Scale = common.ToPtr(int32(9)), common.ToPtr(int32(2))
		return se
	}

	int32Columns := []struct {
		name string
		se   *format.SchemaElement
		vals []int32
	}{
		{"unannotated", readSE(format.Type_INT32, nil, nil, 0), []int32{256}},
		{"converted DECIMAL", decimalSE(format.Type_INT32, ct(format.ConvertedType_DECIMAL), nil), []int32{256, -256}},
		{"logical DECIMAL", decimalSE(format.Type_INT32, nil, decimal), []int32{256, -256}},
		{"converted DATE", readSE(format.Type_INT32, ct(format.ConvertedType_DATE), nil, 0), []int32{19723}},
		{"logical DATE", readSE(format.Type_INT32, nil, &format.LogicalType{DATE: format.NewDateType()}, 0), []int32{19723}},
		{"converted TIME_MILLIS", readSE(format.Type_INT32, ct(format.ConvertedType_TIME_MILLIS), nil, 0), []int32{3723004}},
		{"logical TIME(MILLIS)", readSE(format.Type_INT32, nil, timeOf(millis), 0), []int32{3723004}},
		{"converted INT_8", readSE(format.Type_INT32, ct(format.ConvertedType_INT_8), nil, 0), []int32{-128, 128}},
		{"converted INT_16", readSE(format.Type_INT32, ct(format.ConvertedType_INT_16), nil, 0), []int32{-32768, 32768}},
		{"converted INT_32", readSE(format.Type_INT32, ct(format.ConvertedType_INT_32), nil, 0), []int32{-1}},
		{"converted UINT_8", readSE(format.Type_INT32, ct(format.ConvertedType_UINT_8), nil, 0), []int32{255, 256}},
		{"converted UINT_16", readSE(format.Type_INT32, ct(format.ConvertedType_UINT_16), nil, 0), []int32{65535, -1}},
		{"converted UINT_32", readSE(format.Type_INT32, ct(format.ConvertedType_UINT_32), nil, 0), []int32{-1}},
		{"logical INTEGER(8, true)", readSE(format.Type_INT32, nil, integer(8, true), 0), []int32{-128, 128}},
		{"logical INTEGER(16, false)", readSE(format.Type_INT32, nil, integer(16, false), 0), []int32{65535, 65536}},
		{"logical INTEGER(32, true)", readSE(format.Type_INT32, nil, integer(32, true), 0), []int32{-1}},
		{"logical INTEGER(32, false)", readSE(format.Type_INT32, nil, integer(32, false), 0), []int32{-1}},
	}
	int64Columns := []struct {
		name string
		se   *format.SchemaElement
		vals []int64
	}{
		{"unannotated", readSE(format.Type_INT64, nil, nil, 0), []int64{256}},
		{"converted DECIMAL", decimalSE(format.Type_INT64, ct(format.ConvertedType_DECIMAL), nil), []int64{256, -256}},
		{"logical DECIMAL", decimalSE(format.Type_INT64, nil, decimal), []int64{256, -256}},
		{"converted TIME_MICROS", readSE(format.Type_INT64, ct(format.ConvertedType_TIME_MICROS), nil, 0), []int64{3723004005}},
		{"logical TIME(MICROS)", readSE(format.Type_INT64, nil, timeOf(micros), 0), []int64{3723004005}},
		{"logical TIME(NANOS)", readSE(format.Type_INT64, nil, timeOf(nanos), 0), []int64{3723004005006}},
		{"converted TIMESTAMP_MILLIS", readSE(format.Type_INT64, ct(format.ConvertedType_TIMESTAMP_MILLIS), nil, 0), []int64{1700000000123}},
		{"converted TIMESTAMP_MICROS", readSE(format.Type_INT64, ct(format.ConvertedType_TIMESTAMP_MICROS), nil, 0), []int64{1700000000123456}},
		{"logical TIMESTAMP(MILLIS)", readSE(format.Type_INT64, nil, timestampOf(millis), 0), []int64{1700000000123}},
		{"logical TIMESTAMP(MICROS)", readSE(format.Type_INT64, nil, timestampOf(micros), 0), []int64{1700000000123456}},
		{"logical TIMESTAMP(NANOS)", readSE(format.Type_INT64, nil, timestampOf(nanos), 0), []int64{1700000000123456789}},
		{"converted INT_64", readSE(format.Type_INT64, ct(format.ConvertedType_INT_64), nil, 0), []int64{-1}},
		{"converted UINT_64", readSE(format.Type_INT64, ct(format.ConvertedType_UINT_64), nil, 0), []int64{-1}},
		{"logical INTEGER(64, true)", readSE(format.Type_INT64, nil, integer(64, true), 0), []int64{-1}},
		{"logical INTEGER(64, false)", readSE(format.Type_INT64, nil, integer(64, false), 0), []int64{-1}},
	}

	// == compares types too, so only a pass-through equals the built-in input, and then the named value must come back.
	expected := func(want, builtin, named any) any {
		if want == builtin {
			return named
		}
		return want
	}
	// The named value must render, and fail, as the built-in one does.
	sameAsBuiltin := func(t *testing.T, builtin, named any, se *format.SchemaElement) {
		t.Helper()
		for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
			want, wantErr := ConvertValue(builtin, se, WithValueMode(mode))
			got, err := ConvertValue(named, se, WithValueMode(mode))
			require.Equal(t, expected(want, builtin, named), got, "%v in %s mode", builtin, mode)
			if wantErr == nil {
				require.NoError(t, err, "%v in %s mode", builtin, mode)
			} else {
				require.EqualError(t, err, wantErr.Error(), "%v in %s mode", builtin, mode)
			}
		}
		//nolint:staticcheck // the deprecated wrapper shares the interpreted rendering
		want := convertForTest(builtin, se)
		//nolint:staticcheck // the deprecated wrapper shares the interpreted rendering
		require.Equal(t, expected(want, builtin, named), convertForTest(named, se))
	}

	for _, tc := range int32Columns {
		t.Run("INT32/"+tc.name, func(t *testing.T) {
			for _, v := range tc.vals {
				sameAsBuiltin(t, v, cents(v), tc.se)
			}
		})
	}
	for _, tc := range int64Columns {
		t.Run("INT64/"+tc.name, func(t *testing.T) {
			for _, v := range tc.vals {
				sameAsBuiltin(t, v, ticks(v), tc.se)
			}
		})
	}

	t.Run("issue example", func(t *testing.T) {
		got, err := ConvertValue(cents(256), decimalSE(format.Type_INT32, ct(format.ConvertedType_DECIMAL), nil))
		require.NoError(t, err)
		require.Equal(t, json.Number("2.56"), got)
	})
}

func TestLogicalBinaryAnnotations(t *testing.T) {
	text := &format.LogicalType{STRING: format.NewStringType()}
	bsonType := &format.LogicalType{BSON: format.NewBsonType()}
	require.False(t, IsTextAnnotated(common.ToPtr(format.ConvertedType_UTF8), bsonType))
	require.False(t, isBSONAnnotated(common.ToPtr(format.ConvertedType_BSON), text))
}

func TestValidateTextValues(t *testing.T) {
	for _, ct := range []format.ConvertedType{format.ConvertedType_UTF8, format.ConvertedType_JSON, format.ConvertedType_ENUM} {
		se := readSE(format.Type_BYTE_ARRAY, &ct, nil, 0)
		require.NoError(t, ValidateTextValues(se, []any{nil, "", []byte("世界")}))
		require.ErrorIs(t, ValidateTextValues(se, []any{"ok", "\xff"}), ErrUnrenderable)
	}
	require.NoError(t, ValidateTextValues(&format.SchemaElement{}, []any{[]byte{0xff}}))
}

func TestUTF8IncompatiblePhysicalType(t *testing.T) {
	for _, se := range []*format.SchemaElement{
		readSE(format.Type_INT32, nil, &format.LogicalType{STRING: format.NewStringType()}, 0),
		readSE(format.Type_INT32, format.ConvertedTypePtr(format.ConvertedType_UTF8), nil, 0),
	} {
		require.NoError(t, ValidateTextValues(se, []any{int32(42)}))
		for _, mode := range []ValueMode{ValueModeInterpreted, ValueModeRaw} {
			got, err := ConvertValue(int32(42), se, WithValueMode(mode), WithEnforceUTF8(true))
			require.NoError(t, err)
			require.Equal(t, int32(42), got)
		}
	}
}
