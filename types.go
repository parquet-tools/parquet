package parquet

import (
	"time"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/schema"
	itypes "github.com/parquet-tools/parquet/internal/types"
)

// Variant represents a Parquet VARIANT binary value with its metadata and payload bytes.
type Variant = itypes.Variant

// ValueConfig holds options governing logical value conversion and parsing.
type ValueConfig = itypes.ValueConfig

// ValueMode controls whether logical values are interpreted or treated as raw physical values.
type ValueMode = itypes.ValueMode

// GeospatialConfig controls how GEOMETRY and GEOGRAPHY WKB values are rendered and parsed.
type GeospatialConfig = itypes.GeospatialConfig

// GeospatialOption configures a GeospatialConfig.
type GeospatialOption = itypes.GeospatialOption

// GeospatialJSONMode selects the textual/JSON format for GEOMETRY and GEOGRAPHY values.
type GeospatialJSONMode = itypes.GeospatialJSONMode

// GeospatialReprojector transforms a GeoJSON geometry from its source CRS.
type GeospatialReprojector = itypes.GeospatialReprojector

// BoundingBoxCalculator computes Parquet geospatial bounding box statistics over WKB geometries.
type BoundingBoxCalculator = itypes.BoundingBoxCalculator

const (
	// ValueModeInterpreted parses and renders logical types in their canonical textual forms.
	ValueModeInterpreted ValueMode = itypes.ValueModeInterpreted
	// ValueModeRaw parses and renders raw physical values (base64 for byte-backed columns).
	ValueModeRaw ValueMode = itypes.ValueModeRaw

	// GeospatialModeHex renders geospatial values as WKB hex with CRS metadata.
	GeospatialModeHex GeospatialJSONMode = itypes.GeospatialModeHex
	// GeospatialModeBase64 renders geospatial values as base64 WKB with CRS metadata.
	GeospatialModeBase64 GeospatialJSONMode = itypes.GeospatialModeBase64
	// GeospatialModeGeoJSON renders geospatial values as GeoJSON geometries.
	GeospatialModeGeoJSON GeospatialJSONMode = itypes.GeospatialModeGeoJSON
	// GeospatialModeHybrid renders both GeoJSON and raw WKB representations.
	GeospatialModeHybrid GeospatialJSONMode = itypes.GeospatialModeHybrid

	// WKBPoint identifies a WKB Point geometry.
	WKBPoint = itypes.WKBPoint
	// WKBLineString identifies a WKB LineString geometry.
	WKBLineString = itypes.WKBLineString
	// WKBPolygon identifies a WKB Polygon geometry.
	WKBPolygon = itypes.WKBPolygon
	// WKBMultiPoint identifies a WKB MultiPoint geometry.
	WKBMultiPoint = itypes.WKBMultiPoint
	// WKBMultiLineString identifies a WKB MultiLineString geometry.
	WKBMultiLineString = itypes.WKBMultiLineString
	// WKBMultiPolygon identifies a WKB MultiPolygon geometry.
	WKBMultiPolygon = itypes.WKBMultiPolygon
	// WKBGeometryCollection identifies a WKB GeometryCollection geometry.
	WKBGeometryCollection = itypes.WKBGeometryCollection

	// JULIAN_DAY_OF_EPOCH is the Julian day number of the Unix epoch (1970-01-01).
	JULIAN_DAY_OF_EPOCH = itypes.JULIAN_DAY_OF_EPOCH
	// MICROS_PER_DAY is the number of microseconds in a day.
	MICROS_PER_DAY = itypes.MICROS_PER_DAY
)

var (
	// ErrInvalidSchemaElement reports a malformed or incomplete Parquet SchemaElement.
	ErrInvalidSchemaElement = itypes.ErrInvalidSchemaElement
	// ErrUnrenderable reports a column value that cannot be rendered under the active options.
	ErrUnrenderable = itypes.ErrUnrenderable
	// ErrUnsupportedValueMode reports an unknown ValueMode.
	ErrUnsupportedValueMode = itypes.ErrUnsupportedValueMode

	// DefaultGeospatialConfig returns a GeospatialConfig with default settings.
	DefaultGeospatialConfig = itypes.DefaultGeospatialConfig
	// NewGeospatialConfig creates a GeospatialConfig modified by opts.
	NewGeospatialConfig = itypes.NewGeospatialConfig
	// NewBoundingBoxCalculator creates a new BoundingBoxCalculator.
	NewBoundingBoxCalculator = itypes.NewBoundingBoxCalculator
	// WithGeometryJSONMode sets the JSON mode for GEOMETRY columns.
	WithGeometryJSONMode = itypes.WithGeometryJSONMode
	// WithGeographyJSONMode sets the JSON mode for GEOGRAPHY columns.
	WithGeographyJSONMode = itypes.WithGeographyJSONMode
	// WithGeospatialCoordinatePrecision rounds GeoJSON coordinates to precision decimal places.
	WithGeospatialCoordinatePrecision = itypes.WithGeospatialCoordinatePrecision
	// WithGeospatialGeoJSONAsFeature wraps GeoJSON geometries in a Feature object.
	WithGeospatialGeoJSONAsFeature = itypes.WithGeospatialGeoJSONAsFeature
	// WithGeospatialHybridRawBase64 encodes raw WKB as base64 in hybrid mode.
	WithGeospatialHybridRawBase64 = itypes.WithGeospatialHybridRawBase64
	// WithGeospatialReprojector registers a custom GeoJSON CRS reprojector.
	WithGeospatialReprojector = itypes.WithGeospatialReprojector

	// AnyToVariant encodes an arbitrary Go value into a Parquet VARIANT.
	AnyToVariant = itypes.AnyToVariant
	// ConvertVariantValue decodes a Parquet VARIANT into Go values.
	ConvertVariantValue = itypes.ConvertVariantValue
	// ReconstructVariant combines shredded VARIANT typed values with binary fallback bytes.
	ReconstructVariant = itypes.ReconstructVariant
	// MergeVariantWithTypedValue merges a shredded typed value into VARIANT value bytes.
	MergeVariantWithTypedValue = itypes.MergeVariantWithTypedValue
	// EncodeGoValueAsVariant encodes a Go value as VARIANT value bytes.
	EncodeGoValueAsVariant = itypes.EncodeGoValueAsVariant
	// EncodeGoValueAsVariantWithMetadata encodes a Go value against an existing VARIANT metadata dictionary.
	EncodeGoValueAsVariantWithMetadata = itypes.EncodeGoValueAsVariantWithMetadata
	// EncodeVariantMetadata encodes a VARIANT metadata dictionary.
	EncodeVariantMetadata = itypes.EncodeVariantMetadata
	// EncodeVariantMetadataSorted encodes a sorted VARIANT metadata dictionary and field-ID map.
	EncodeVariantMetadataSorted = itypes.EncodeVariantMetadataSorted
	// EncodeVariantNull encodes a VARIANT null value.
	EncodeVariantNull = itypes.EncodeVariantNull
	// EncodeVariantBool encodes a VARIANT boolean value.
	EncodeVariantBool = itypes.EncodeVariantBool
	// EncodeVariantInt8 encodes a VARIANT int8 value.
	EncodeVariantInt8 = itypes.EncodeVariantInt8
	// EncodeVariantInt16 encodes a VARIANT int16 value.
	EncodeVariantInt16 = itypes.EncodeVariantInt16
	// EncodeVariantInt32 encodes a VARIANT int32 value.
	EncodeVariantInt32 = itypes.EncodeVariantInt32
	// EncodeVariantInt64 encodes a VARIANT int64 value.
	EncodeVariantInt64 = itypes.EncodeVariantInt64
	// EncodeVariantFloat encodes a VARIANT float32 value.
	EncodeVariantFloat = itypes.EncodeVariantFloat
	// EncodeVariantDouble encodes a VARIANT float64 value.
	EncodeVariantDouble = itypes.EncodeVariantDouble
	// EncodeVariantString encodes a VARIANT string value.
	EncodeVariantString = itypes.EncodeVariantString
	// EncodeVariantArray encodes a VARIANT array from encoded element bytes.
	EncodeVariantArray = itypes.EncodeVariantArray
	// EncodeVariantObject encodes a VARIANT object from field IDs and encoded value bytes.
	EncodeVariantObject = itypes.EncodeVariantObject

	// ConvertBSONLogicalValue renders a BSON value to canonical Extended JSON.
	ConvertBSONLogicalValue = itypes.ConvertBSONLogicalValue
	// ConvertDateLogicalValue renders a Parquet DATE int32 to an ISO-8601 date string.
	ConvertDateLogicalValue = itypes.ConvertDateLogicalValue
	// ConvertFloat16LogicalValue renders a Parquet FLOAT16 value.
	ConvertFloat16LogicalValue = itypes.ConvertFloat16LogicalValue
	// ConvertGeographyLogicalValue renders a Parquet GEOGRAPHY WKB value.
	ConvertGeographyLogicalValue = itypes.ConvertGeographyLogicalValue
	// ConvertGeometryLogicalValue renders a Parquet GEOMETRY WKB value.
	ConvertGeometryLogicalValue = itypes.ConvertGeometryLogicalValue
	// ConvertIntegerLogicalValue converts a Parquet integer value according to its IntType annotation.
	ConvertIntegerLogicalValue = itypes.ConvertIntegerLogicalValue
	// ConvertTimeLogicalValue renders a Parquet TIME value.
	ConvertTimeLogicalValue = itypes.ConvertTimeLogicalValue
	// ConvertTimestampValue renders a Parquet TIMESTAMP value.
	ConvertTimestampValue = itypes.ConvertTimestampValue
	// ConvertUUIDValue renders a 16-byte Parquet UUID value as a canonical hyphenated string.
	ConvertUUIDValue = itypes.ConvertUUIDValue

	// Float32ToFloat16 encodes a float32 as a 2-byte IEEE 754 binary16 byte slice.
	Float32ToFloat16 = itypes.Float32ToFloat16
	// TimeToINT96 encodes a time.Time to a 12-byte INT96 byte slice.
	TimeToINT96 = itypes.TimeToINT96
	// IntervalToString formats a 12-byte Parquet INTERVAL byte slice.
	IntervalToString = itypes.IntervalToString
	// JSONMapKeyValue converts a JSON object key string to a Parquet map key value.
	JSONMapKeyValue = itypes.JSONMapKeyValue
	// ParquetTypeToGoReflectType returns the Go reflect.Type for a Parquet physical and repetition type.
	ParquetTypeToGoReflectType = itypes.ParquetTypeToGoReflectType
	// ParseDateString parses an ISO-8601 date string into days since Unix epoch.
	ParseDateString = itypes.ParseDateString
	// ParseFloat16String parses a numeric string into a 2-byte FLOAT16 byte slice.
	ParseFloat16String = itypes.ParseFloat16String
	// ParseINT96String parses a timestamp or integer string into a 12-byte INT96 byte slice.
	ParseINT96String = itypes.ParseINT96String
	// ParseIntervalString parses an interval string into a 12-byte INTERVAL byte slice.
	ParseIntervalString = itypes.ParseIntervalString
	// ParseTimeString parses a clock string into time units since midnight.
	ParseTimeString = itypes.ParseTimeString
	// TIMESTAMP_MICROSToISO8601 formats microsecond timestamps as ISO-8601 strings.
	TIMESTAMP_MICROSToISO8601 = itypes.TIMESTAMP_MICROSToISO8601
	// TIMESTAMP_MICROSToTime converts microsecond timestamps to time.Time.
	TIMESTAMP_MICROSToTime = itypes.TIMESTAMP_MICROSToTime
	// TIMESTAMP_MILLISToISO8601 formats millisecond timestamps as ISO-8601 strings.
	TIMESTAMP_MILLISToISO8601 = itypes.TIMESTAMP_MILLISToISO8601
	// TIMESTAMP_MILLISToTime converts millisecond timestamps to time.Time.
	TIMESTAMP_MILLISToTime = itypes.TIMESTAMP_MILLISToTime
	// TIMESTAMP_NANOSToISO8601 formats nanosecond timestamps as ISO-8601 strings.
	TIMESTAMP_NANOSToISO8601 = itypes.TIMESTAMP_NANOSToISO8601
	// TIMESTAMP_NANOSToTime converts nanosecond timestamps to time.Time.
	TIMESTAMP_NANOSToTime = itypes.TIMESTAMP_NANOSToTime
	// TIME_MICROSToTimeFormat formats microsecond times as HH:MM:SS.ffffff.
	TIME_MICROSToTimeFormat = itypes.TIME_MICROSToTimeFormat
	// TIME_MILLISToTimeFormat formats millisecond times as HH:MM:SS.mmm.
	TIME_MILLISToTimeFormat = itypes.TIME_MILLISToTimeFormat
	// TimeToTIMESTAMP_MICROS encodes the instant if adjustedToUTC or the wall clock otherwise, wrapping strconv.ErrRange on overflow.
	TimeToTIMESTAMP_MICROS = itypes.TimeToTIMESTAMP_MICROS
	// TimeToTIMESTAMP_MILLIS encodes the instant if adjustedToUTC or the wall clock otherwise, wrapping strconv.ErrRange on overflow.
	TimeToTIMESTAMP_MILLIS = itypes.TimeToTIMESTAMP_MILLIS
	// TimeToTIMESTAMP_NANOS encodes the instant if adjustedToUTC or the wall clock otherwise, wrapping strconv.ErrRange on overflow.
	TimeToTIMESTAMP_NANOS = itypes.TimeToTIMESTAMP_NANOS
	// TimeToTIME_MICROS converts time.Time to microseconds since midnight.
	TimeToTIME_MICROS = itypes.TimeToTIME_MICROS
	// TimeToTIME_MILLIS converts time.Time to milliseconds since midnight.
	TimeToTIME_MILLIS = itypes.TimeToTIME_MILLIS
	// WKBGeometryType extracts the base WKB geometry type code from WKB bytes.
	WKBGeometryType = itypes.WKBGeometryType
)

// NewValueConfig builds a ValueConfig with default values modified by opts.
func NewValueConfig(opts ...ValueOption) *ValueConfig {
	return itypes.NewValueConfig(collectValueOpts(opts)...)
}

// ConvertValue renders a Parquet column value according to its SchemaElement and options.
func ConvertValue(val any, se *format.SchemaElement, opts ...ValueOption) (any, error) {
	return itypes.ConvertValue(val, se, collectValueOpts(opts)...)
}

// StrToParquetTypeWithLogical scans a string to a Parquet physical value honoring its logical type.
func StrToParquetTypeWithLogical(s string, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType, length, scale int32, opts ...ValueOption) (any, error) {
	v, err := itypes.StrToParquetTypeWithLogical(s, pT, cT, lT, int(length), int(scale), collectValueOpts(opts)...)
	return physicalValue(v, pT, cT, lT), err
}

// DecodeINT96 decodes a 12-byte INT96 timestamp from either a string or []byte.
func DecodeINT96[T ~string | ~[]byte](int96 T) (time.Time, error) {
	return itypes.DecodeINT96(int96)
}

// FormatDecimalBytes formats a big-endian two's-complement decimal from either a string or []byte.
func FormatDecimalBytes[T ~string | ~[]byte](raw T, precision, scale int32) string {
	return itypes.FormatDecimalBytes(raw, int(precision), int(scale))
}

// FormatInterval formats a 12-byte Parquet INTERVAL from either a string or []byte.
func FormatInterval[T ~string | ~[]byte](interval T) string {
	return itypes.FormatInterval(interval)
}

// INT96ToTime decodes a 12-byte INT96 timestamp to UTC.
func INT96ToTime[T ~string | ~[]byte](int96 T) (time.Time, error) { return DecodeINT96(int96) }

// StrToParquetType parses a string into a physical Parquet value.
func StrToParquetType(s string, pT *format.Type, cT *format.ConvertedType, length, scale int32) (any, error) {
	v, err := itypes.StrToParquetType(s, pT, cT, int(length), int(scale))
	return physicalValue(v, pT, cT, nil), err
}

// InterfaceToParquetType converts a Go value to its physical Parquet representation.
func InterfaceToParquetType(src any, pT *format.Type) (any, error) {
	v, err := itypes.InterfaceToParquetType(src, pT)
	return physicalValue(v, pT, nil, nil), err
}

// InterfaceToParquetTypeWithLogical converts a Go value with logical bounds checks.
func InterfaceToParquetTypeWithLogical(src any, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType) (any, error) {
	v, err := itypes.InterfaceToParquetTypeWithLogical(src, pT, cT, lT)
	return physicalValue(v, pT, cT, lT), err
}

// The writer stores byte sequences as immutable strings for dictionary lookup.
func physicalValue(v any, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType) any {
	s, ok := v.(string)
	if !ok || pT == nil || !schema.IsByteBacked(*pT) {
		return v
	}
	if schema.IsText(&format.SchemaElement{Type: pT, ConvertedType: cT, LogicalType: lT}) {
		return s
	}
	return []byte(s)
}

// ConvertDecimalValue renders a Parquet DECIMAL value to a string.
func ConvertDecimalValue(val any, pT *format.Type, precision, scale int32) any {
	return itypes.ConvertDecimalValue(val, pT, int(precision), int(scale))
}

// DECIMAL_BYTE_ARRAY_ToString formats a big-endian two's-complement decimal byte slice.
func DECIMAL_BYTE_ARRAY_ToString(raw []byte, precision, scale int32) string {
	return itypes.DECIMAL_BYTE_ARRAY_ToString(raw, int(precision), int(scale))
}

// DECIMAL_INT_ToString formats an integer-backed decimal with the given precision and scale.
func DECIMAL_INT_ToString(dec int64, precision, scale int32) string {
	return itypes.DECIMAL_INT_ToString(dec, int(precision), int(scale))
}

// StrIntToBinary converts a decimal integer string to fixed-width binary bytes.
func StrIntToBinary(num, order string, length int32, signed bool) []byte {
	return itypes.StrIntToBinary(num, order, int(length), signed)
}
