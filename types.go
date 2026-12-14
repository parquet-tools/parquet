package parquet

import (
	"time"

	itypes "github.com/parquet-tools/parquet/internal/types"
)

// Variant represents a Parquet VARIANT binary pair (metadata dictionary and encoded value).
type Variant = itypes.Variant

// ValueMode selects how text-based writers and converters interpret logical values.
type ValueMode = itypes.ValueMode

const (
	// ValueModeInterpreted uses canonical text representations (ISO timestamps, decimal strings, etc.).
	ValueModeInterpreted = itypes.ValueModeInterpreted
	// ValueModeRaw uses raw physical values (base64 for byte-backed values).
	ValueModeRaw = itypes.ValueModeRaw
)

// ValueOption configures ValueConfig.
type ValueOption = itypes.ValueOption

// GeospatialConfig configures JSON rendering of GEOMETRY and GEOGRAPHY values.
type GeospatialConfig = itypes.GeospatialConfig

// GeospatialOption configures a GeospatialConfig.
type GeospatialOption = itypes.GeospatialOption

// GeospatialJSONMode selects how geospatial values are rendered in JSON output.
type GeospatialJSONMode = itypes.GeospatialJSONMode

// GeospatialReprojector transforms GeoJSON coordinates for custom CRS values.
type GeospatialReprojector = itypes.GeospatialReprojector

const (
	// GeospatialModeHex renders geospatial values as WKB hex strings.
	GeospatialModeHex = itypes.GeospatialModeHex
	// GeospatialModeGeoJSON renders geospatial values as GeoJSON objects.
	GeospatialModeGeoJSON = itypes.GeospatialModeGeoJSON
	// GeospatialModeHybrid renders GeoJSON alongside raw WKB data.
	GeospatialModeHybrid = itypes.GeospatialModeHybrid
)

// Exported type conversion error sentinels.
var (
	ErrUnsupportedValueMode = itypes.ErrUnsupportedValueMode
	ErrUnrenderable         = itypes.ErrUnrenderable
	ErrInvalidSchemaElement = itypes.ErrInvalidSchemaElement
)

// Exported geospatial configuration constructors and options.
var (
	DefaultGeospatialConfig           = itypes.DefaultGeospatialConfig
	NewGeospatialConfig               = itypes.NewGeospatialConfig
	WithGeometryJSONMode              = itypes.WithGeometryJSONMode
	WithGeographyJSONMode             = itypes.WithGeographyJSONMode
	WithGeospatialCoordinatePrecision = itypes.WithGeospatialCoordinatePrecision
	WithGeospatialGeoJSONAsFeature    = itypes.WithGeospatialGeoJSONAsFeature
	WithGeospatialHybridRawBase64     = itypes.WithGeospatialHybridRawBase64
	WithGeospatialReprojector         = itypes.WithGeospatialReprojector
)

// Exported Variant encoding and decoding helpers.
var (
	AnyToVariant                       = itypes.AnyToVariant
	ConvertVariantValue                = itypes.ConvertVariantValue
	ReconstructVariant                 = itypes.ReconstructVariant
	MergeVariantWithTypedValue         = itypes.MergeVariantWithTypedValue
	EncodeGoValueAsVariant             = itypes.EncodeGoValueAsVariant
	EncodeGoValueAsVariantWithMetadata = itypes.EncodeGoValueAsVariantWithMetadata
	EncodeVariantMetadata              = itypes.EncodeVariantMetadata
	EncodeVariantMetadataSorted        = itypes.EncodeVariantMetadataSorted
	EncodeVariantNull                  = itypes.EncodeVariantNull
	EncodeVariantBool                  = itypes.EncodeVariantBool
	EncodeVariantInt8                  = itypes.EncodeVariantInt8
	EncodeVariantInt16                 = itypes.EncodeVariantInt16
	EncodeVariantInt32                 = itypes.EncodeVariantInt32
	EncodeVariantInt64                 = itypes.EncodeVariantInt64
	EncodeVariantFloat                 = itypes.EncodeVariantFloat
	EncodeVariantDouble                = itypes.EncodeVariantDouble
	EncodeVariantString                = itypes.EncodeVariantString
	EncodeVariantObject                = itypes.EncodeVariantObject
	EncodeVariantArray                 = itypes.EncodeVariantArray
)

// Exported logical-type conversion and formatting helpers.
var (
	ConvertValue                = itypes.ConvertValue
	ConvertFloat16LogicalValue  = itypes.ConvertFloat16LogicalValue
	Float32ToFloat16            = itypes.Float32ToFloat16
	StrIntToBinary              = itypes.StrIntToBinary
	DECIMAL_INT_ToString        = itypes.DECIMAL_INT_ToString
	DECIMAL_BYTE_ARRAY_ToString = itypes.DECIMAL_BYTE_ARRAY_ToString
	IntervalToString            = itypes.IntervalToString
	TimeToINT96                 = itypes.TimeToINT96
	INT96ToTime                 = itypes.INT96ToTime
	TimeToTIMESTAMP_MILLIS      = itypes.TimeToTIMESTAMP_MILLIS
	TimeToTIMESTAMP_MICROS      = itypes.TimeToTIMESTAMP_MICROS
	TimeToTIMESTAMP_NANOS       = itypes.TimeToTIMESTAMP_NANOS
	TIMESTAMP_MILLISToTime      = itypes.TIMESTAMP_MILLISToTime
	TIMESTAMP_MICROSToTime      = itypes.TIMESTAMP_MICROSToTime
	TIMESTAMP_NANOSToTime       = itypes.TIMESTAMP_NANOSToTime
	TIMESTAMP_MILLISToISO8601   = itypes.TIMESTAMP_MILLISToISO8601
	TIMESTAMP_MICROSToISO8601   = itypes.TIMESTAMP_MICROSToISO8601
	TIMESTAMP_NANOSToISO8601    = itypes.TIMESTAMP_NANOSToISO8601
	TimeToTIME_MILLIS           = itypes.TimeToTIME_MILLIS
	TimeToTIME_MICROS           = itypes.TimeToTIME_MICROS
	TIME_MILLISToTimeFormat     = itypes.TIME_MILLISToTimeFormat
	TIME_MICROSToTimeFormat     = itypes.TIME_MICROSToTimeFormat
	ParseDateString             = itypes.ParseDateString
	ParseTimeString             = itypes.ParseTimeString
	ParseIntervalString         = itypes.ParseIntervalString
	ParseFloat16String          = itypes.ParseFloat16String
	ParseINT96String            = itypes.ParseINT96String
)

// DecodeINT96 decodes a 12-byte INT96 Parquet timestamp into a time.Time.
func DecodeINT96[T ~string | ~[]byte](int96 T) (time.Time, error) {
	return itypes.DecodeINT96(int96)
}

// FormatDecimalBytes formats raw big-endian two's-complement decimal bytes as a decimal string.
func FormatDecimalBytes[T ~string | ~[]byte](raw T, precision, scale int) string {
	return itypes.FormatDecimalBytes(raw, precision, scale)
}

// FormatInterval formats a 12-byte Parquet INTERVAL value as a readable string.
func FormatInterval[T ~string | ~[]byte](interval T) string {
	return itypes.FormatInterval(interval)
}
