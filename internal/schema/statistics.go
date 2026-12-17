package schema

import (
	"bytes"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encoding"
)

// DecodeStatisticsMinMax decodes the plain-encoded MinValue and MaxValue bytes
// from a parquet Statistics object into typed Go values. The physical type is
// taken from se. Returns (nil, nil, nil) when statistics or schema element is
// absent, when MinValue and MaxValue are both absent, or for each bound that is
// not a valid physical or logical value of the column.
//
// The returned values follow the same type mapping as parquet-go's reader:
//
//	BOOLEAN               → bool
//	INT32                 → int32
//	INT64                 → int64
//	INT96                 → []byte (12-byte little-endian)
//	FLOAT                 → float32
//	DOUBLE                → float64
//	BYTE_ARRAY            → []byte (string for STRING, ENUM and JSON)
//	FIXED_LEN_BYTE_ARRAY  → []byte
func DecodeStatisticsMinMax(se *format.SchemaElement, stats *format.Statistics) (min, max any, err error) {
	if se == nil || se.Type == nil || stats == nil {
		return nil, nil, nil
	}
	if (stats.MinValue == nil && stats.MaxValue == nil) || ValidateAnnotation(se) != nil {
		return nil, nil, nil
	}

	pT := *se.Type
	decode := func(data []byte) (any, error) {
		if data == nil {
			return nil, nil
		}
		if !validStatisticsValue(se, data) {
			return nil, nil
		}
		// BYTE_ARRAY statistics are stored without the 4-byte length prefix
		// that WritePlain normally prepends.
		if IsText(se) {
			return string(data), nil
		}
		if IsByteBacked(pT) {
			return bytes.Clone(data), nil
		}
		vals, err := encoding.ReadPlain(bytes.NewReader(data), pT, 1, 0)
		if err != nil {
			return nil, fmt.Errorf("decode statistic value: %w", err)
		}
		if len(vals) == 0 {
			return nil, nil
		}
		return vals[0], nil
	}

	min, err = decode(stats.MinValue)
	if err != nil {
		return nil, nil, fmt.Errorf("decode min value: %w", err)
	}
	max, err = decode(stats.MaxValue)
	if err != nil {
		return nil, nil, fmt.Errorf("decode max value: %w", err)
	}
	return min, max, nil
}

func validStatisticsValue(se *format.SchemaElement, data []byte) bool {
	if !validPhysicalStatisticsValue(se, data) {
		return false
	}
	if se.LogicalType != nil {
		return validLogicalStatisticsValue(se.LogicalType, data)
	}
	return se.ConvertedType == nil || validConvertedStatisticsValue(*se.ConvertedType, data)
}

func validPhysicalStatisticsValue(se *format.SchemaElement, data []byte) bool {
	switch se.GetType() {
	case format.Type_BOOLEAN:
		return len(data) == 1
	case format.Type_INT32, format.Type_FLOAT:
		return len(data) == 4
	case format.Type_INT64, format.Type_DOUBLE:
		return len(data) == 8
	case format.Type_INT96:
		return len(data) == 12
	case format.Type_BYTE_ARRAY:
		return true
	case format.Type_FIXED_LEN_BYTE_ARRAY:
		length := int(se.GetTypeLength())
		if length <= 0 || len(data) > length {
			return false
		}
		// Only unannotated fixed-width byte arrays may use shortened raw bounds.
		if (se.LogicalType != nil || se.ConvertedType != nil) && len(data) != length {
			return false
		}
		return true
	default:
		return false
	}
}

func validLogicalStatisticsValue(logicalType *format.LogicalType, data []byte) bool {
	if logicalType.CountSetFieldsLogicalType() != 1 {
		return false
	}
	switch {
	case logicalType.IsSetSTRING(), logicalType.IsSetENUM():
		return utf8.Valid(data)
	case logicalType.IsSetJSON():
		return json.Valid(data)
	case logicalType.IsSetBSON():
		return bson.Raw(data).Validate() == nil
	case logicalType.IsSetUUID():
		return len(data) == 16
	case logicalType.IsSetFLOAT16():
		return len(data) == 2
	case logicalType.IsSetDECIMAL():
		return len(data) > 0
	case logicalType.IsSetINTEGER(), logicalType.IsSetDATE(), logicalType.IsSetTIME(), logicalType.IsSetTIMESTAMP():
		// Physical validation is sufficient for these scalar annotations.
		return true
	default:
		return false
	}
}

func validConvertedStatisticsValue(convertedType format.ConvertedType, data []byte) bool {
	switch convertedType {
	case format.ConvertedType_UTF8, format.ConvertedType_ENUM:
		return utf8.Valid(data)
	case format.ConvertedType_JSON:
		return json.Valid(data)
	case format.ConvertedType_BSON:
		return bson.Raw(data).Validate() == nil
	case format.ConvertedType_DECIMAL:
		return len(data) > 0
	case format.ConvertedType_DATE,
		format.ConvertedType_TIME_MILLIS, format.ConvertedType_TIME_MICROS,
		format.ConvertedType_TIMESTAMP_MILLIS, format.ConvertedType_TIMESTAMP_MICROS,
		format.ConvertedType_UINT_8, format.ConvertedType_UINT_16,
		format.ConvertedType_UINT_32, format.ConvertedType_UINT_64,
		format.ConvertedType_INT_8, format.ConvertedType_INT_16,
		format.ConvertedType_INT_32, format.ConvertedType_INT_64:
		// Physical validation is sufficient for these scalar annotations.
		return true
	default:
		return false
	}
}
