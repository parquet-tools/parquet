package schema

import (
	"fmt"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

// ValidateTagAnnotations validates converted and logical type annotations supplied on tags.
func ValidateTagAnnotations(info *Tag) error {
	if info.convertedType != "" {
		if _, err := format.ConvertedTypeFromString(info.convertedType); err != nil {
			return fmt.Errorf("field [%s] with convertedtype [%s]: %w", info.InName, info.convertedType, err)
		}
	}
	if len(info.logicalTypeFields) > 0 {
		if _, err := newLogicalTypeFromFieldsMap(info.logicalTypeFields); err != nil {
			return fmt.Errorf("create logicaltype from field map: %w", err)
		}
	}
	return nil
}

// ValidateSchemaElement checks if the ConvertedType and LogicalType are compatible with the physical Type.
func validateLogicalTime(lt *format.LogicalType, pT *format.Type) error {
	if lt.TIME == nil {
		return nil
	}
	if lt.TIME.Unit.MILLIS != nil {
		if *pT != format.Type_INT32 {
			return fmt.Errorf("LogicalType TIME(MILLIS) can only be used with INT32")
		}
	} else {
		if *pT != format.Type_INT64 {
			return fmt.Errorf("LogicalType TIME(MICROS/NANOS) can only be used with INT64")
		}
	}
	return nil
}

func validateLogicalInteger(lt *format.LogicalType, pT *format.Type) error {
	if lt.INTEGER == nil {
		return nil
	}
	if lt.INTEGER.BitWidth <= 32 {
		if *pT != format.Type_INT32 {
			return fmt.Errorf("LogicalType INTEGER(bitwidth<=32) can only be used with INT32")
		}
	} else {
		if *pT != format.Type_INT64 {
			return fmt.Errorf("LogicalType INTEGER(bitwidth=64) can only be used with INT64")
		}
	}
	return nil
}

func validateLogicalBinaryTypes(lt *format.LogicalType, pT *format.Type, typeLength *int32) error {
	if (lt.STRING != nil || lt.JSON != nil || lt.BSON != nil || lt.ENUM != nil) && *pT != format.Type_BYTE_ARRAY {
		return fmt.Errorf("LogicalType STRING/JSON/BSON/ENUM can only be used with BYTE_ARRAY")
	}
	if lt.UUID != nil {
		if *pT != format.Type_FIXED_LEN_BYTE_ARRAY {
			return fmt.Errorf("LogicalType UUID can only be used with FIXED_LEN_BYTE_ARRAY")
		}
		if typeLength == nil || *typeLength != common.UUIDByteLen {
			return fmt.Errorf("LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length %d", common.UUIDByteLen)
		}
	}
	if lt.FLOAT16 != nil {
		if *pT != format.Type_FIXED_LEN_BYTE_ARRAY {
			return fmt.Errorf("LogicalType FLOAT16 can only be used with FIXED_LEN_BYTE_ARRAY")
		}
		if typeLength == nil || *typeLength != common.Float16ByteLen {
			return fmt.Errorf("LogicalType FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length %d", common.Float16ByteLen)
		}
	}
	if (lt.GEOMETRY != nil || lt.GEOGRAPHY != nil) && *pT != format.Type_BYTE_ARRAY {
		return fmt.Errorf("LogicalType GEOMETRY/GEOGRAPHY can only be used with BYTE_ARRAY")
	}
	return nil
}

func validateLogicalDecimal(lt *format.LogicalType, pT *format.Type) error {
	if lt.DECIMAL == nil {
		return nil
	}
	switch *pT {
	case format.Type_INT32, format.Type_INT64, format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		return nil
	default:
		return fmt.Errorf("LogicalType DECIMAL can only be used with INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY")
	}
}

func validateLogicalDateTimestamp(lt *format.LogicalType, pT *format.Type) error {
	if lt.DATE != nil && *pT != format.Type_INT32 {
		return fmt.Errorf("LogicalType DATE can only be used with INT32")
	}
	if lt.TIMESTAMP != nil && *pT != format.Type_INT64 {
		return fmt.Errorf("LogicalType TIMESTAMP can only be used with INT64")
	}
	return nil
}

func validateLogicalType(schema *format.SchemaElement) error {
	if schema.LogicalType == nil {
		return nil
	}
	lt := schema.LogicalType
	if lt.UNKNOWN != nil {
		if schema.Type == nil || *schema.Type != format.Type_INT32 {
			return fmt.Errorf("LogicalType UNKNOWN can only be used with INT32")
		}
		if schema.RepetitionType == nil || *schema.RepetitionType != format.FieldRepetitionType_OPTIONAL {
			return fmt.Errorf("LogicalType UNKNOWN requires OPTIONAL repetition type")
		}
		return nil
	}
	if err := validateLogicalBinaryTypes(lt, schema.Type, schema.TypeLength); err != nil {
		return err
	}
	if err := validateLogicalDecimal(lt, schema.Type); err != nil {
		return err
	}
	if err := validateLogicalDateTimestamp(lt, schema.Type); err != nil {
		return err
	}
	if err := validateLogicalTime(lt, schema.Type); err != nil {
		return fmt.Errorf("validate logical TIME: %w", err)
	}
	return validateLogicalInteger(lt, schema.Type)
}

func validateConvertedType(schema *format.SchemaElement) error {
	if schema.ConvertedType == nil {
		return nil
	}
	ct := *schema.ConvertedType
	switch ct {
	case format.ConvertedType_UTF8, format.ConvertedType_JSON, format.ConvertedType_BSON, format.ConvertedType_ENUM:
		if *schema.Type != format.Type_BYTE_ARRAY {
			return fmt.Errorf("ConvertedType %s can only be used with BYTE_ARRAY", ct)
		}
	case format.ConvertedType_DATE, format.ConvertedType_TIME_MILLIS,
		format.ConvertedType_INT_8, format.ConvertedType_INT_16, format.ConvertedType_INT_32,
		format.ConvertedType_UINT_8, format.ConvertedType_UINT_16, format.ConvertedType_UINT_32:
		if *schema.Type != format.Type_INT32 {
			return fmt.Errorf("ConvertedType %s can only be used with INT32", ct)
		}
	case format.ConvertedType_INT_64, format.ConvertedType_UINT_64,
		format.ConvertedType_TIME_MICROS, format.ConvertedType_TIMESTAMP_MILLIS, format.ConvertedType_TIMESTAMP_MICROS:
		if *schema.Type != format.Type_INT64 {
			return fmt.Errorf("ConvertedType %s can only be used with INT64", ct)
		}
	case format.ConvertedType_DECIMAL:
		switch *schema.Type {
		case format.Type_INT32, format.Type_INT64, format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		default:
			return fmt.Errorf("ConvertedType DECIMAL can only be used with INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY")
		}
	case format.ConvertedType_INTERVAL:
		if *schema.Type != format.Type_FIXED_LEN_BYTE_ARRAY {
			return fmt.Errorf("ConvertedType %s can only be used with FIXED_LEN_BYTE_ARRAY", ct)
		}
		if schema.TypeLength == nil || *schema.TypeLength != common.IntervalByteLen {
			return fmt.Errorf("ConvertedType %s requires FIXED_LEN_BYTE_ARRAY with length %d", ct, common.IntervalByteLen)
		}
	}
	return nil
}

func ValidateSchemaElement(schema *format.SchemaElement) error {
	if schema.Type == nil {
		return nil
	}

	if err := validateLogicalType(schema); err != nil {
		return fmt.Errorf("validate logical type: %w", err)
	}

	if err := validateConvertedType(schema); err != nil {
		return fmt.Errorf("validate converted type: %w", err)
	}

	// Checked after the annotations so that a UUID, FLOAT16, or INTERVAL column
	// reports the width its annotation fixes rather than this generic message. The
	// width is what a FIXED_LEN_BYTE_ARRAY column is decoded and encoded with, so a
	// zero-width declaration is unusable in either direction: values written to it
	// come back empty, and reading a file through it decodes every value as empty.
	if *schema.Type == format.Type_FIXED_LEN_BYTE_ARRAY && schema.GetTypeLength() <= 0 {
		return fmt.Errorf("field [%s]: FIXED_LEN_BYTE_ARRAY requires a positive length, got %d", schema.Name, schema.GetTypeLength())
	}

	return nil
}

// ValidateEncodingForDataPageVersion checks if an encoding is valid for a given data page version.
// Returns an error if the encoding is not compatible with the version.
func ValidateEncodingForDataPageVersion(fieldName string, encoding format.Encoding, version int32) error {
	switch encoding {
	case format.Encoding_PLAIN_DICTIONARY:
		// PLAIN_DICTIONARY is deprecated in Parquet 2.0+, only valid for v1 data pages
		if version != 1 {
			return fmt.Errorf("field [%s]: PLAIN_DICTIONARY encoding is deprecated and only valid for data page v1, use RLE_DICTIONARY for v2", fieldName)
		}
	case format.Encoding_DELTA_BINARY_PACKED, format.Encoding_DELTA_LENGTH_BYTE_ARRAY:
		// The spec ties no delta encoding to v2; only DELTA_BYTE_ARRAY has been lifted so far.
		if version == 1 {
			return fmt.Errorf("field [%s]: %v encoding is only supported for data page v2, not v1", fieldName, encoding)
		}
	}
	return nil
}
