package schema

import (
	"fmt"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

// applyFixedTypeLength fills in the width the spec fixes for UUID, FLOAT16 and INTERVAL when the tag
// has no length; validation checks an explicit one, even 0.
func applyFixedTypeLength(schema *format.SchemaElement, info *Tag) {
	if info.lengthSet || info.Length != 0 {
		return
	}
	if schema.Type == nil || *schema.Type != format.Type_FIXED_LEN_BYTE_ARRAY {
		return
	}

	var width int32
	lt := schema.LogicalType
	switch {
	case lt != nil && lt.UUID != nil:
		width = common.UUIDByteLen
	case lt != nil && lt.FLOAT16 != nil:
		width = common.Float16ByteLen
	case schema.ConvertedType != nil && *schema.ConvertedType == format.ConvertedType_INTERVAL:
		width = common.IntervalByteLen
	default:
		return
	}
	// A fresh pointer, so the caller's tag keeps whatever it declared.
	schema.TypeLength = &width
}

func NewSchemaElementFromTagMap(info *Tag) (*format.SchemaElement, error) {
	return builder{}.element(info)
}

func (b builder) element(info *Tag) (*format.SchemaElement, error) {
	schema := format.NewSchemaElement()
	schema.Name = info.InName
	schema.TypeLength = &info.Length
	schema.Scale = &info.Scale
	schema.Precision = &info.Precision
	schema.FieldID = &info.fieldID
	schema.RepetitionType = &info.RepetitionType
	schema.NumChildren = nil

	if t, err := format.TypeFromString(info.Type); err == nil {
		schema.Type = &t
	} else {
		return nil, fmt.Errorf("field [%s] with type [%s]: %w", info.InName, info.Type, err)
	}

	// Validate encoding compatibility with type per Parquet spec
	switch info.Encoding {
	case format.Encoding_RLE:
		// The spec allows RLE data pages only for BOOLEAN; RLE integer data pages
		// crash readers such as DuckDB.
		if *schema.Type != format.Type_BOOLEAN {
			return nil, fmt.Errorf("field [%s]: RLE encoding is only supported for BOOLEAN, not %v", info.InName, *schema.Type)
		}
	case format.Encoding_BIT_PACKED:
		// Older writers stamped it on BOOLEAN pages, which readers still decode; the writer rejects it.
		if *schema.Type != format.Type_BOOLEAN {
			return nil, fmt.Errorf("field [%s]: BIT_PACKED encoding is deprecated and only supported for BOOLEAN, not %v", info.InName, *schema.Type)
		}
	case format.Encoding_DELTA_BINARY_PACKED:
		// DELTA_BINARY_PACKED: INT32, INT64 only
		switch *schema.Type {
		case format.Type_INT32, format.Type_INT64:
			// valid
		default:
			return nil, fmt.Errorf("field [%s]: DELTA_BINARY_PACKED encoding is only supported for INT32 and INT64, not %v", info.InName, *schema.Type)
		}
	case format.Encoding_DELTA_BYTE_ARRAY:
		// DELTA_BYTE_ARRAY: BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY
		switch *schema.Type {
		case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
			// valid
		default:
			return nil, fmt.Errorf("field [%s]: DELTA_BYTE_ARRAY encoding is only supported for BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY, not %v", info.InName, *schema.Type)
		}
	case format.Encoding_DELTA_LENGTH_BYTE_ARRAY:
		// DELTA_LENGTH_BYTE_ARRAY: BYTE_ARRAY only (per Parquet spec)
		if *schema.Type != format.Type_BYTE_ARRAY {
			return nil, fmt.Errorf("field [%s]: DELTA_LENGTH_BYTE_ARRAY encoding is only supported for BYTE_ARRAY, not %v", info.InName, *schema.Type)
		}
	case format.Encoding_BYTE_STREAM_SPLIT:
		// BYTE_STREAM_SPLIT: FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY
		switch *schema.Type {
		case format.Type_FLOAT, format.Type_DOUBLE, format.Type_INT32, format.Type_INT64, format.Type_FIXED_LEN_BYTE_ARRAY:
			// valid
		default:
			return nil, fmt.Errorf("field [%s]: BYTE_STREAM_SPLIT encoding is only supported for FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY, not %v", info.InName, *schema.Type)
		}
	}

	if err := annotate(schema, info); err != nil {
		return nil, err
	}
	applyFixedTypeLength(schema, info)

	if b.forRead {
		discardIncompatibleAnnotation(schema)
	}
	if err := ValidateSchemaElement(schema); err != nil {
		return nil, fmt.Errorf("validate schema element [%s]: %w", info.ExName, err)
	}

	return schema, nil
}

// annotate sets the converted and logical types that info names on schema.
func annotate(schema *format.SchemaElement, info *Tag) error {
	if info.convertedType != "" {
		ct, err := format.ConvertedTypeFromString(info.convertedType)
		if err != nil {
			return fmt.Errorf("field [%s] with convertedtype [%s]: %w", info.InName, info.convertedType, err)
		}
		schema.ConvertedType = &ct
	}
	if len(info.logicalTypeFields) > 0 {
		logicalType, err := newLogicalTypeFromFieldsMap(info.logicalTypeFields)
		if err != nil {
			return fmt.Errorf("create logicaltype from field map: %w", err)
		}
		schema.LogicalType = logicalType
	} else {
		schema.LogicalType = newLogicalTypeFromConvertedType(schema, info)
	}
	syncConvertedType(schema)
	return nil
}

// group builds the element of a group field, keeping the LIST or MAP annotation its tag names.
func (b builder) group(info *Tag, numChildren int32) (*format.SchemaElement, error) {
	schema := format.NewSchemaElement()
	schema.Name = info.InName
	rt := info.RepetitionType
	schema.RepetitionType = &rt
	schema.NumChildren = &numChildren
	if err := annotate(schema, info); err != nil {
		return nil, err
	}
	if b.forRead {
		discardIncompatibleAnnotation(schema)
	}
	if err := ValidateSchemaElement(schema); err != nil {
		return nil, fmt.Errorf("validate schema element [%s]: %w", info.ExName, err)
	}
	return schema, nil
}
