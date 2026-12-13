package arrow

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/schema"
)

// Schema metadata used to parse the native and converted types and
// creating the schema definitions
const (
	rootNodeName = "Parquet45go45root"
)

// ConvertArrowToParquetSchema converts arrow schema to representation
// understandable by parquet-go library.
// We need this coversion and can't directly use arrow format because the
// go parquet type contains metadata which the base writer is using to
// determine the size of the objects.
func ConvertArrowToParquetSchema(schema *arrow.Schema) ([]string, error) {
	if schema == nil {
		return nil, fmt.Errorf("schema is nil")
	}

	metaData := make([]string, len(schema.Fields()))
	for k, v := range schema.Fields() {
		repetitionType := format.FieldRepetitionType_REQUIRED
		if v.Nullable {
			repetitionType = format.FieldRepetitionType_OPTIONAL
		}
		switch fieldType := v.Type.(type) {
		case *arrow.Int8Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_INT32, format.ConvertedType_INT_8, repetitionType)
		case *arrow.Int16Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_INT32, format.ConvertedType_INT_16, repetitionType)
		case *arrow.Int32Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, repetitiontype=%s",
				v.Name, format.Type_INT32, repetitionType)
		case *arrow.Int64Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, repetitiontype=%s",
				v.Name, format.Type_INT64, repetitionType)
		case *arrow.Uint8Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_INT32, format.ConvertedType_UINT_8, repetitionType)
		case *arrow.Uint16Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_INT32, format.ConvertedType_UINT_16, repetitionType)
		case *arrow.Uint32Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_INT32, format.ConvertedType_UINT_32, repetitionType)
		case *arrow.Uint64Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_INT64, format.ConvertedType_UINT_64, repetitionType)
		case *arrow.Float32Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, repetitiontype=%s",
				v.Name, format.Type_FLOAT, repetitionType)
		case *arrow.Float64Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, repetitiontype=%s",
				v.Name, format.Type_DOUBLE, repetitionType)
		case *arrow.Float16Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, length=2, logicaltype=FLOAT16, repetitiontype=%s",
				v.Name, format.Type_FIXED_LEN_BYTE_ARRAY, repetitionType)
		case *arrow.Date32Type, *arrow.Date64Type:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_INT32, format.ConvertedType_DATE, repetitionType)
		case *arrow.FixedSizeBinaryType:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, length=%d, repetitiontype=%s",
				v.Name, format.Type_FIXED_LEN_BYTE_ARRAY, fieldType.ByteWidth, repetitionType)
		case *arrow.BinaryType:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, repetitiontype=%s",
				v.Name, format.Type_BYTE_ARRAY, repetitionType)
		case *arrow.StringType:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, repetitiontype=%s",
				v.Name, format.Type_BYTE_ARRAY, format.ConvertedType_UTF8, repetitionType)
		case *arrow.BooleanType:
			metaData[k] = fmt.Sprintf("name=%s, type=%s, repetitiontype=%s",
				v.Name, format.Type_BOOLEAN, repetitionType)
		case *arrow.Time32Type:
			if fieldType.Unit != arrow.Millisecond {
				return nil, fmt.Errorf("unsupported arrow format: %s", fieldType.String())
			}
			// An Arrow time of day carries no time zone, so it stays local.
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, isadjustedtoutc=false, repetitiontype=%s",
				v.Name, format.Type_INT32, format.ConvertedType_TIME_MILLIS, repetitionType)
		case *arrow.TimestampType:
			if fieldType.Unit != arrow.Millisecond {
				return nil, fmt.Errorf("unsupported arrow format: %s", fieldType.String())
			}
			// Arrow marks an instant with a time zone; a zone-less timestamp is local wall-clock time.
			metaData[k] = fmt.Sprintf("name=%s, type=%s, convertedtype=%s, isadjustedtoutc=%t, repetitiontype=%s",
				v.Name, format.Type_INT64, format.ConvertedType_TIMESTAMP_MILLIS, fieldType.TimeZone != "", repetitionType)
		default:
			return nil,
				fmt.Errorf("unsupported arrow format: %s", v.Type.Name())
		}
	}
	return metaData, nil
}

// NewSchemaHandlerFromArrow creates a schema handler from arrow format.
// This handler is needed since the base ParquetWriter does not understand
// arrow schema and we need to translate it to the native format which the
// parquet-go library understands.
func NewSchemaHandlerFromArrow(arrowSchema *arrow.Schema) (
	*schema.SchemaHandler, error,
) {
	schemaList := make([]*format.SchemaElement, 0)
	infos := make([]*schema.Tag, 0)

	fields, err := ConvertArrowToParquetSchema(arrowSchema)
	if err != nil {
		return nil, fmt.Errorf("convert arrow to parquet schema: %w", err)
	}

	rootSchema := format.NewSchemaElement()
	rootSchema.Name = rootNodeName
	rootNumChildren := int32(len(fields))
	rootSchema.NumChildren = &rootNumChildren
	rt := format.FieldRepetitionType_REQUIRED
	rootSchema.RepetitionType = &rt
	schemaList = append(schemaList, rootSchema)

	rootInfo := &schema.Tag{}
	rootInfo.InName = rootNodeName
	rootInfo.ExName = rootNodeName
	rootInfo.RepetitionType = format.FieldRepetitionType_REQUIRED
	infos = append(infos, rootInfo)

	for _, field := range fields {
		info, err := schema.StringToTag(field)
		if err != nil {
			return nil, fmt.Errorf("parse tag %q: %w", field, err)
		}
		infos = append(infos, info)
		elem, err := schema.NewSchemaElementFromTagMap(info)
		if err != nil {
			return nil, fmt.Errorf("build schema element for %s: %w", info.InName, err)
		}
		schemaList = append(schemaList, elem)
	}
	res, err := schema.NewSchemaHandlerFromSchemaList(schemaList)
	if err != nil {
		return nil, fmt.Errorf("build schema handler: %w", err)
	}
	res.Infos = infos
	res.CreateInExMap()
	if err := res.ValidateUniqueNames(); err != nil {
		return nil, fmt.Errorf("validate column names: %w", err)
	}

	return res, nil
}
