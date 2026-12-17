package schema

import (
	"encoding/json"
	"fmt"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/perr"
)

type JSONSchemaItemType struct {
	Tag    string                `json:"Tag"`
	Fields []*JSONSchemaItemType `json:"Fields,omitempty"`
}

func NewJSONSchemaItem() *JSONSchemaItemType {
	return new(JSONSchemaItemType)
}

func parseJSONSchemaTag(tag string) (*Tag, error) {
	info, err := StringToTag(tag)
	if err != nil {
		return nil, fmt.Errorf("parse tag: %w", err)
	}
	if err := ValidateTagAnnotations(info); err != nil {
		return nil, fmt.Errorf("validate tag annotations: %w", err)
	}
	return info, nil
}

func NewSchemaHandlerFromJSON(str string) (sh *SchemaHandler, err error) {
	return builder{}.fromJSON(str)
}

func (b builder) fromJSON(str string) (*SchemaHandler, error) {
	var schema *JSONSchemaItemType
	if err := json.Unmarshal([]byte(str), &schema); err != nil {
		return nil, fmt.Errorf("unmarshal json schema string: %w", err)
	}

	stack := make([]*JSONSchemaItemType, 0)
	stack = append(stack, schema)
	schemaElements := make([]*format.SchemaElement, 0)
	infos := make([]*Tag, 0)

	for len(stack) > 0 {
		ln := len(stack)
		item := stack[ln-1]
		stack = stack[:ln-1]
		if item == nil {
			return nil, fmt.Errorf("null JSON schema node")
		}
		info, err := parseJSONSchemaTag(item.Tag)
		if err != nil {
			return nil, fmt.Errorf("parse JSON schema tag: %w", err)
		}
		var newInfo *Tag
		switch info.Type {
		case "": // struct
			schema := format.NewSchemaElement()
			schema.Name = info.InName
			rt := info.RepetitionType
			schema.RepetitionType = &rt
			numField := int32(len(item.Fields))
			schema.NumChildren = &numField
			schemaElements = append(schemaElements, schema)

			newInfo = &Tag{}
			DeepCopy(info, newInfo)
			infos = append(infos, newInfo)

			for i := int(numField - 1); i >= 0; i-- {
				newItem := item.Fields[i]
				stack = append(stack, newItem)
			}
		case "LIST": // list
			schema := format.NewSchemaElement()
			schema.Name = info.InName
			rt1 := info.RepetitionType
			schema.RepetitionType = &rt1
			var numField1 int32 = 1
			schema.NumChildren = &numField1
			schema.LogicalType = &format.LogicalType{LIST: format.NewListType()}
			ct1 := format.ConvertedType_LIST
			schema.ConvertedType = &ct1
			schemaElements = append(schemaElements, schema)

			newInfo = &Tag{}
			DeepCopy(info, newInfo)
			infos = append(infos, newInfo)

			schema = format.NewSchemaElement()
			schema.Name = "List"
			rt2 := format.FieldRepetitionType_REPEATED
			schema.RepetitionType = &rt2
			var numField2 int32 = 1
			schema.NumChildren = &numField2
			schemaElements = append(schemaElements, schema)

			newInfo = &Tag{}
			DeepCopy(info, newInfo)
			newInfo.InName, newInfo.ExName = "List", "list"
			infos = append(infos, newInfo)

			if len(item.Fields) != 1 {
				return nil, fmt.Errorf("LIST needs exactly 1 field to define element type, got %d fields", len(item.Fields))
			}
			stack = append(stack, item.Fields[0])
		case "MAP": // map
			schema := format.NewSchemaElement()
			schema.Name = info.InName
			rt1 := info.RepetitionType
			schema.RepetitionType = &rt1
			var numField1 int32 = 1
			schema.NumChildren = &numField1
			schema.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
			ct1 := format.ConvertedType_MAP
			schema.ConvertedType = &ct1
			schemaElements = append(schemaElements, schema)

			newInfo = &Tag{}
			DeepCopy(info, newInfo)
			infos = append(infos, newInfo)

			schema = format.NewSchemaElement()
			schema.Name = "Key_value"
			rt2 := format.FieldRepetitionType_REPEATED
			schema.RepetitionType = &rt2
			ct2 := format.ConvertedType_MAP_KEY_VALUE
			schema.ConvertedType = &ct2
			var numField2 int32 = 2
			schema.NumChildren = &numField2
			schemaElements = append(schemaElements, schema)

			newInfo = &Tag{}
			DeepCopy(info, newInfo)
			newInfo.InName, newInfo.ExName = "Key_value", "key_value"
			infos = append(infos, newInfo)

			if len(item.Fields) != 2 {
				return nil, fmt.Errorf("MAP needs exactly 2 fields to define key and value type, got %d fields", len(item.Fields))
			}
			stack = append(stack, item.Fields[1]) // put value
			stack = append(stack, item.Fields[0]) // put key
		case "VARIANT": // variant type - GROUP with metadata and value children
			schema := format.NewSchemaElement()
			schema.Name = info.InName
			rt := info.RepetitionType
			schema.RepetitionType = &rt
			var numChildren int32 = 2
			schema.NumChildren = &numChildren
			// Set LogicalType for VARIANT
			logicalType, err := GetLogicalTypeFromTag(info)
			if err != nil {
				return nil, fmt.Errorf("get logicaltype from tag: %w", err)
			}
			if logicalType == nil {
				logicalType = format.NewLogicalType()
				logicalType.VARIANT = format.NewVariantType()
			}
			schema.LogicalType = logicalType
			schemaElements = append(schemaElements, schema)

			newInfo = &Tag{}
			DeepCopy(info, newInfo)
			infos = append(infos, newInfo)

			// Add metadata child (required binary)
			metadataSchema := format.NewSchemaElement()
			metadataSchema.Name = "Metadata"
			metadataType := format.Type_BYTE_ARRAY
			metadataSchema.Type = &metadataType
			metadataRt := format.FieldRepetitionType_REQUIRED
			metadataSchema.RepetitionType = &metadataRt
			schemaElements = append(schemaElements, metadataSchema)
			metadataInfo := &Tag{InName: "Metadata", ExName: "metadata"}
			metadataInfo.Type = "BYTE_ARRAY"
			metadataInfo.RepetitionType = format.FieldRepetitionType_REQUIRED
			metadataInfo.Encoding = info.Encoding
			metadataInfo.CompressionCodec = info.CompressionCodec
			metadataInfo.CompressionLevel = info.CompressionLevel
			infos = append(infos, metadataInfo)

			// Add value child (required binary)
			valueSchema := format.NewSchemaElement()
			valueSchema.Name = "Value"
			valueType := format.Type_BYTE_ARRAY
			valueSchema.Type = &valueType
			valueRt := format.FieldRepetitionType_REQUIRED
			valueSchema.RepetitionType = &valueRt
			schemaElements = append(schemaElements, valueSchema)
			valueInfo := &Tag{InName: "Value", ExName: "value"}
			valueInfo.Type = "BYTE_ARRAY"
			valueInfo.RepetitionType = format.FieldRepetitionType_REQUIRED
			valueInfo.Encoding = info.Encoding
			valueInfo.CompressionCodec = info.CompressionCodec
			valueInfo.CompressionLevel = info.CompressionLevel
			infos = append(infos, valueInfo)
		default: // normal variable
			schema, err := b.element(info)
			if err != nil {
				return nil, fmt.Errorf("create schema from tag map: %w", err)
			}
			schemaElements = append(schemaElements, schema)

			newInfo = &Tag{}
			DeepCopy(info, newInfo)
			infos = append(infos, newInfo)
		}
	}
	res, err := NewSchemaHandlerFromSchemaList(schemaElements)
	if err != nil {
		return nil, perr.Errorf(perr.ErrSchemaMismatch, "build schema handler: %w", err)
	}
	res.Infos = infos
	res.CreateInExMap()
	if err := res.ValidateUniqueNames(); err != nil {
		return nil, fmt.Errorf("validate column names: %w", err)
	}
	return res, nil
}
