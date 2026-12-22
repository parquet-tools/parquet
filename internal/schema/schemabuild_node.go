package schema

import (
	"fmt"
	"reflect"
	"slices"

	"github.com/parquet-tools/parquet/format"
)

func parseStructFieldTag(tag, fieldName string) (*Tag, error) {
	info, err := parseTag(tag, fieldName)
	if err != nil {
		return nil, fmt.Errorf("parse tag: %w", err)
	}
	if err := ValidateTagAnnotations(info); err != nil {
		return nil, fmt.Errorf("validate tag annotations: %w", err)
	}
	info.InName = fieldName
	return info, nil
}

// variantUsesStruct reports a VARIANT whose Go struct has tagged fields, which become its columns.
func variantUsesStruct(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	for i := 0; i < t.NumField(); i++ {
		if t.Field(i).Tag.Get("parquet") != "" {
			return true
		}
	}
	return false
}

// Create schema handler from a object
func createVariantSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) error {
	if err := ValidateIntegerKind(item.GoType.Kind()); err != nil {
		return err
	}
	// VARIANT is a GROUP with two required BYTE_ARRAY children: Metadata and Value
	schema := format.NewSchemaElement()
	schema.Name = item.Info.InName
	rt := item.Info.RepetitionType
	schema.RepetitionType = &rt

	// Get the LogicalType from the Tag (handles specification_version)
	// Always ensure VARIANT LogicalType is set
	logicalType, err := GetLogicalTypeFromTag(item.Info)
	if err != nil {
		return fmt.Errorf("get logicaltype from tag: %w", err)
	}
	if logicalType == nil || logicalType.VARIANT == nil {
		logicalType = format.NewLogicalType()
		logicalType.VARIANT = format.NewVariantType()
	}
	schema.LogicalType = logicalType
	*schemaElements = append(*schemaElements, schema)
	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)

	if variantUsesStruct(item.GoType) {
		numField := int32(item.GoType.NumField())
		schema.NumChildren = &numField
		for i := int(numField - 1); i >= 0; i-- {
			f := item.GoType.Field(i)
			tagStr := f.Tag.Get("parquet")

			// ignore item without parquet tag
			if len(tagStr) <= 0 {
				(*schema.NumChildren)--
				continue
			}

			newItem, err := fieldItem(f, tagStr)
			if err != nil {
				return err
			}
			*stack = append(*stack, newItem)
		}
	} else {
		var numChildren int32 = 2
		schema.NumChildren = &numChildren

		// Add Value child (required binary)
		valueItem := NewItem()
		valueItem.Info = &Tag{InName: "Value", ExName: "value"}
		valueItem.Info.Type = "BYTE_ARRAY"
		valueItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
		valueItem.Info.Encoding = item.Info.Encoding
		valueItem.Info.CompressionCodec = item.Info.CompressionCodec
		valueItem.Info.CompressionLevel = item.Info.CompressionLevel
		valueItem.GoType = reflect.TypeFor[[]byte]()
		*stack = append(*stack, valueItem)

		// Add Metadata child (required binary)
		metadataItem := NewItem()
		metadataItem.Info = &Tag{InName: "Metadata", ExName: "metadata"}
		metadataItem.Info.Type = "BYTE_ARRAY"
		metadataItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
		metadataItem.Info.Encoding = item.Info.Encoding
		metadataItem.Info.CompressionCodec = item.Info.CompressionCodec
		metadataItem.Info.CompressionLevel = item.Info.CompressionLevel
		metadataItem.GoType = reflect.TypeFor[[]byte]()
		*stack = append(*stack, metadataItem)
	}
	return nil
}

func (b builder) createStructSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) error {
	var fields []*Item
	for i := range item.GoType.NumField() {
		f := item.GoType.Field(i)
		tagStr := f.Tag.Get("parquet")

		// ignore item without parquet tag
		if len(tagStr) <= 0 {
			continue
		}

		newItem, err := fieldItem(f, tagStr)
		if err != nil {
			return err
		}
		fields = append(fields, newItem)
	}
	// The group keeps the LIST or MAP annotation its tag names, as a JSON group does.
	schema, err := b.group(item.Info, int32(len(fields)))
	if err != nil {
		return err
	}
	*schemaElements = append(*schemaElements, schema)

	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)
	// The stack pops from the end, so the fields go on it last first.
	slices.Reverse(fields)
	*stack = append(*stack, fields...)
	return nil
}

// fieldItem is the schema item of a tagged struct field, which a pointer makes OPTIONAL.
func fieldItem(f reflect.StructField, tagStr string) (*Item, error) {
	info, err := parseStructFieldTag(tagStr, f.Name)
	if err != nil {
		return nil, fmt.Errorf("parse tag for field %s: %w", f.Name, err)
	}
	item := &Item{GoType: f.Type, Info: info}
	switch {
	case info.RepetitionType == format.FieldRepetitionType_REPEATED && f.Type.Kind() != reflect.Slice:
		// Not even a pointer to one: a REPEATED field is never null, it has no elements instead.
		return nil, fmt.Errorf("field [%s]: a REPEATED field takes a slice, not %v", info.InName, f.Type)
	case f.Type.Kind() == reflect.Pointer:
		item.GoType = f.Type.Elem()
		item.Info.RepetitionType = format.FieldRepetitionType_OPTIONAL
	}
	return item, nil
}

func createListSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) {
	schema := format.NewSchemaElement()
	schema.Name = item.Info.InName
	rt1 := item.Info.RepetitionType
	schema.RepetitionType = &rt1
	var numField int32 = 1
	schema.NumChildren = &numField
	schema.LogicalType = &format.LogicalType{LIST: format.NewListType()}
	ct1 := format.ConvertedType_LIST
	schema.ConvertedType = &ct1
	*schemaElements = append(*schemaElements, schema)
	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)

	schema = format.NewSchemaElement()
	schema.Name = "List"
	rt2 := format.FieldRepetitionType_REPEATED
	schema.RepetitionType = &rt2
	schema.NumChildren = &numField
	*schemaElements = append(*schemaElements, schema)
	newInfo = &Tag{}
	DeepCopy(item.Info, newInfo)
	newInfo.InName, newInfo.ExName = "List", "list"
	*infos = append(*infos, newInfo)

	newItem := NewItem()
	newItem.Info = GetValueTagMap(item.Info)
	newItem.Info.InName = "Element"
	newItem.Info.ExName = "element"
	newItem.GoType = item.GoType.Elem()
	if newItem.GoType.Kind() == reflect.Pointer {
		newItem.Info.RepetitionType = format.FieldRepetitionType_OPTIONAL
		newItem.GoType = item.GoType.Elem().Elem()
	} else {
		newItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	}
	*stack = append(*stack, newItem)
}

func createMapSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) {
	schema := format.NewSchemaElement()
	schema.Name = item.Info.InName
	rt1 := item.Info.RepetitionType
	schema.RepetitionType = &rt1
	var numField1 int32 = 1
	schema.NumChildren = &numField1
	schema.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
	ct1 := format.ConvertedType_MAP
	schema.ConvertedType = &ct1
	*schemaElements = append(*schemaElements, schema)
	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)

	schema = format.NewSchemaElement()
	schema.Name = "Key_value"
	rt2 := format.FieldRepetitionType_REPEATED
	schema.RepetitionType = &rt2
	var numField2 int32 = 2
	schema.NumChildren = &numField2
	ct2 := format.ConvertedType_MAP_KEY_VALUE
	schema.ConvertedType = &ct2
	*schemaElements = append(*schemaElements, schema)
	newInfo = &Tag{}
	DeepCopy(item.Info, newInfo)
	newInfo.InName, newInfo.ExName = "Key_value", "key_value"
	*infos = append(*infos, newInfo)

	newItem := NewItem()
	newItem.Info = GetValueTagMap(item.Info)
	newItem.GoType = item.GoType.Elem()
	if newItem.GoType.Kind() == reflect.Pointer {
		newItem.Info.RepetitionType = format.FieldRepetitionType_OPTIONAL
		newItem.GoType = item.GoType.Elem().Elem()
	} else {
		newItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	}
	*stack = append(*stack, newItem)

	newItem = NewItem()
	newItem.Info = GetKeyTagMap(item.Info)
	newItem.GoType = item.GoType.Key()
	newItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	*stack = append(*stack, newItem)
}
