package reader

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
)

// getFieldNameFromTag extracts the name from JSON tag since the struct from parquet reading uses JSON tags
func getFieldNameFromTag(field reflect.StructField) string {
	jsonTag := field.Tag.Get("json")
	if jsonTag != "" {
		// Parse JSON tag to get the field name (format: "name,option1,option2")
		parts := strings.Split(jsonTag, ",")
		if len(parts) > 0 && parts[0] != "" && parts[0] != "-" {
			return parts[0]
		}
	}

	// Fallback to Go struct field name
	return field.Name
}

// isPrimitiveByteSlice reports whether a byte slice is one column value rather than a list.
func isPrimitiveByteSlice(val reflect.Value, schemaHandler *schema.SchemaHandler, pathPrefix string, converter *jsonConverter) (bool, error) {
	if pathPrefix == "" || val.Type().Elem().Kind() != reflect.Uint8 {
		return false, nil
	}
	element, err := lookupSchemaElement(schemaHandler, pathPrefix, converter)
	if err != nil || element == nil || element.Type == nil || element.GetNumChildren() != 0 {
		return false, err
	}
	// The column decides, not the Go type: a LIST carried in a []byte is still a list, and
	// a repeated primitive names one path for the column ([][]byte) and for its values.
	switch *element.Type {
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_INT96:
		return true, nil
	}
	return false, nil
}

// listElementPath returns the path of a slice's elements, "" for a rootless slice: a REPEATED
// column's own path, or List/Element under a three-level LIST. A REPEATED three-level LIST also
// returns listPath, the List/Element path of the LIST each element holds.
func listElementPath(schemaHandler *schema.SchemaHandler, pathPrefix string, converter *jsonConverter) (elementPath, listPath string, err error) {
	if pathPrefix == "" {
		return "", "", nil
	}
	// checked before List/Element, so a repeated group whose own fields happen to be named
	// List and Element is not mistaken for a three-level LIST
	element, err := lookupSchemaElement(schemaHandler, pathPrefix, converter)
	if err != nil {
		return "", "", err
	}
	if element != nil && element.GetRepetitionType() == format.FieldRepetitionType_REPEATED {
		if schema.ReadsAsList(schemaHandler, schemaHandler.MapIndex[pathPrefix]) {
			listPath = pathPrefix + common.ParGoPathDelimiter + "List" + common.ParGoPathDelimiter + "Element"
		}
		return pathPrefix, listPath, nil
	}
	return pathPrefix + common.ParGoPathDelimiter + "List" + common.ParGoPathDelimiter + "Element", "", nil
}

// lookupSchemaElement resolves a conversion path, named from the root the data sits at.
func lookupSchemaElement(schemaHandler *schema.SchemaHandler, path string, converter *jsonConverter) (*format.SchemaElement, error) {
	if schemaHandler == nil {
		return nil, nil
	}
	// A nil element is normal: a handler that does not describe the value passes it
	// through untouched, where an error means the handler itself is inconsistent.
	if cached, ok := converter.schemaCache.Load(path); ok {
		element, _ := cached.(*format.SchemaElement)
		return element, nil
	}

	var element *format.SchemaElement
	if schemaIndex, exists := schemaHandler.MapIndex[path]; exists {
		// every index is a position in SchemaElements by construction, so a stale one means
		// the two have been mutated apart and no lookup on this handler can be trusted
		if int(schemaIndex) < 0 || int(schemaIndex) >= len(schemaHandler.SchemaElements) {
			return nil, fmt.Errorf("schema handler is inconsistent: path %q maps to element %d of %d",
				columnpath.FromInternal(schemaHandler.InPathToExPath, path), schemaIndex, len(schemaHandler.SchemaElements))
		}
		element = schemaHandler.SchemaElements[schemaIndex]
	}
	converter.schemaCache.Store(path, element)
	return element, nil
}

// keyOnlyMapKeys converts the keys of a struct holding a MAP without a value, found by position in the schema.
func keyOnlyMapKeys(val reflect.Value, schemaHandler *schema.SchemaHandler, pathPrefix string, converter *jsonConverter) ([]any, bool, error) {
	if schemaHandler == nil {
		return nil, false, nil
	}
	idx, ok := schemaHandler.MapIndex[pathPrefix]
	if !ok {
		return nil, false, nil
	}
	keyIdx, ok := schema.KeyOnlyMapKey(schemaHandler, idx)
	if !ok {
		return nil, false, nil
	}
	keyPath, ok := schemaHandler.IndexMap[keyIdx]
	if !ok {
		return nil, true, inconsistentKeyPath(schemaHandler, pathPrefix, keyIdx)
	}
	names := common.StrToPath(keyPath)
	if len(names) < 2 {
		return nil, true, inconsistentKeyPath(schemaHandler, pathPrefix, keyIdx)
	}
	entries := val.FieldByName(names[len(names)-2])
	// A value that does not hold the schema's levels renders as the struct it is.
	if !entries.IsValid() || entries.Kind() != reflect.Slice {
		return nil, false, nil
	}
	entryType := entries.Type().Elem()
	if entryType.Kind() == reflect.Pointer {
		entryType = entryType.Elem()
	}
	if entryType.Kind() != reflect.Struct {
		return nil, false, nil
	}
	if _, ok := entryType.FieldByName(names[len(names)-1]); !ok {
		return nil, false, nil
	}
	keys := make([]any, entries.Len())
	for i := range entries.Len() {
		// A nil entry renders as null, as a nil element of any list does.
		entry := reflect.Indirect(entries.Index(i))
		if !entry.IsValid() {
			continue
		}
		converted, err := convertValueToJSONFriendlyWithContext(entry.FieldByName(names[len(names)-1]), schemaHandler, keyPath, converter)
		if err != nil {
			return nil, true, fmt.Errorf("convert map key %d: %w", i, err)
		}
		keys[i] = converted
	}
	return keys, true, nil
}

// inconsistentKeyPath reports a MAP key that the handler gives no usable path.
func inconsistentKeyPath(schemaHandler *schema.SchemaHandler, pathPrefix string, keyIdx int32) error {
	return fmt.Errorf("schema handler is inconsistent: the key of MAP %q, element %d, has no path",
		columnpath.FromInternal(schemaHandler.InPathToExPath, pathPrefix), keyIdx)
}

// isOldListStruct reports whether a struct is a LIST-annotated group whose repeated field is the element itself.
func isOldListStruct(val reflect.Value, schemaHandler *schema.SchemaHandler, pathPrefix string, converter *jsonConverter) (bool, error) {
	if pathPrefix == "" || val.NumField() != 1 || val.Type().Field(0).Type.Kind() != reflect.Slice {
		return false, nil
	}
	// Without the annotation this is a plain nested repeated field, which must keep its key.
	group, err := lookupSchemaElement(schemaHandler, pathPrefix, converter)
	if err != nil || group == nil || !schema.IsListAnnotated(group) {
		return false, err
	}
	childPath := pathPrefix + common.ParGoPathDelimiter + val.Type().Field(0).Name
	child, err := lookupSchemaElement(schemaHandler, childPath, converter)
	if err != nil || child == nil || child.GetRepetitionType() != format.FieldRepetitionType_REPEATED {
		return false, err
	}
	// A three-level wrapper holds the element one level down; under the spec's
	// backward-compatibility rules any other repeated field is the element.
	return !schemaHandler.IsListWrapper(schemaHandler.MapIndex[childPath]), nil
}
