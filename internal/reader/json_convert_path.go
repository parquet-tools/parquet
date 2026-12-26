package reader

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/schema"
)

// structFields returns how each exported field of valType, a struct at node, renders, computing it once per call.
func structFields(valType reflect.Type, schemaHandler *schema.SchemaHandler, node int32, converter *jsonConverter) []fieldInfo {
	cacheKey := fieldCacheKey{valType, node}
	if cached, ok := converter.fieldCache.Load(cacheKey); ok {
		return cached.([]fieldInfo)
	}
	children, keys := schema.Children(schemaHandler, node), schema.JSONKeys(schemaHandler, node)
	childKeys := make(map[int32]string, len(keys))
	for i, key := range keys {
		childKeys[children[i]] = key
	}
	fields := make([]fieldInfo, 0, valType.NumField())
	for i := range valType.NumField() {
		field := valType.Field(i)
		if !field.IsExported() {
			continue
		}
		info := fieldInfo{field: i, name: getFieldNameFromTag(field), child: goChild(schemaHandler, node, field.Name)}
		// An inferred row's tag is its whole key, which json tag rules would cut at a comma or treat as "skip".
		if key, ok := childKeys[info.child]; ok {
			if tag, tagged := field.Tag.Lookup("json"); tagged && tag == key {
				info.name = key
			}
		}
		fields = append(fields, info)
	}
	converter.fieldCache.Store(cacheKey, fields)
	return fields
}

// getFieldNameFromTag returns the name a json tag gives a caller's own struct field, or the field name.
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

// goChild returns the child of the element at node with Go name name, or -1 when there is none.
func goChild(schemaHandler *schema.SchemaHandler, node int32, name string) int32 {
	if child, ok := schema.GoChild(schemaHandler, node, name); ok {
		return child
	}
	return -1
}

// isPrimitiveByteSlice reports whether a byte slice is one column value rather than a list.
func isPrimitiveByteSlice(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32) bool {
	if val.Type().Elem().Kind() != reflect.Uint8 {
		return false
	}
	element := lookupSchemaElement(schemaHandler, node)
	if element == nil || element.Type == nil || element.GetNumChildren() != 0 {
		return false
	}
	// The column decides, not the Go type: a LIST carried in a []byte is still a list, and
	// a repeated primitive names one path for the column ([][]byte) and for its values.
	switch *element.Type {
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_INT96:
		return true
	}
	return false
}

// listElementNodes returns the element of the slice at node and, for a REPEATED LIST, the element each entry holds.
func listElementNodes(schemaHandler *schema.SchemaHandler, node int32) (element, inner int32) {
	if node < 0 {
		return -1, -1
	}
	// A REPEATED column is its own element, checked first so a repeated group with fields named List and
	// Element is not taken for a three-level LIST, whose element is List/Element; -1 is none.
	if se := lookupSchemaElement(schemaHandler, node); se != nil && se.GetRepetitionType() == format.FieldRepetitionType_REPEATED {
		inner = -1
		if schema.ReadsAsList(schemaHandler, node) {
			inner = goChild(schemaHandler, goChild(schemaHandler, node, "List"), "Element")
		}
		return node, inner
	}
	return goChild(schemaHandler, goChild(schemaHandler, node, "List"), "Element"), -1
}

// lookupSchemaElement returns the element at node, or nil for none, which passes a value through untouched.
func lookupSchemaElement(schemaHandler *schema.SchemaHandler, node int32) *format.SchemaElement {
	if schemaHandler == nil || node < 0 || int(node) >= len(schemaHandler.SchemaElements) {
		return nil
	}
	return schemaHandler.SchemaElements[node]
}

// keyOnlyMapKeys converts the keys of a struct holding a MAP without a value, found by position in the schema.
func keyOnlyMapKeys(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32, converter *jsonConverter) ([]any, bool, error) {
	if lookupSchemaElement(schemaHandler, node) == nil {
		return nil, false, nil
	}
	keyIdx, ok := schema.KeyOnlyMapKey(schemaHandler, node)
	if !ok {
		return nil, false, nil
	}
	group := schema.Parent(schemaHandler, keyIdx)
	if group < 0 || schemaHandler.Infos[group] == nil || schemaHandler.Infos[keyIdx] == nil {
		return nil, true, fmt.Errorf("schema handler is inconsistent: the key of MAP %s, element %d, has no path",
			schema.Display(schemaHandler, node), keyIdx)
	}
	groupName, keyName := schemaHandler.Infos[group].InName, schemaHandler.Infos[keyIdx].InName
	entries := val.FieldByName(groupName)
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
	if _, ok := entryType.FieldByName(keyName); !ok {
		return nil, false, nil
	}
	keys := make([]any, entries.Len())
	for i := range entries.Len() {
		// A nil entry renders as null, as a nil element of any list does.
		entry := reflect.Indirect(entries.Index(i))
		if !entry.IsValid() {
			continue
		}
		converted, err := convertValueToJSONFriendlyWithContext(entry.FieldByName(keyName), schemaHandler, keyIdx, converter)
		if err != nil {
			return nil, true, fmt.Errorf("convert map key %d: %w", i, err)
		}
		keys[i] = converted
	}
	return keys, true, nil
}

// oldListElement returns the repeated field of a LIST-annotated group at node that is the element itself.
func oldListElement(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32) (int32, bool) {
	if node < 0 || val.NumField() != 1 || val.Type().Field(0).Type.Kind() != reflect.Slice {
		return -1, false
	}
	// Without the annotation this is a plain nested repeated field, which must keep its key.
	group := lookupSchemaElement(schemaHandler, node)
	if group == nil || !schema.IsListAnnotated(group) {
		return -1, false
	}
	childIdx := goChild(schemaHandler, node, val.Type().Field(0).Name)
	child := lookupSchemaElement(schemaHandler, childIdx)
	if child == nil || child.GetRepetitionType() != format.FieldRepetitionType_REPEATED {
		return -1, false
	}
	// A three-level wrapper holds the element one level down; under the spec's
	// backward-compatibility rules any other repeated field is the element.
	return childIdx, !schemaHandler.IsListWrapper(childIdx)
}
