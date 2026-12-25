package reader

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"

	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

// jsonConverter holds configuration and caches for JSON conversion operations
type jsonConverter struct {
	enforceUTF8      bool
	valueMode        types.ValueMode
	fieldCache       sync.Map                // map[reflect.Type]map[string]fieldInfo
	geospatialConfig *types.GeospatialConfig // nil means use default
}

// JSONConvertOption configures ConvertToJSONFriendly behavior.
type JSONConvertOption func(*jsonConverter)

// WithGeospatialConfig sets a custom GeospatialConfig for geospatial type rendering.
// If not provided or nil, the default config (Hex for GEOMETRY, GeoJSON for GEOGRAPHY) is used.
func WithGeospatialConfig(cfg *types.GeospatialConfig) JSONConvertOption {
	return func(converter *jsonConverter) { converter.geospatialConfig = cfg }
}

// WithEnforceUTF8 enables UTF-8 validation for STRING, UTF8, JSON and ENUM values.
func WithEnforceUTF8(enabled bool) JSONConvertOption {
	return func(converter *jsonConverter) { converter.enforceUTF8 = enabled }
}

// WithValueMode renders every leaf value in mode: interpreted (the default) or raw physical values.
func WithValueMode(mode types.ValueMode) JSONConvertOption {
	return func(converter *jsonConverter) { converter.valueMode = mode }
}

type fieldInfo struct {
	name  string
	index []int
}

// ConvertToJSONFriendly converts parquet data to JSON-friendly format by applying logical type conversions.
// Optional JSONConvertOption values can be passed to customize behavior (e.g., WithGeospatialConfig).
func ConvertToJSONFriendly(data any, schemaHandler *schema.SchemaHandler, opts ...JSONConvertOption) (any, error) {
	converter := &jsonConverter{}
	for _, opt := range opts {
		opt(converter)
	}
	// Checking here reports a bad mode even for data with no leaf values to convert.
	if !converter.valueMode.IsValid() {
		return nil, fmt.Errorf("%w %d", types.ErrUnsupportedValueMode, int(converter.valueMode))
	}
	// Every node comes from the handler's indexes, so they must still match its elements.
	if err := schema.CheckIndexes(schemaHandler); err != nil {
		return nil, err
	}
	// The data sits at the root, or with no schema at no element, which passes values through.
	root := int32(-1)
	if schemaHandler != nil && len(schemaHandler.SchemaElements) > 0 {
		root = 0
	}
	val := reflect.ValueOf(data)
	if val.IsValid() && (val.Kind() == reflect.Slice || val.Kind() == reflect.Array) {
		rows := make([]any, val.Len())
		for i := range val.Len() {
			converted, err := convertValueToJSONFriendlyWithContext(val.Index(i), schemaHandler, root, converter)
			if err != nil {
				return nil, fmt.Errorf("convert row %d: %w", i, err)
			}
			rows[i] = converted
		}
		return rows, nil
	}
	return convertValueToJSONFriendlyWithContext(val, schemaHandler, root, converter)
}

// convertValueToJSONFriendlyWithContext recursively converts a value at the element at node, -1 for none, to JSON-friendly format
func convertValueToJSONFriendlyWithContext(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32, converter *jsonConverter) (any, error) {
	if !val.IsValid() {
		return nil, nil
	}

	switch val.Kind() {
	case reflect.Interface:
		if val.IsNil() {
			return nil, nil
		}
		return convertValueToJSONFriendlyWithContext(val.Elem(), schemaHandler, node, converter)

	case reflect.Pointer:
		if val.IsNil() {
			return nil, nil
		}
		return convertValueToJSONFriendlyWithContext(val.Elem(), schemaHandler, node, converter)

	case reflect.Slice:
		if isPrimitiveByteSlice(val, schemaHandler, node) {
			return convertPrimitiveToJSONFriendly(val, schemaHandler, node, converter)
		}
		return convertSliceToJSONFriendly(val, schemaHandler, node, converter)

	case reflect.Map:
		return convertMapToJSONFriendly(val, schemaHandler, node, converter)

	case reflect.Struct:
		return convertStructToJSONFriendly(val, schemaHandler, node, converter)

	default:
		return convertPrimitiveToJSONFriendly(val, schemaHandler, node, converter)
	}
}

// convertSliceToJSONFriendly optimized slice conversion
func convertSliceToJSONFriendly(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32, converter *jsonConverter) (any, error) {
	element, inner := listElementNodes(schemaHandler, node)
	if inner < 0 {
		return convertSliceElements(val, schemaHandler, element, converter)
	}
	// A REPEATED LIST has two slices at one node: this is its repetition, and each element is a LIST.
	result := make([]any, val.Len())
	for i := range val.Len() {
		elem := val.Index(i)
		for (elem.Kind() == reflect.Interface || elem.Kind() == reflect.Pointer) && !elem.IsNil() {
			elem = elem.Elem()
		}
		var converted any
		var err error
		if elem.Kind() == reflect.Slice {
			converted, err = convertSliceElements(elem, schemaHandler, inner, converter)
		} else {
			converted, err = convertValueToJSONFriendlyWithContext(elem, schemaHandler, element, converter)
		}
		if err != nil {
			return nil, fmt.Errorf("convert list element %d: %w", i, err)
		}
		result[i] = converted
	}
	return result, nil
}

// convertSliceElements converts each element of val at elementPath.
func convertSliceElements(val reflect.Value, schemaHandler *schema.SchemaHandler, elementPath int32, converter *jsonConverter) (any, error) {
	result := make([]any, val.Len())
	for i := range val.Len() {
		converted, err := convertValueToJSONFriendlyWithContext(val.Index(i), schemaHandler, elementPath, converter)
		if err != nil {
			return nil, fmt.Errorf("convert list element %d: %w", i, err)
		}
		result[i] = converted
	}
	return result, nil
}

// FormatJSONMapKey formats a converted MAP key as a JSON object property name.
func FormatJSONMapKey(key any) (string, error) {
	if group, ok := key.(map[string]any); ok {
		var buf strings.Builder
		encoder := json.NewEncoder(&buf)
		encoder.SetEscapeHTML(false)
		if err := encoder.Encode(group); err != nil {
			return "", fmt.Errorf("encode struct map key: %w", err)
		}
		return strings.TrimSuffix(buf.String(), "\n"), nil
	}
	return fmt.Sprint(key), nil
}

// convertMapToJSONFriendly optimized map conversion
func convertMapToJSONFriendly(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32, converter *jsonConverter) (any, error) {
	result := make(map[string]any)
	keyValue := goChild(schemaHandler, node, "Key_value")
	keyPath, valuePath := goChild(schemaHandler, keyValue, "Key"), goChild(schemaHandler, keyValue, "Value")

	for _, key := range val.MapKeys() {
		converted, err := convertValueToJSONFriendlyWithContext(key, schemaHandler, keyPath, converter)
		if err != nil {
			return nil, fmt.Errorf("convert map key: %w", err)
		}
		keyStr, err := FormatJSONMapKey(converted)
		if err != nil {
			return nil, err
		}

		converted, err = convertValueToJSONFriendlyWithContext(val.MapIndex(key), schemaHandler, valuePath, converter)
		if err != nil {
			return nil, fmt.Errorf("convert map value for key %q: %w", keyStr, err)
		}
		result[keyStr] = converted
	}
	return result, nil
}

// convertStructToJSONFriendly optimized struct conversion with field caching
func convertStructToJSONFriendly(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32, converter *jsonConverter) (any, error) {
	valType := val.Type()

	// Special handling for types.Variant: decode the variant binary data
	if valType == reflect.TypeOf(types.Variant{}) {
		variant := val.Interface().(types.Variant)
		decoded, err := types.ConvertVariantValue(variant)
		if err != nil {
			return nil, err
		}
		return decoded, nil
	}

	// A MAP without a value renders as its keys, as PyArrow and Polars read it.
	keys, ok, err := keyOnlyMapKeys(val, schemaHandler, node, converter)
	if err != nil {
		return nil, err
	}
	if ok {
		return keys, nil
	}

	// A two-level list group renders as its values, not as an object wrapping them.
	if element, ok := oldListElement(val, schemaHandler, node); ok {
		return convertValueToJSONFriendlyWithContext(val.Field(0), schemaHandler, element, converter)
	}

	result := make(map[string]any)
	var fieldMap map[string]fieldInfo

	fieldMapInterface, exists := converter.fieldCache.Load(valType)
	if !exists {
		fieldMap = make(map[string]fieldInfo)
		for i := range val.NumField() {
			if field := valType.Field(i); field.IsExported() {
				fieldMap[field.Name] = fieldInfo{
					name:  getFieldNameFromTag(field),
					index: field.Index,
				}
			}
		}
		converter.fieldCache.Store(valType, fieldMap)
	} else {
		fieldMap = fieldMapInterface.(map[string]fieldInfo)
	}

	for i := range val.NumField() {
		field := valType.Field(i)
		fieldVal := val.Field(i)

		if !fieldVal.CanInterface() {
			continue
		}

		fInfo, exists := fieldMap[field.Name]
		if !exists {
			continue
		}

		converted, err := convertValueToJSONFriendlyWithContext(fieldVal, schemaHandler, goChild(schemaHandler, node, field.Name), converter)
		if err != nil {
			return nil, fmt.Errorf("convert field %s: %w", field.Name, err)
		}
		result[fInfo.name] = converted
	}
	return result, nil
}

// convertPrimitiveToJSONFriendly optimized primitive conversion with schema caching
func convertPrimitiveToJSONFriendly(val reflect.Value, schemaHandler *schema.SchemaHandler, node int32, converter *jsonConverter) (any, error) {
	schemaElement := lookupSchemaElement(schemaHandler, node)
	// A group has no physical type, and a value sits at one only when rooted there.
	if schemaElement == nil || schemaElement.Type == nil {
		return val.Interface(), nil
	}

	typeOpts := []types.ValueOption{types.WithValueMode(converter.valueMode)}
	if converter.enforceUTF8 {
		typeOpts = append(typeOpts, types.WithEnforceUTF8(true))
	}
	if converter.geospatialConfig != nil {
		typeOpts = append(typeOpts, types.WithGeospatialConfig(converter.geospatialConfig))
	}
	// ConvertValue returns the substitute alongside the error; the conversion abandons it,
	// so one value it cannot render costs the batch rather than hiding in it.
	converted, err := types.ConvertValue(val.Interface(), schemaElement, typeOpts...)
	if err != nil {
		return nil, err
	}
	return converted, nil
}
