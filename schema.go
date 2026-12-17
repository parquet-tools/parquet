package parquet

import (
	ischema "github.com/parquet-tools/parquet/internal/schema"
)

// PathDelimiter separates path segments in internal column path strings.
const PathDelimiter = ischema.PathDelimiter

// SchemaHandler holds a Parquet schema tree, column index mappings, and value-column paths.
type SchemaHandler = ischema.SchemaHandler

// Tag holds parsed parquet struct-tag or metadata attributes for a schema field.
type Tag = ischema.Tag

// VariantSchemaInfo describes a VARIANT group column and its metadata/value/typed_value children.
type VariantSchemaInfo = ischema.VariantSchemaInfo

// Item represents an intermediate node while constructing a schema from struct tags or metadata.
type Item = ischema.Item

// JSONSchemaItemType represents a node in a JSON schema definition.
type JSONSchemaItemType = ischema.JSONSchemaItemType

// PathMapType maps hierarchical schema paths to internal indices.
type PathMapType = ischema.PathMapType

var (
	// PathToStr joins path segments using PathDelimiter.
	PathToStr = ischema.PathToStr
	// StrToPath splits a PathDelimiter-separated path string into segments.
	StrToPath = ischema.StrToPath
	// StringToVariableName converts a schema field name to an exported Go identifier.
	StringToVariableName = ischema.StringToVariableName
	// NewSchemaHandlerFromJSON builds a SchemaHandler from a JSON schema document.
	NewSchemaHandlerFromJSON = ischema.NewSchemaHandlerFromJSON
	// NewSchemaHandlerFromStruct builds a SchemaHandler from a Go struct type or pointer.
	NewSchemaHandlerFromStruct = ischema.NewSchemaHandlerFromStruct
	// NewSchemaHandlerFromSchemaList builds a SchemaHandler from raw Thrift schema elements.
	NewSchemaHandlerFromSchemaList = ischema.NewSchemaHandlerFromSchemaList
	// NewSchemaHandlerFromMetadata builds a SchemaHandler from CSV column metadata entries.
	NewSchemaHandlerFromMetadata = ischema.NewSchemaHandlerFromMetadata
	// NewSchemaHandlerFromSchemaHandler copies an existing SchemaHandler.
	NewSchemaHandlerFromSchemaHandler = ischema.NewSchemaHandlerFromSchemaHandler
	// DecodeStatisticsMinMax decodes column chunk min/max statistics according to the schema element.
	DecodeStatisticsMinMax = ischema.DecodeStatisticsMinMax
	// DeepCopy copies tag metadata from src to dst.
	DeepCopy = ischema.DeepCopy
	// GetLogicalTypeFromTag builds a Thrift LogicalType from a parsed Tag.
	GetLogicalTypeFromTag = ischema.GetLogicalTypeFromTag
	// NewSchemaElementFromTagMap builds a Thrift SchemaElement from a parsed Tag.
	NewSchemaElementFromTagMap = ischema.NewSchemaElementFromTagMap
	// ValidateEncodingForDataPageVersion checks whether an encoding is valid for a data page version.
	ValidateEncodingForDataPageVersion = ischema.ValidateEncodingForDataPageVersion
	// ValidateGroupTypes verifies that no group node carries a physical type.
	ValidateGroupTypes = ischema.ValidateGroupTypes
	// ValidateSchemaElement validates a Thrift SchemaElement.
	ValidateSchemaElement = ischema.ValidateSchemaElement
	// ValidateTagAnnotations validates logical and physical type annotations on a Tag.
	ValidateTagAnnotations = ischema.ValidateTagAnnotations
	// NewItem creates an empty schema builder Item.
	NewItem = ischema.NewItem
	// NewJSONSchemaItem creates an empty JSONSchemaItemType.
	NewJSONSchemaItem = ischema.NewJSONSchemaItem
	// NewPathMap creates a PathMapType rooted at path.
	NewPathMap = ischema.NewPathMap
	// GetKeyTagMap extracts the map-key Tag from a MAP column Tag.
	GetKeyTagMap = ischema.GetKeyTagMap
	// GetValueTagMap extracts the element/value Tag from a LIST or MAP column Tag.
	GetValueTagMap = ischema.GetValueTagMap
	// StringToTag parses a parquet struct tag string into a Tag.
	StringToTag = ischema.StringToTag
)

// ValidateSchema checks a tagged struct or pointer, JSON schema string, CSV metadata []string, schema handler or raw schema list without file I/O.
func ValidateSchema(obj any) error {
	return ischema.ValidateSchema(obj)
}
