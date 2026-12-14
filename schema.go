package parquet

import ischema "github.com/parquet-tools/parquet/internal/schema"

// PathDelimiter separates components in Parquet column paths.
const PathDelimiter = ischema.PathDelimiter

// SchemaHandler describes a Parquet file's schema and column path mappings.
type SchemaHandler = ischema.SchemaHandler

// Tag describes a parsed Parquet struct field tag.
type Tag = ischema.Tag

// VariantSchemaInfo describes the component columns of a VARIANT schema group.
type VariantSchemaInfo = ischema.VariantSchemaInfo

// Exported schema constructors and column path helpers.
var (
	PathToStr                      = ischema.PathToStr
	StrToPath                      = ischema.StrToPath
	NewSchemaHandlerFromJSON       = ischema.NewSchemaHandlerFromJSON
	NewSchemaHandlerFromStruct     = ischema.NewSchemaHandlerFromStruct
	NewSchemaHandlerFromSchemaList = ischema.NewSchemaHandlerFromSchemaList
	NewSchemaHandlerFromMetadata   = ischema.NewSchemaHandlerFromMetadata
	DecodeStatisticsMinMax         = ischema.DecodeStatisticsMinMax
)
