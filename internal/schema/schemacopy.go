package schema

import (
	"fmt"
	"strings"

	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schematree"
)

// NewSchemaHandlerFromSchemaHandler checks tree completeness and nonempty, unique sibling names before rebuilding.
func NewSchemaHandlerFromSchemaHandler(sh *SchemaHandler) (*SchemaHandler, error) {
	if sh == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "schema handler is nil")
	}
	if err := schematree.Validate(sh.SchemaElements); err != nil {
		return nil, err
	}
	if len(sh.Infos) != len(sh.SchemaElements) {
		return nil, fmt.Errorf("schema info count %d does not match element count %d", len(sh.Infos), len(sh.SchemaElements))
	}
	for i, info := range sh.Infos {
		if info == nil {
			return nil, fmt.Errorf("schema info %d is nil", i)
		}
		if info.InName == "" {
			return nil, fmt.Errorf("schema info %d has empty InName", i)
		}
		// Internal paths join internal names with the delimiter, so a name must not contain it.
		if strings.Contains(info.InName, common.ParGoPathDelimiter) {
			return nil, fmt.Errorf("schema info %d InName %q contains the path delimiter \\x01", i, info.InName)
		}
		if info.ExName == "" {
			return nil, fmt.Errorf("schema info %d has empty ExName", i)
		}
	}
	if err := sh.ValidateUniqueNames(); err != nil {
		return nil, fmt.Errorf("validate column names: %w", err)
	}
	return newSchemaHandlerFromSchemaHandler(sh), nil
}

// Snapshot rebuilds independent indexes and caches for a schema whose elements and tags are already valid.
func Snapshot(sh *SchemaHandler) *SchemaHandler {
	if sh == nil {
		return nil
	}
	return newSchemaHandlerFromSchemaHandler(sh)
}

func newSchemaHandlerFromSchemaHandler(sh *SchemaHandler) *SchemaHandler {
	schemaHandler := &SchemaHandler{
		SchemaElements: common.CloneMetadata(sh.SchemaElements),
		Infos:          make([]*Tag, len(sh.SchemaElements)),
	}
	for i := range len(sh.SchemaElements) {
		schemaHandler.Infos[i] = new(Tag)
		DeepCopy(sh.Infos[i], schemaHandler.Infos[i])
	}
	schemaHandler.setPaths()
	return schemaHandler
}
