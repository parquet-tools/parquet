package schema

import (
	"fmt"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
)

// NewSchemaHandlerFromMetadata builds a schema handler from CSV metadata.
func NewSchemaHandlerFromMetadata(mds []string) (*SchemaHandler, error) {
	return builder{}.fromMetadata(mds)
}

func (b builder) fromMetadata(mds []string) (*SchemaHandler, error) {
	schemaList := make([]*format.SchemaElement, 0)
	infos := make([]*Tag, 0)

	rootSchema := format.NewSchemaElement()
	rootSchema.Name = common.ParGoRootInName
	rootNumChildren := int32(len(mds))
	rootSchema.NumChildren = &rootNumChildren
	rt := format.FieldRepetitionType_REQUIRED
	rootSchema.RepetitionType = &rt
	schemaList = append(schemaList, rootSchema)

	rootInfo := &Tag{}
	rootInfo.InName = common.ParGoRootInName
	rootInfo.ExName = common.ParGoRootExName
	rootInfo.RepetitionType = format.FieldRepetitionType_REQUIRED
	infos = append(infos, rootInfo)

	for _, md := range mds {
		info, err := StringToTag(md)
		if err != nil {
			return nil, fmt.Errorf("parse metadata: %w", err)
		}
		infos = append(infos, info)
		schema, err := b.element(info)
		if err != nil {
			return nil, fmt.Errorf("create schema from tag map: %w", err)
		}
		// schema.RepetitionType = parquet.FieldRepetitionTypePtr(parquet.FieldRepetitionType_OPTIONAL)
		schemaList = append(schemaList, schema)
	}
	res, err := NewSchemaHandlerFromSchemaList(schemaList)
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
