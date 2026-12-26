package schema

import (
	"fmt"
	"slices"

	"github.com/parquet-tools/parquet/internal/columnpath"
)

// Leaves returns the index in SchemaElements of each leaf column, in schema order.
func (sh *SchemaHandler) Leaves() []int32 {
	return slices.Clone(Leaves(sh))
}

// Columns returns the file path of each leaf column, in schema order.
func (sh *SchemaHandler) Columns() []columnpath.Path {
	leaves := Leaves(sh)
	paths := make([]columnpath.Path, len(leaves))
	for i, index := range leaves {
		paths[i] = ColumnPath(sh, index)
	}
	return paths
}

// Lookup returns the index in SchemaElements of the column or group at path; an empty path is the root.
func (sh *SchemaHandler) Lookup(path columnpath.Path) (int32, error) {
	return Lookup(sh, path)
}

// Path returns the file path of the element at index, empty for the root and nil for no element.
func (sh *SchemaHandler) Path(index int32) columnpath.Path {
	return ColumnPath(sh, index)
}

// Children returns the indexes of the children of the element at index, in schema order.
func (sh *SchemaHandler) Children(index int32) []int32 {
	return slices.Clone(Children(sh, index))
}

// MaxDefinitionLevel returns the maximum definition level of the column or group at index.
func (sh *SchemaHandler) MaxDefinitionLevel(index int32) (int32, error) {
	if err := checkElement(sh, index); err != nil {
		return 0, err
	}
	dl, _ := MaxLevels(sh, index)
	return dl, nil
}

// MaxRepetitionLevel returns the maximum repetition level of the column or group at index.
func (sh *SchemaHandler) MaxRepetitionLevel(index int32) (int32, error) {
	if err := checkElement(sh, index); err != nil {
		return 0, err
	}
	_, rl := MaxLevels(sh, index)
	return rl, nil
}

// VariantSchema returns a copy of the layout of the VARIANT group at index.
func (sh *SchemaHandler) VariantSchema(index int32) (*VariantSchemaInfo, error) {
	if err := checkElement(sh, index); err != nil {
		return nil, err
	}
	info := VariantInfo(sh, index)
	if info == nil {
		return nil, fmt.Errorf("%s is not a VARIANT", describe(sh, index))
	}
	copied := *info
	copied.TypedValueIdxs = slices.Clone(info.TypedValueIdxs)
	return &copied, nil
}
