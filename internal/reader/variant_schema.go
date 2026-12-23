package reader

import (
	"maps"
	"slices"
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// fileVariant is the file's VARIANT group that a requested VARIANT takes its columns from.
type fileVariant struct {
	index int      // in the file's SchemaElements
	names []string // external path below the root
}

// withFileVariants gives each VARIANT that requested leaves unshredded the file's own columns where the file shreds it or omits its value.
func (pr *ParquetReader) withFileVariants(requested *schema.SchemaHandler) (*schema.SchemaHandler, error) {
	file := pr.fileSchemaHandler()
	if file == nil || file == requested || len(requested.VariantSchemas) == 0 || !anyShredded(file.VariantSchemas) {
		return requested, nil
	}
	// Only the metadata leaf is in every VARIANT layout, so it finds the file's group.
	mapping := &columnSchemaMapping{}
	groups := make(map[int]fileVariant) // by requested VARIANT group index
	for path, info := range requested.VariantSchemas {
		// A VARIANT the request shreds itself is matched as written.
		if shreddedLayout(info) {
			continue
		}
		leaf := mapping.leafOrdinal(requested, pr.fileSchemaHandler, requested.IndexMap[info.MetadataIdx], pr.caseInsensitive)
		if leaf < 0 || len(mapping.leafPaths[leaf]) < 2 {
			continue
		}
		elements := mapping.leafPaths[leaf]
		group := slices.Index(file.SchemaElements, elements[len(elements)-2])
		if fileInfo := file.VariantSchemas[file.IndexMap[int32(group)]]; fileInfo != nil && shreddedLayout(fileInfo) {
			groups[int(requested.MapIndex[path])] = fileVariant{index: group, names: elementNames(elements[:len(elements)-1])}
		}
	}
	if len(groups) == 0 {
		return requested, nil
	}
	spliced := schema.Snapshot(spliceVariants(requested, file, groups))
	return spliced, pr.checkFileVariants(requested, spliced, file, groups)
}

// spliceVariants copies requested with each VARIANT in groups taking the children of its file group.
func spliceVariants(requested, file *schema.SchemaHandler, groups map[int]fileVariant) *schema.SchemaHandler {
	spliced := &schema.SchemaHandler{}
	for i := 0; i < len(requested.SchemaElements); {
		group, ok := groups[i]
		if !ok {
			spliced.SchemaElements = append(spliced.SchemaElements, requested.SchemaElements[i])
			spliced.Infos = append(spliced.Infos, requested.Infos[i])
			i++
			continue
		}
		// The requested group keeps its own names and annotation and takes the file's children.
		element := *requested.SchemaElements[i]
		element.NumChildren = file.SchemaElements[group.index].NumChildren
		spliced.SchemaElements = append(spliced.SchemaElements, &element)
		spliced.Infos = append(spliced.Infos, requested.Infos[i])
		for j, end := group.index+1, subtreeEnd(file.SchemaElements, group.index); j < end; j++ {
			child := *file.SchemaElements[j]
			// As in a struct schema, an element carries its internal name.
			child.Name = file.Infos[j].InName
			spliced.SchemaElements = append(spliced.SchemaElements, &child)
			spliced.Infos = append(spliced.Infos, file.Infos[j])
		}
		i = subtreeEnd(requested.SchemaElements, i)
	}
	return spliced
}

// checkFileVariants refuses a spliced VARIANT column that another file column matches more closely, as case folding allows.
func (pr *ParquetReader) checkFileVariants(requested, spliced, file *schema.SchemaHandler, groups map[int]fileVariant) error {
	mapping := &columnSchemaMapping{}
	for _, i := range slices.Sorted(maps.Keys(groups)) {
		group := groups[i]
		// Splicing shifts indexes but keeps each group's path.
		prefix := requested.IndexMap[int32(i)] + common.ParGoPathDelimiter
		for _, path := range spliced.ValueColumns {
			if !strings.HasPrefix(path, prefix) {
				continue
			}
			// A column without one matching file leaf fails later, with the reason.
			leaf := mapping.leafOrdinal(spliced, pr.fileSchemaHandler, path, pr.caseInsensitive)
			if leaf >= 0 && !slices.Contains(mapping.leafPaths[leaf], file.SchemaElements[group.index]) {
				return perr.Errorf(perr.ErrSchemaMismatch, "column %s reads file column %s, outside the file's VARIANT %s",
					columnDisplayName(spliced, path), columnpath.Format(elementNames(mapping.leafPaths[leaf])), columnpath.Format(group.names))
			}
		}
	}
	return nil
}

// shreddedLayout reports a VARIANT with typed_value columns or without a value column.
func shreddedLayout(info *schema.VariantSchemaInfo) bool {
	return info.IsShredded || info.ValueIdx < 0
}

// anyShredded reports whether any of variants has a shredded layout.
func anyShredded(variants map[string]*schema.VariantSchemaInfo) bool {
	for _, info := range variants {
		if shreddedLayout(info) {
			return true
		}
	}
	return false
}

// subtreeEnd returns the index just past the element at i and all its descendants.
func subtreeEnd(elements []*format.SchemaElement, i int) int {
	for pending := 1; pending > 0 && i < len(elements); i++ {
		pending += int(elements[i].GetNumChildren()) - 1
	}
	return i
}
