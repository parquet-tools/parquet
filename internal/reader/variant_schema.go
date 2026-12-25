package reader

import (
	"maps"
	"slices"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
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
	if file == nil || file == requested || len(schema.Variants(requested)) == 0 || !anyShredded(file) {
		return requested, nil
	}
	// Only the metadata leaf is in every VARIANT layout, so it finds the file's group.
	mapping := &columnSchemaMapping{}
	groups := make(map[int]fileVariant) // by requested VARIANT group index
	for _, index := range schema.Variants(requested) {
		// A VARIANT the request shreds itself is matched as written.
		info := schema.VariantInfo(requested, index)
		if shreddedLayout(info) {
			continue
		}
		leaf := mapping.leafOrdinal(requested, pr.fileSchemaHandler, info.MetadataIdx, pr.caseInsensitive)
		if leaf < 0 || len(mapping.leafPaths[leaf]) < 2 {
			continue
		}
		elements := mapping.leafPaths[leaf]
		group := slices.Index(file.SchemaElements, elements[len(elements)-2])
		if fileInfo := schema.VariantInfo(file, int32(group)); fileInfo != nil && shreddedLayout(fileInfo) {
			groups[int(index)] = fileVariant{index: group, names: elementNames(elements[:len(elements)-1])}
		}
	}
	if len(groups) == 0 {
		return requested, nil
	}
	spliced, positions := spliceVariants(requested, file, groups)
	spliced = schema.Snapshot(spliced)
	return spliced, pr.checkFileVariants(spliced, file, groups, positions)
}

// spliceVariants copies requested with each VARIANT in groups taking the children of its file group,
// and returns where each group lands in the copy.
func spliceVariants(requested, file *schema.SchemaHandler, groups map[int]fileVariant) (*schema.SchemaHandler, map[int]int32) {
	spliced := &schema.SchemaHandler{}
	positions := make(map[int]int32, len(groups))
	for i := 0; i < len(requested.SchemaElements); {
		group, ok := groups[i]
		if !ok {
			spliced.SchemaElements = append(spliced.SchemaElements, requested.SchemaElements[i])
			spliced.Infos = append(spliced.Infos, requested.Infos[i])
			i++
			continue
		}
		// The requested group keeps its own names and annotation and takes the file's children.
		positions[i] = int32(len(spliced.SchemaElements))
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
	return spliced, positions
}

// checkFileVariants refuses a spliced VARIANT column that another file column matches more closely, as case folding allows.
func (pr *ParquetReader) checkFileVariants(spliced, file *schema.SchemaHandler, groups map[int]fileVariant, positions map[int]int32) error {
	mapping := &columnSchemaMapping{}
	leaves := schema.Leaves(spliced)
	for _, i := range slices.Sorted(maps.Keys(groups)) {
		group := groups[i]
		first, end := schema.LeafRange(spliced, positions[i])
		for _, index := range leaves[first:end] {
			// A column without one matching file leaf fails later, with the reason.
			leaf := mapping.leafOrdinal(spliced, pr.fileSchemaHandler, index, pr.caseInsensitive)
			if leaf >= 0 && !slices.Contains(mapping.leafPaths[leaf], file.SchemaElements[group.index]) {
				return perr.Errorf(perr.ErrSchemaMismatch, "column %s reads file column %s, outside the file's VARIANT %s",
					columnDisplayName(spliced, index), columnpath.Format(elementNames(mapping.leafPaths[leaf])), columnpath.Format(group.names))
			}
		}
	}
	return nil
}

// shreddedLayout reports a VARIANT with typed_value columns or without a value column.
func shreddedLayout(info *schema.VariantSchemaInfo) bool {
	return info.IsShredded || info.ValueIdx < 0
}

// anyShredded reports whether any VARIANT of sh has a shredded layout.
func anyShredded(sh *schema.SchemaHandler) bool {
	for _, index := range schema.Variants(sh) {
		if shreddedLayout(schema.VariantInfo(sh, index)) {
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
