package marshal

import (
	"fmt"
	"strings"

	"github.com/parquet-tools/parquet/internal/schema"
)

// variantChild is a child element and the leaves with tables beneath it, by leaf ordinal.
type variantChild struct {
	index  int32
	leaves []int
}

// variantChildren holds the children of a group that have columns, by Go name.
type variantChildren map[string]variantChild

func (r *variantReconstructor) findChildTables(node int32) variantChildren {
	if cached, ok := r.children[node]; ok {
		return cached
	}
	if r.children == nil {
		r.children = make(map[int32]variantChildren)
	}
	sh := r.SchemaHandler
	childTables := make(variantChildren)
	for _, child := range schema.Children(sh, node) {
		first, end := schema.LeafRange(sh, child)
		var leaves []int
		for leaf := first; leaf < end; leaf++ {
			if leafTable(r.tables, leaf) != nil {
				leaves = append(leaves, leaf)
			}
		}
		if len(leaves) > 0 {
			childTables[sh.Infos[child].InName] = variantChild{index: child, leaves: leaves}
		}
	}
	r.children[node] = childTables
	return childTables
}

type variantChildNames struct {
	meta, value, typed string
}

func findVariantChildNames(childTables variantChildren) (variantChildNames, bool) {
	var names variantChildNames
	for name := range childTables {
		switch {
		case strings.EqualFold(name, "Metadata"):
			names.meta = name
		case strings.EqualFold(name, "Value"):
			names.value = name
		case isTypedValueName(name):
			names.typed = name
		}
	}
	return names, names.meta != "" || names.value != "" || names.typed != ""
}

func isTypedValueName(name string) bool {
	return strings.EqualFold(name, "Typed_value") || strings.EqualFold(name, "TypedValue")
}

func (r *variantReconstructor) reconstructChildValues(childTables variantChildren, childName string, rowIdx int, tableBgn, tableEnd leafBounds, metadata elementMetadata) ([]any, bool, error) {
	if childName == "" {
		return nil, false, nil
	}
	child := childTables[childName].index
	val, err := r.reconstructValue(child, rowIdx, tableBgn, tableEnd, metadata)
	if err != nil {
		return nil, false, fmt.Errorf("reconstruct child %s: %w", schema.Display(r.SchemaHandler, child), err)
	}
	if slice, ok := val.([]any); ok {
		return slice, true, nil
	}
	if val != nil {
		return []any{val}, true, nil
	}
	return nil, false, nil
}

func (r *variantReconstructor) isChildTablesRepeated(childTables variantChildren) bool {
	leaves := schema.Leaves(r.SchemaHandler)
	for _, child := range childTables {
		for _, leaf := range child.leaves {
			if _, maxRL := schema.MaxLevels(r.SchemaHandler, leaves[leaf]); maxRL > r.elementLevel {
				return true
			}
		}
	}
	return false
}

func (r *variantReconstructor) reconstructElementChildren(
	node int32, rowIdx int, tableBgn, tableEnd leafBounds, metadata elementMetadata,
	childTables variantChildren,
) (any, error) {
	tableValues, maxLen, err := r.collectChildValues(rowIdx, tableBgn, tableEnd, metadata, childTables)
	if err != nil {
		return nil, fmt.Errorf("collect child values for %s: %w", schema.Display(r.SchemaHandler, node), err)
	}
	if maxLen == 0 {
		return nil, nil
	}

	elements := make([]any, maxLen)
	for i := range maxLen {
		elementMap := make(map[string]any)
		for childName, slice := range tableValues {
			if i < len(slice) {
				elementMap[childName] = slice[i]
			}
		}
		elements[i] = elementFromMap(elementMap, metadata.at(i))
	}
	return elements, nil
}

func (r *variantReconstructor) collectChildValues(
	rowIdx int, tableBgn, tableEnd leafBounds, metadata elementMetadata,
	childTables variantChildren,
) (map[string][]any, int, error) {
	tableValues := make(map[string][]any)
	maxLen := 0
	for childName, child := range childTables {
		val, err := r.reconstructValue(child.index, rowIdx, tableBgn, tableEnd, metadata)
		if err != nil {
			return nil, 0, fmt.Errorf("reconstruct child %s: %w", schema.Display(r.SchemaHandler, child.index), err)
		}
		if slice, ok := val.([]any); ok {
			tableValues[childName] = slice
			if len(slice) > maxLen {
				maxLen = len(slice)
			}
		} else if val != nil {
			tableValues[childName] = []any{val}
			if maxLen == 0 {
				maxLen = 1
			}
		}
	}
	return tableValues, maxLen, nil
}

func (r *variantReconstructor) reconstructMapChildren(
	rowIdx int, tableBgn, tableEnd leafBounds, metadata elementMetadata,
	childTables variantChildren,
) (any, error) {
	tableValues := make(map[string][]any)
	maxLen := -1
	isRepeated := false

	for childName, child := range childTables {
		val, err := r.reconstructValue(child.index, rowIdx, tableBgn, tableEnd, metadata)
		if err != nil {
			return nil, fmt.Errorf("reconstruct map child %s: %w", schema.Display(r.SchemaHandler, child.index), err)
		}
		if val == nil {
			continue
		}
		if slice, ok := val.([]any); ok {
			isRepeated = true
			tableValues[childName] = slice
			if maxLen == -1 || len(slice) > maxLen {
				maxLen = len(slice)
			}
		} else {
			tableValues[childName] = []any{val}
			if maxLen == -1 {
				maxLen = 1
			}
		}
	}

	if maxLen == -1 {
		return nil, nil
	}

	if isRepeated {
		results := make([]any, maxLen)
		for i := range maxLen {
			obj := make(map[string]any)
			for childName, slice := range tableValues {
				if i < len(slice) && slice[i] != nil {
					obj[r.SchemaHandler.Infos[childTables[childName].index].ExName] = slice[i]
				}
			}
			results[i] = obj
		}
		return results, nil
	}

	obj := make(map[string]any)
	for childName, slice := range tableValues {
		obj[r.SchemaHandler.Infos[childTables[childName].index].ExName] = slice[0]
	}
	return obj, nil
}
