package schema

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
)

// SchemaHandler holds a Parquet schema tree: its elements, their tags, and indexes over them.
type SchemaHandler struct {
	SchemaElements []*format.SchemaElement
	Infos          []*Tag

	// Cached data for performance
	mapKeyFields []bool
	childrenMap  [][]int32          // childrenMap[i] contains child indices of element i
	parents      []int32            // parents[i] is the parent of element i, -1 for the root
	childNames   []map[string]int32 // childNames[i] finds a child of group i by file name
	childGoNames []map[string]int32 // childGoNames[i] finds a child of group i by Go name
	elementTypes []reflect.Type     // cached types from GetTypes()

	leaves           []int32 // leaf column indexes in schema order
	leafOrdinals     []int32 // leafOrdinals[i] is element i's position in leaves, -1 for a group
	leafStarts       []int32 // leaves under element i run from leafStarts[i] up to leafEnds[i]
	leafEnds         []int32
	definitionLevels []int32 // maximum definition level of each element
	repetitionLevels []int32 // maximum repetition level of each element
	variantInfos     map[int32]*VariantSchemaInfo
	variants         []int32 // VARIANT group indexes in schema order
}

// isLeaf reports whether element i is a column; the root is a group even when it has no children.
func (sh *SchemaHandler) isLeaf(i int32) bool {
	return i > 0 && sh.SchemaElements[i].GetNumChildren() == 0
}

// GetColumnNum returns the number of leaf columns.
func (sh *SchemaHandler) GetColumnNum() int64 {
	return int64(len(sh.leaves))
}

// ValidateEncodingsForDataPageVersion checks that all field encodings are compatible
// with the specified data page version. Returns an error if any encoding is incompatible.
func (sh *SchemaHandler) ValidateEncodingsForDataPageVersion(version int32) error {
	for i, info := range sh.Infos {
		if info == nil {
			continue
		}
		// Skip non-leaf elements (groups don't have encodings)
		if sh.SchemaElements[i].GetNumChildren() > 0 {
			continue
		}
		if err := ValidateEncodingForDataPageVersion(info.InName, info.Encoding, version); err != nil {
			return fmt.Errorf("validate encoding for %s: %w", info.InName, err)
		}
	}
	return nil
}

// indexGroups records MAP key subtrees and VARIANT groups.
func (sh *SchemaHandler) indexGroups() {
	sh.variantInfos = make(map[int32]*VariantSchemaInfo)
	sh.variants = nil

	// Build children map if not already done
	if sh.childrenMap == nil {
		sh.childrenMap = sh.buildChildrenMap()
	}

	for i, elem := range sh.SchemaElements {
		if sh.isMapSchema(int32(i), sh.childrenMap) {
			if sh.mapKeyFields == nil {
				sh.mapKeyFields = make([]bool, len(sh.SchemaElements))
			}
			// Parquet stores the entire key subtree immediately before the value.
			pair := sh.childrenMap[sh.childrenMap[i][0]]
			for j := pair[0]; j < pair[1]; j++ {
				sh.mapKeyFields[j] = true
			}
		}
		if elem.LogicalType != nil && elem.LogicalType.VARIANT != nil {
			children := sh.childrenMap[i]
			if info := sh.getVariantSchemaInfo(int32(i), children); info != nil {
				sh.variantInfos[int32(i)] = info
				sh.variants = append(sh.variants, int32(i))
			}
		}
	}
}

// CheckIndexes rejects a handler whose elements or tags changed length after its indexes were built.
func CheckIndexes(sh *SchemaHandler) error {
	// A handler that was never indexed resolves no names, so nothing can reach past its elements.
	if sh == nil || sh.parents == nil {
		return nil
	}
	if n := len(sh.parents); len(sh.SchemaElements) != n || len(sh.Infos) != n {
		return fmt.Errorf("schema handler is inconsistent: %d elements and %d tags, indexed for %d",
			len(sh.SchemaElements), len(sh.Infos), n)
	}
	return nil
}

// VariantInfo returns the VARIANT group at index, or nil if it is not one.
func VariantInfo(sh *SchemaHandler, index int32) *VariantSchemaInfo {
	if sh == nil {
		return nil
	}
	return sh.variantInfos[index]
}

// Variants returns the VARIANT group indexes in schema order.
func Variants(sh *SchemaHandler) []int32 {
	if sh == nil {
		return nil
	}
	return sh.variants
}

func (sh *SchemaHandler) fieldInfo(index int32) (*Tag, error) {
	if sh == nil || index < 0 || int(index) >= len(sh.Infos) || sh.Infos[index] == nil {
		return nil, fmt.Errorf("missing schema information at index %d", index)
	}
	return sh.Infos[index], nil
}

// GetInName returns the internal field name at a schema index.
func (sh *SchemaHandler) GetInName(index int32) (string, error) {
	info, err := sh.fieldInfo(index)
	if err != nil {
		return "", err
	}
	return info.InName, nil
}

// GetExName returns the external field name at a schema index.
func (sh *SchemaHandler) GetExName(index int32) (string, error) {
	info, err := sh.fieldInfo(index)
	if err != nil {
		return "", err
	}
	return info.ExName, nil
}

// GetRootInName returns the root element's internal name, or "" if there is none.
func (sh *SchemaHandler) GetRootInName() string {
	if len(sh.Infos) == 0 || sh.Infos[0] == nil {
		return ""
	}
	return sh.Infos[0].InName
}

// GetRootExName returns the root element's external name, or "" if there is none.
func (sh *SchemaHandler) GetRootExName() string {
	if len(sh.Infos) == 0 || sh.Infos[0] == nil {
		return ""
	}
	return sh.Infos[0].ExName
}
