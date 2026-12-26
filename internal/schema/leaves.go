package schema

import (
	"fmt"

	"github.com/parquet-tools/parquet/format"
)

// indexLeaves records the leaf columns in schema order and each element's maximum levels; it needs parents.
func (sh *SchemaHandler) indexLeaves() {
	n := len(sh.SchemaElements)
	sh.leaves = make([]int32, 0, n)
	sh.leafOrdinals = make([]int32, n)
	sh.leafStarts = make([]int32, n)
	sh.leafEnds = make([]int32, n)
	sh.definitionLevels = make([]int32, n)
	sh.repetitionLevels = make([]int32, n)
	// Elements after the root's subtree form trees of their own, which hold no columns.
	reached := make([]bool, n)
	for i := range n {
		sh.leafOrdinals[i] = -1
		sh.leafStarts[i] = int32(len(sh.leaves))
		sh.leafEnds[i] = sh.leafStarts[i]
		// Elements are listed depth first, so a parent's levels are known before its children's.
		parent := sh.parents[i]
		reached[i] = i == 0 || parent >= 0 && reached[parent]
		if i == 0 || !reached[i] {
			continue
		}
		dl, rl := sh.definitionLevels[parent], sh.repetitionLevels[parent]
		if se := sh.SchemaElements[i]; se != nil {
			switch se.GetRepetitionType() {
			case format.FieldRepetitionType_REQUIRED:
			case format.FieldRepetitionType_REPEATED:
				dl, rl = dl+1, rl+1
			default:
				dl++
			}
		}
		sh.definitionLevels[i], sh.repetitionLevels[i] = dl, rl
		if IsLeaf(sh, int32(i)) {
			sh.leafOrdinals[i] = int32(len(sh.leaves))
			sh.leaves = append(sh.leaves, int32(i))
			sh.leafEnds[i]++
		}
	}
	// A subtree's leaves are contiguous, so each ends where its last descendant's do.
	for i := n - 1; i > 0; i-- {
		if parent := sh.parents[i]; reached[i] {
			sh.leafEnds[parent] = max(sh.leafEnds[parent], sh.leafEnds[i])
		}
	}
}

// Leaves returns the indexes of the leaf columns in schema order.
func Leaves(sh *SchemaHandler) []int32 {
	if sh == nil {
		return nil
	}
	return sh.leaves
}

// CheckLeaf reports an error unless the element at index is a leaf column.
func CheckLeaf(sh *SchemaHandler, index int32) error {
	if err := checkElement(sh, index); err != nil {
		return err
	}
	// A group, a leaf outside the root's subtree, or an unindexed handler has no leaf ordinal.
	if LeafOrdinal(sh, index) >= 0 {
		return nil
	}
	return fmt.Errorf("%s is not a leaf column", describe(sh, index))
}

// describe names the element at index for a message, by its index when it has no path.
func describe(sh *SchemaHandler, index int32) string {
	if name := Display(sh, index); name != "" {
		return "column " + name
	}
	return fmt.Sprintf("schema element %d", index)
}

// checkElement reports an error unless sh has an element at index.
func checkElement(sh *SchemaHandler, index int32) error {
	if sh == nil || index < 0 || int(index) >= len(sh.SchemaElements) || sh.SchemaElements[index] == nil {
		return fmt.Errorf("no schema element at index %d", index)
	}
	return nil
}

// LeafOrdinal returns the position among Leaves of the leaf at index, or -1 if it is not a leaf column.
func LeafOrdinal(sh *SchemaHandler, index int32) int {
	if sh == nil || index < 0 || int(index) >= len(sh.leafOrdinals) {
		return -1
	}
	return int(sh.leafOrdinals[index])
}

// LeafRange returns the positions among Leaves, from first up to end, of the leaves under the element at index.
func LeafRange(sh *SchemaHandler, index int32) (int, int) {
	if sh == nil || index < 0 || int(index) >= len(sh.leafEnds) {
		return 0, 0
	}
	return int(sh.leafStarts[index]), int(sh.leafEnds[index])
}

// MaxLevels returns the maximum definition and repetition levels of the element at index.
func MaxLevels(sh *SchemaHandler, index int32) (int32, int32) {
	if sh == nil || index < 0 || int(index) >= len(sh.definitionLevels) {
		return 0, 0
	}
	return sh.definitionLevels[index], sh.repetitionLevels[index]
}
