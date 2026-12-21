package schema

import (
	"slices"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

// mapKeyValueIndex returns the repeated key_value group of the MAP at idx, found by position; the value may be omitted.
func (sh *SchemaHandler) mapKeyValueIndex(idx int32, children [][]int32) (int32, bool) {
	// The spec reads a MAP_KEY_VALUE group outside a MAP as a MAP. A MAP's own key_value
	// group never passes for one: its only field would be the key, which is required.
	elem := sh.SchemaElements[idx]
	if (!IsMapAnnotated(elem) && !isLegacyMap(elem)) || len(children[idx]) != 1 {
		return 0, false
	}
	kvIdx := children[idx][0]
	if n := len(children[kvIdx]); sh.SchemaElements[kvIdx].GetRepetitionType() != format.FieldRepetitionType_REPEATED || n < 1 || n > 2 {
		return 0, false
	}
	return kvIdx, true
}

// IsMapKeyValue reports whether the element of sh at idx is the repeated key_value group of a MAP.
func IsMapKeyValue(sh *SchemaHandler, idx int32) bool {
	parentIdx, children, ok := sh.parentOf(idx)
	if !ok {
		return false
	}
	kvIdx, ok := sh.mapKeyValueIndex(parentIdx, children)
	return ok && kvIdx == idx
}

// MapFieldPosition reports whether the element of sh at idx is a MAP's key, at 0, or value, at 1.
func MapFieldPosition(sh *SchemaHandler, idx int32) (int, bool) {
	kvIdx, children, ok := sh.parentOf(idx)
	if !ok || !IsMapKeyValue(sh, kvIdx) {
		return 0, false
	}
	pos := slices.Index(children[kvIdx], idx)
	return pos, pos >= 0
}

// MapField returns the key, at pos 0, or value, at pos 1, of the MAP group of sh at idx.
func MapField(sh *SchemaHandler, idx int32, pos int) (int32, bool) {
	if idx < 0 || int(idx) >= len(sh.SchemaElements) {
		return 0, false
	}
	children := sh.children()
	kvIdx, ok := sh.mapKeyValueIndex(idx, children)
	if !ok || pos < 0 || pos >= len(children[kvIdx]) {
		return 0, false
	}
	return children[kvIdx][pos], true
}

// isLegacyMap reports whether elem carries only the MAP_KEY_VALUE annotation.
func isLegacyMap(elem *format.SchemaElement) bool {
	return elem.LogicalType == nil && elem.GetConvertedType() == format.ConvertedType_MAP_KEY_VALUE
}

// normalizeMapNames gives each MAP's key_value group, key and value the internal names Key_value, Key and Value.
func (sh *SchemaHandler) normalizeMapNames() {
	// Readers must not rely on the names: Impala calls the group map, and others use entries. A key
	// alone reads as its group, whose names JSON rows and inferred structs use, so it keeps them.
	for idx := range sh.SchemaElements {
		if kvIdx, ok := sh.mapKeyValueIndex(int32(idx), sh.childrenMap); ok && len(sh.childrenMap[kvIdx]) == 2 {
			for i, info := range mapLevels(sh.Infos, kvIdx, sh.childrenMap[kvIdx]) {
				info.InName = mapInNames[i]
			}
		}
	}
}

// UseSpecMapNames gives each MAP in sh the file names key_value, key and value and a MAP annotation, as writers must.
func UseSpecMapNames(sh *SchemaHandler) {
	children := sh.children()
	// The slice may be the caller's, so it is copied before an element is replaced.
	elements := slices.Clone(sh.SchemaElements)
	for idx, elem := range elements {
		kvIdx, ok := sh.mapKeyValueIndex(int32(idx), children)
		if !ok {
			continue
		}
		if isLegacyMap(elem) {
			annotated := *elem
			annotated.ConvertedType = common.ToPtr(format.ConvertedType_MAP)
			annotated.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
			elements[idx] = &annotated
		}
		for i, info := range mapLevels(sh.Infos, kvIdx, children[kvIdx]) {
			info.ExName = mapExNames[i]
		}
	}
	sh.SchemaElements = elements
	sh.CreateInExMap()
}

// The internal and spec names of a MAP's key_value group, key and value.
var (
	mapInNames = []string{"Key_value", "Key", "Value"}
	mapExNames = []string{"key_value", "key", "value"}
)

// mapLevels returns the infos of a MAP's key_value group, its key and, when present, its value.
func mapLevels(infos []*Tag, kvIdx int32, fields []int32) []*Tag {
	levels := []*Tag{infos[kvIdx]}
	for _, idx := range fields {
		levels = append(levels, infos[idx])
	}
	return levels
}
