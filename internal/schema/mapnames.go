package schema

import (
	"slices"

	"github.com/parquet-tools/parquet/format"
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

// mapFields returns the key and, if present, value of the MAP group of sh at idx.
func (sh *SchemaHandler) mapFields(idx int32) ([]int32, bool) {
	if idx < 0 || int(idx) >= len(sh.SchemaElements) {
		return nil, false
	}
	children := sh.children()
	kvIdx, ok := sh.mapKeyValueIndex(idx, children)
	if !ok {
		return nil, false
	}
	return children[kvIdx], true
}

// MapField returns the key, at pos 0, or value, at pos 1, of the MAP group of sh at idx.
func MapField(sh *SchemaHandler, idx int32, pos int) (int32, bool) {
	fields, ok := sh.mapFields(idx)
	if !ok || pos < 0 || pos >= len(fields) {
		return 0, false
	}
	return fields[pos], true
}

// KeyOnlyMapKey returns the key of the MAP group of sh at idx when the MAP has no value.
func KeyOnlyMapKey(sh *SchemaHandler, idx int32) (int32, bool) {
	fields, ok := sh.mapFields(idx)
	if !ok || len(fields) != 1 {
		return 0, false
	}
	return fields[0], true
}

// isLegacyMap reports whether elem carries only the MAP_KEY_VALUE annotation.
func isLegacyMap(elem *format.SchemaElement) bool {
	return elem.LogicalType == nil && elem.GetConvertedType() == format.ConvertedType_MAP_KEY_VALUE
}

// normalizeMapNames gives each MAP's key_value group, key and value the internal names Key_value, Key and Value.
func (sh *SchemaHandler) normalizeMapNames() {
	// Readers must not rely on the names: Impala calls the group map, and others use entries. A key
	// alone reads as its group, whose names inferred structs use, so it keeps them.
	for idx := range sh.SchemaElements {
		if kvIdx, ok := sh.mapKeyValueIndex(int32(idx), sh.childrenMap); ok && len(sh.childrenMap[kvIdx]) == 2 {
			for i, level := range append([]int32{kvIdx}, sh.childrenMap[kvIdx]...) {
				sh.Infos[level].InName = mapInNames[i]
			}
		}
	}
}

// The internal and spec names of a MAP's key_value group, key and value.
var (
	mapInNames = []string{"Key_value", "Key", "Value"}
	mapExNames = []string{"key_value", "key", "value"}
)
