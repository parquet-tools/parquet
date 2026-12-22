package schema

import (
	"errors"

	"github.com/parquet-tools/parquet/format"
)

// ValidateElements checks sh as a schema to write with, returning the index of the first element that fails.
func ValidateElements(sh *SchemaHandler) (int32, error) {
	for i, se := range sh.SchemaElements {
		idx := int32(i)
		if err := ValidateAnnotation(se); err != nil {
			return idx, err
		}
		if err := validateFixedLength(se); err != nil {
			return idx, err
		}
		if idx == 0 && (se.ConvertedType != nil || se.LogicalType != nil) {
			return idx, errors.New("the root cannot carry an annotation")
		}
		if err := validateCollectionLayout(sh, idx); err != nil {
			return idx, err
		}
	}
	return 0, nil
}

// validateCollectionLayout reports a LIST or MAP group of sh at idx whose levels do not form one.
func validateCollectionLayout(sh *SchemaHandler, idx int32) error {
	elem := sh.SchemaElements[idx]
	if IsListAnnotated(elem) {
		return sh.validateListLayout(idx, sh.children())
	}
	// The spec reads a MAP_KEY_VALUE group outside a MAP as a MAP.
	if IsMapAnnotated(elem) || (isLegacyMap(elem) && !IsMapKeyValue(sh, idx)) {
		return sh.validateMapLayout(idx, sh.children())
	}
	return nil
}

func (sh *SchemaHandler) validateListLayout(idx int32, children [][]int32) error {
	if isRepeated(sh.SchemaElements[idx]) {
		return errors.New("a LIST must be OPTIONAL or REQUIRED, not REPEATED")
	}
	// Readers still take the spec's legacy layouts, but writers must not produce them.
	if _, ok := sh.listWrapperIndex(idx, children); !ok {
		return errors.New("a LIST must be three-level: one REPEATED group, not named array or <list>_tuple, holding one OPTIONAL or REQUIRED element")
	}
	return nil
}

func (sh *SchemaHandler) validateMapLayout(idx int32, children [][]int32) error {
	if isRepeated(sh.SchemaElements[idx]) {
		return errors.New("a MAP must be OPTIONAL or REQUIRED, not REPEATED")
	}
	kvIdx, ok := sh.mapKeyValueIndex(idx, children)
	if !ok {
		return errors.New("a MAP must hold one REPEATED group of a key and possibly a value")
	}
	fields := children[kvIdx]
	if sh.SchemaElements[fields[0]].GetRepetitionType() != format.FieldRepetitionType_REQUIRED {
		return errors.New("a MAP key must be REQUIRED")
	}
	if len(fields) == 2 && isRepeated(sh.SchemaElements[fields[1]]) {
		return errors.New("a MAP value must be OPTIONAL or REQUIRED, not REPEATED")
	}
	return nil
}

func isRepeated(elem *format.SchemaElement) bool {
	return elem.GetRepetitionType() == format.FieldRepetitionType_REPEATED
}
