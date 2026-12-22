package schema

import (
	"slices"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

// UseSpecNames gives the levels of each three-level LIST and each MAP in sh the file names writers must use.
func UseSpecNames(sh *SchemaHandler) {
	children := sh.children()
	// A LIST's levels and a MAP's never overlap, so no element is given two names.
	renames := make(map[int32]string)
	// The slice may be the caller's, so it is copied before an element is replaced.
	elements := slices.Clone(sh.SchemaElements)
	for idx, elem := range elements {
		if wrapperIdx, ok := sh.listWrapperIndex(int32(idx), children); ok {
			renames[wrapperIdx], renames[children[wrapperIdx][0]] = "list", "element"
		}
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
		for i, level := range append([]int32{kvIdx}, children[kvIdx]...) {
			renames[level] = mapExNames[i]
		}
	}
	// Only its name makes a <list>_tuple group the element, so it is renamed with its LIST. The
	// names it is compared with are read before any changes.
	tuples := make(map[int32]string)
	for idx, name := range renames {
		if tupleIdx, ok := sh.tupleWrapper(idx, children); ok {
			tuples[tupleIdx] = name + "_tuple"
		}
	}
	for _, names := range []map[int32]string{renames, tuples} {
		for idx, name := range names {
			sh.Infos[idx].ExName = name
		}
	}
	sh.SchemaElements = elements
	sh.CreateInExMap()
}

// tupleWrapper returns the repeated group of the LIST group at idx that only its <list>_tuple name makes the element.
func (sh *SchemaHandler) tupleWrapper(idx int32, children [][]int32) (int32, bool) {
	wrapperIdx, ok := LegacyListElement(sh, idx)
	if !ok || len(children[wrapperIdx]) != 1 || sh.SchemaElements[children[wrapperIdx][0]].GetRepetitionType() == format.FieldRepetitionType_REPEATED {
		return 0, false
	}
	return wrapperIdx, sh.fileName(wrapperIdx) == sh.fileName(idx)+"_tuple"
}
