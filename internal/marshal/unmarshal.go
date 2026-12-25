package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
)

// Record Map KeyValue pair
type KeyValue struct {
	Key   reflect.Value
	Value reflect.Value
}

type MapRecord struct {
	KeyValues []KeyValue
	Index     int
}

type SliceRecord struct {
	Values []reflect.Value
	Index  int
}

type unmarshalState struct {
	schemaHandler     *schema.SchemaHandler
	mapRecords        map[any]*MapRecord
	mapRecordsStack   []reflect.Value
	sliceRecords      map[any]*SliceRecord
	sliceRecordsStack []reflect.Value
	prevType          reflect.Type
	prevFieldName     string
	prevFieldIndex    []int
	prevSlicePo       any
	prevSliceRecord   *SliceRecord
}

// valueIdentity keys an addressable reflect.Value by a typed pointer to its storage, which, unlike
// reflect.Value or uintptr, compares by identity and type and keeps it alive.
func valueIdentity(v reflect.Value) any {
	return v.Addr().Interface()
}

type tableContext struct {
	index            int32    // the element the context leads to
	path             []string // the Go names of the elements from the root down to index
	repetitionLevels []int32
	definitionLevels []int32
	lists            []bool // the element at each depth is a three-level LIST, which a Go slice spans
	unsignedBits     bool
	binaryValue      bool
	repeatedLeaf     bool // the path ends in a REPEATED element, so its values fill the slice there
}

// repeated reports whether the element at depth i is REPEATED, the one kind that raises the repetition level.
func (tc *tableContext) repeated(i int) bool {
	return i > 0 && tc.repetitionLevels[i] > tc.repetitionLevels[i-1]
}

// leafBounds holds, by leaf ordinal, where each column's values start or stop; a missing leaf has none.
type leafBounds map[int]int

// computeTableBounds finds where rows bgn and end start in each table, reporting false when a table lacks row bgn.
func computeTableBounds(tables []*layout.Table, bgn, end int) (leafBounds, leafBounds, bool) {
	tableBgn, tableEnd := make(leafBounds, len(tables)), make(leafBounds, len(tables))
	for leaf, table := range tables {
		if table == nil {
			continue
		}
		ln := len(table.Values)
		num := -1
		tableBgn[leaf], tableEnd[leaf] = -1, -1
		for i := range ln {
			if table.RepetitionLevels[i] == 0 {
				num++
				if num == bgn {
					tableBgn[leaf] = i
				}
				if num == end {
					tableEnd[leaf] = i
					break
				}
			}
		}
		if tableEnd[leaf] < 0 {
			tableEnd[leaf] = ln
		}
		if tableBgn[leaf] < 0 {
			return nil, nil, false
		}
	}
	return tableBgn, tableEnd, true
}

// identifyVariants builds a reconstructor for each VARIANT group and marks the leaves beneath them.
func identifyVariants(sh *schema.SchemaHandler, tables []*layout.Table) ([]*variantReconstructor, []bool, error) {
	variants := schema.Variants(sh)
	if len(variants) == 0 {
		return nil, nil, nil
	}
	reconstructors := make([]*variantReconstructor, 0, len(variants))
	variantLeaves := make([]bool, len(tables))
	for _, index := range variants {
		r, err := newVariantReconstructor(index, schema.VariantInfo(sh, index), tables, sh)
		if err != nil {
			return nil, nil, err
		}
		reconstructors = append(reconstructors, r)
		first, end := schema.LeafRange(sh, index)
		for leaf := first; leaf < end && leaf < len(variantLeaves); leaf++ {
			variantLeaves[leaf] = true
		}
	}
	return reconstructors, variantLeaves, nil
}

// goNames returns the Go names of the elements in chain, which bind them to struct fields.
func goNames(sh *schema.SchemaHandler, chain []int32) ([]string, error) {
	names := make([]string, len(chain))
	for i, index := range chain {
		if int(index) >= len(sh.Infos) || sh.Infos[index] == nil {
			return nil, fmt.Errorf("missing schema information at index %d", index)
		}
		names[i] = sh.Infos[index].InName
	}
	return names, nil
}

func buildTableContext(index int32, sh *schema.SchemaHandler) (tableContext, error) {
	chain := schema.Ancestry(sh, index)
	path, err := goNames(sh, chain)
	if err != nil {
		return tableContext{}, err
	}
	tc := tableContext{
		index:            index,
		path:             path,
		repetitionLevels: make([]int32, len(chain)),
		definitionLevels: make([]int32, len(chain)),
		lists:            make([]bool, len(chain)),
	}
	for i, idx := range chain {
		tc.lists[i] = schema.ReadsAsList(sh, idx)
		tc.definitionLevels[i], tc.repetitionLevels[i] = schema.MaxLevels(sh, idx)
	}
	if len(chain) > 0 {
		leaf := sh.SchemaElements[index]
		tc.unsignedBits = storesUnsignedBits(leaf)
		tc.binaryValue = schema.IsBinaryValue(sh, index)
		tc.repeatedLeaf = leaf.GetRepetitionType() == format.FieldRepetitionType_REPEATED
	}
	return tc, nil
}

// processTable fills root from the rows bgn to end of table, the column or VARIANT group at index.
func (s *unmarshalState) processTable(root reflect.Value, index int32, table *layout.Table, bgn, end int) error {
	tc, err := buildTableContext(index, s.schemaHandler)
	if err != nil {
		return fmt.Errorf("build table context for %s: %w", schema.Display(s.schemaHandler, index), err)
	}

	for _, rc := range s.sliceRecords {
		rc.Index = -1
	}
	for _, rc := range s.mapRecords {
		rc.Index = -1
	}

	s.prevType = nil
	s.prevFieldName = ""
	s.prevFieldIndex = nil
	s.prevSlicePo = nil
	s.prevSliceRecord = nil

	for i := bgn; i < end; i++ {
		rl, dl := table.RepetitionLevels[i], table.DefinitionLevels[i]
		if err := s.processValue(root, &tc, rl, dl, table.Values[i]); err != nil {
			return fmt.Errorf("process row %d of %v: %w", i, schema.Display(s.schemaHandler, index), err)
		}
	}
	return nil
}

// Unmarshal fills dstInterface, a pointer to a slice, with rows bgn to end of tables, one per leaf column of
// schemaHandler in schema order; a nil table leaves its column unread.
func Unmarshal(tables []*layout.Table, bgn, end int, dstInterface any, schemaHandler *schema.SchemaHandler) error {
	rootValue := reflect.ValueOf(dstInterface)
	if !rootValue.IsValid() || rootValue.Kind() != reflect.Pointer || rootValue.IsNil() {
		return fmt.Errorf("dstInterface must be a non-nil pointer")
	}
	leaves := schema.Leaves(schemaHandler)
	if len(tables) > len(leaves) {
		return fmt.Errorf("%d tables for %d leaf columns", len(tables), len(leaves))
	}

	tableBgn, tableEnd, ok := computeTableBounds(tables, bgn, end)
	if !ok {
		return nil
	}

	root := rootValue.Elem()
	variantReconstructors, variantLeaves, err := identifyVariants(schemaHandler, tables)
	if err != nil {
		return err
	}

	state := &unmarshalState{
		schemaHandler: schemaHandler,
		mapRecords:    make(map[any]*MapRecord),
		sliceRecords:  make(map[any]*SliceRecord),
	}

	for leaf, table := range tables {
		if table == nil || (variantLeaves != nil && variantLeaves[leaf]) {
			continue
		}
		if err := state.processTable(root, leaves[leaf], table, tableBgn[leaf], tableEnd[leaf]); err != nil {
			return fmt.Errorf("process table %s: %w", schema.Display(schemaHandler, leaves[leaf]), err)
		}
	}

	// Collection columns build the same row, slice, and map records as their siblings.
	var rowVariants []*variantReconstructor
	for _, r := range variantReconstructors {
		_, rl := schema.MaxLevels(schemaHandler, r.index)
		if r.MetadataTable == nil || rl == 0 {
			rowVariants = append(rowVariants, r)
			continue
		}
		r.elementLevel = rl
		table, err := r.collectionTable(tableBgn, tableEnd)
		if err != nil {
			return fmt.Errorf("reconstruct %s: %w", schema.Display(schemaHandler, r.index), err)
		}
		if err := state.processTable(root, r.index, table, 0, len(table.Values)); err != nil {
			return err
		}
	}

	if err := processVariantReconstruction(rowVariants, root, tableBgn, tableEnd, state.sliceRecords); err != nil {
		return fmt.Errorf("reconstruct variants: %w", err)
	}

	for i := len(state.sliceRecordsStack) - 1; i >= 0; i-- {
		po := state.sliceRecordsStack[i]
		vs := state.sliceRecords[valueIdentity(po)]
		po.Set(reflect.Append(po, vs.Values...))
	}
	for i := len(state.mapRecordsStack) - 1; i >= 0; i-- {
		po := state.mapRecordsStack[i]
		for _, kv := range state.mapRecords[valueIdentity(po)].KeyValues {
			po.SetMapIndex(kv.Key, kv.Value)
		}
	}

	return nil
}
