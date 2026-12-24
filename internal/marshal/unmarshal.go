package marshal

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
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
	path             []string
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

func computeTableBounds(tableMap *map[string]*layout.Table, bgn, end int) (map[string]*layout.Table, map[string]int, map[string]int, bool) {
	tableNeeds := make(map[string]*layout.Table)
	tableBgn, tableEnd := make(map[string]int), make(map[string]int)
	for name, table := range *tableMap {
		tableNeeds[name] = table
		ln := len(table.Values)
		num := -1
		tableBgn[name], tableEnd[name] = -1, -1
		for i := range ln {
			if table.RepetitionLevels[i] == 0 {
				num++
				if num == bgn {
					tableBgn[name] = i
				}
				if num == end {
					tableEnd[name] = i
					break
				}
			}
		}
		if tableEnd[name] < 0 {
			tableEnd[name] = ln
		}
		if tableBgn[name] < 0 {
			return nil, nil, nil, false
		}
	}
	return tableNeeds, tableBgn, tableEnd, true
}

func identifyVariants(schemaHandler *schema.SchemaHandler, tableNeeds map[string]*layout.Table, tableMap *map[string]*layout.Table) (map[string]*variantReconstructor, map[string]string, error) {
	variantReconstructors := make(map[string]*variantReconstructor)
	variantChildPaths := make(map[string]string)
	for variantPath, info := range schemaHandler.VariantSchemas {
		r, err := newVariantReconstructor(variantPath, info, tableMap, schemaHandler)
		if err != nil {
			return nil, nil, err
		}
		variantReconstructors[variantPath] = r
		for childPath := range tableNeeds {
			if strings.HasPrefix(childPath, variantPath+common.ParGoPathDelimiter) {
				variantChildPaths[childPath] = variantPath
			}
		}
	}
	return variantReconstructors, variantChildPaths, nil
}

func buildTableContext(path []string, sh *schema.SchemaHandler) (tableContext, error) {
	tc := tableContext{
		path:             path,
		repetitionLevels: make([]int32, len(path)),
		definitionLevels: make([]int32, len(path)),
		lists:            make([]bool, len(path)),
	}
	var idx int32
	for i := range path {
		curPathStr := common.PathToStr(path[:i+1])
		idx = sh.MapIndex[curPathStr]
		tc.lists[i] = schema.ReadsAsList(sh, idx)
		var err error
		if tc.repetitionLevels[i], err = sh.MaxRepetitionLevel(path[:i+1]); err != nil {
			return tc, fmt.Errorf("max repetition level for %s: %w", columnpath.FromInternal(sh.InPathToExPath, curPathStr), err)
		}
		if tc.definitionLevels[i], err = sh.MaxDefinitionLevel(path[:i+1]); err != nil {
			return tc, fmt.Errorf("max definition level for %s: %w", columnpath.FromInternal(sh.InPathToExPath, curPathStr), err)
		}
	}
	if len(path) > 0 {
		leaf := sh.SchemaElements[idx]
		tc.unsignedBits = storesUnsignedBits(leaf)
		tc.binaryValue = schema.IsBinaryValue(sh, idx)
		tc.repeatedLeaf = leaf.GetRepetitionType() == format.FieldRepetitionType_REPEATED
	}
	return tc, nil
}

func (s *unmarshalState) processTable(root reflect.Value, table *layout.Table, bgn, end int) error {
	tc, err := buildTableContext(table.Path, s.schemaHandler)
	if err != nil {
		return fmt.Errorf("build table context for %s: %w", columnpath.FromInternal(s.schemaHandler.InPathToExPath, common.PathToStr(table.Path)), err)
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
			return fmt.Errorf("process row %d of %v: %w", i, columnpath.FromInternal(s.schemaHandler.InPathToExPath, common.PathToStr(table.Path)), err)
		}
	}
	return nil
}

// Convert the table map to objects slice. dstInterface is a slice of pointers of objects
func Unmarshal(tableMap *map[string]*layout.Table, bgn, end int, dstInterface any, schemaHandler *schema.SchemaHandler) error {
	rootValue := reflect.ValueOf(dstInterface)
	if !rootValue.IsValid() || rootValue.Kind() != reflect.Pointer || rootValue.IsNil() {
		return fmt.Errorf("dstInterface must be a non-nil pointer")
	}

	tableNeeds, tableBgn, tableEnd, ok := computeTableBounds(tableMap, bgn, end)
	if !ok {
		return nil
	}

	root := rootValue.Elem()
	variantReconstructors, variantChildPaths, err := identifyVariants(schemaHandler, tableNeeds, tableMap)
	if err != nil {
		return err
	}

	state := &unmarshalState{
		schemaHandler: schemaHandler,
		mapRecords:    make(map[any]*MapRecord),
		sliceRecords:  make(map[any]*SliceRecord),
	}

	for name, table := range tableNeeds {
		if _, isVariantChild := variantChildPaths[name]; isVariantChild {
			continue
		}
		if err := state.processTable(root, table, tableBgn[name], tableEnd[name]); err != nil {
			return fmt.Errorf("process table %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, name), err)
		}
	}

	// Collection columns build the same row, slice, and map records as their siblings.
	for path, r := range variantReconstructors {
		if r.MetadataTable == nil {
			continue
		}
		rl, err := schemaHandler.MaxRepetitionLevel(common.StrToPath(path))
		if err != nil {
			return err
		}
		if rl == 0 {
			continue
		}
		r.elementLevel = rl
		table, err := r.collectionTable(tableBgn, tableEnd)
		if err != nil {
			return fmt.Errorf("reconstruct %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, path), err)
		}
		if err := state.processTable(root, table, 0, len(table.Values)); err != nil {
			return err
		}
		delete(variantReconstructors, path)
	}

	if err := processVariantReconstruction(variantReconstructors, root, tableBgn, tableEnd, state.sliceRecords); err != nil {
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
