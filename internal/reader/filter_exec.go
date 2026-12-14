package reader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
)

type filterExecState struct {
	plan         *compiledFilter
	extraBuffers map[string]*ColumnBufferType

	currentRG   int
	rgRow       int64
	rgPrepared  bool
	intervals   []rowInterval
	intervalIdx int
}

// WithFilter configures a row predicate evaluated with row-group stats, Bloom filters, page indexes, and exact row filtering.
func WithFilter(node *FilterNode) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.filterNode = node
	})
}

// HasFilter reports whether this reader was configured with a row filter.
func (pr *ParquetReader) HasFilter() bool {
	return pr.filterState != nil
}

func (pr *ParquetReader) initFilter() error {
	if pr.filterNode == nil {
		return nil
	}
	plan, err := pr.compileFilter(pr.filterNode)
	if err != nil {
		return err
	}
	extra := make(map[string]*ColumnBufferType, len(plan.extraCols))
	fileSchema := pr.fileSchemaHandler()
	for _, fc := range plan.extraCols {
		cb, err := newColumnBuffer(
			pr.readerAt(),
			pr.fileSize,
			pr.Footer,
			fileSchema,
			pr.fileSchemaHandler,
			&pr.columnSchema,
			fc.fileInPath,
			pr.pageReadOptions(pr.context(), nil),
			pr.caseInsensitive,
		)
		if err != nil {
			closeColumnBuffers(extra)
			return err
		}
		cb.Reader = pr
		if err := pr.reconfigureOptionalDecryptorForBuffer(cb); err != nil {
			closeColumnBuffer(cb)
			closeColumnBuffers(extra)
			return fmt.Errorf("configure decryptor for filter column %s: %w", columnDisplayName(fileSchema, fc.fileInPath), err)
		}
		extra[fc.tableKey] = cb
	}
	pr.filterState = &filterExecState{
		plan:         plan,
		extraBuffers: extra,
	}
	return nil
}

func (pr *ParquetReader) resetFilterState() error {
	if pr.filterState == nil {
		return nil
	}
	closeColumnBuffers(pr.filterState.extraBuffers)
	pr.filterState.currentRG = 0
	pr.filterState.rgRow = 0
	pr.filterState.rgPrepared = false
	pr.filterState.intervals = nil
	pr.filterState.intervalIdx = 0
	pr.prefetchMu.Lock()
	pr.skipRGPrefetch = nil
	pr.prefetchMu.Unlock()

	fileSchema := pr.fileSchemaHandler()
	for _, fc := range pr.filterState.plan.extraCols {
		cb, err := newColumnBuffer(
			pr.readerAt(),
			pr.fileSize,
			pr.Footer,
			fileSchema,
			pr.fileSchemaHandler,
			&pr.columnSchema,
			fc.fileInPath,
			pr.pageReadOptions(pr.context(), nil),
			pr.caseInsensitive,
		)
		if err != nil {
			return fmt.Errorf("%w: recreate filter column buffer for %s: %w", ErrResetRequired, columnDisplayName(fileSchema, fc.fileInPath), err)
		}
		cb.Reader = pr
		if err := pr.reconfigureOptionalDecryptorForBuffer(cb); err != nil {
			closeColumnBuffer(cb)
			return fmt.Errorf("%w: configure decryptor for filter column %s: %w", ErrResetRequired, columnDisplayName(fileSchema, fc.fileInPath), err)
		}
		pr.filterState.extraBuffers[fc.tableKey] = cb
	}
	return nil
}

func (pr *ParquetReader) closeFilterBuffers() {
	if pr.filterState != nil {
		closeColumnBuffers(pr.filterState.extraBuffers)
	}
}

func (pr *ParquetReader) setFilterContext(ctx context.Context) {
	if pr.filterState == nil {
		return
	}
	for _, cb := range pr.filterState.extraBuffers {
		if cb != nil {
			cb.PageReadOptions.Context = ctx
		}
	}
}

// ReadFiltered reads up to maxRows matching rows into a newly allocated slice of elemType,
// returning the slice, whether EOF was reached, and any error.
func (pr *ParquetReader) ReadFiltered(ctx context.Context, maxRows, batchSize int, elemType reflect.Type) (reflect.Value, bool, error) {
	if err := pr.setRowCursorContext(ctx); err != nil {
		return reflect.Value{}, false, err
	}
	if pr.filterState == nil {
		return reflect.Value{}, false, perr.Errorf(perr.ErrInvalidOption, "reader has no filter configured")
	}
	if maxRows <= 0 {
		return reflect.MakeSlice(reflect.SliceOf(elemType), 0, 0), false, nil
	}
	if batchSize <= 0 {
		batchSize = 256
	}
	if elemType == nil {
		var err error
		if pr.ObjType == nil {
			if pr.ObjType, err = pr.inferredType(pr.SchemaHandler.GetRootInName()); err != nil {
				return reflect.Value{}, false, fmt.Errorf("get type: %w", err)
			}
		}
		elemType = pr.ObjType
	}

	sliceType := reflect.SliceOf(elemType)
	out := reflect.MakeSlice(sliceType, 0, maxRows)
	rowGroups := pr.Footer.GetRowGroups()
	fs := pr.filterState

	for out.Len() < maxRows {
		if fs.currentRG >= len(rowGroups) {
			return out, true, nil
		}
		if !fs.rgPrepared {
			ok, err := pr.prepareFilteredRowGroup(ctx, fs.currentRG)
			if err != nil {
				return out, false, err
			}
			if !ok {
				fs.currentRG++
				continue
			}
		}
		if fs.intervalIdx >= len(fs.intervals) {
			fs.advanceRowGroup()
			continue
		}
		var err error
		out, err = pr.readFilteredStep(out, sliceType, batchSize)
		if err != nil {
			return out, false, err
		}
	}
	return out, false, nil
}

func (fs *filterExecState) advanceRowGroup() {
	fs.currentRG++
	fs.rgPrepared = false
	fs.rgRow = 0
	fs.intervals = nil
	fs.intervalIdx = 0
}

func (pr *ParquetReader) readFilteredStep(out reflect.Value, sliceType reflect.Type, batchSize int) (reflect.Value, error) {
	fs := pr.filterState
	iv := fs.intervals[fs.intervalIdx]
	if fs.rgRow < iv.start {
		if err := pr.skipFilteredColumns(iv.start - fs.rgRow); err != nil {
			return out, pr.requireReset(err)
		}
		fs.rgRow = iv.start
	}

	step := min(int64(batchSize), iv.end-fs.rgRow)
	projMap, filterMap, err := pr.readFilteredColumns(int(step))
	if err != nil {
		return out, pr.requireReset(err)
	}
	fs.rgRow += step
	if fs.rgRow >= iv.end {
		fs.intervalIdx++
	}

	matched := evalFilterBatch(fs.plan.root, int(step), projMap, filterMap)
	if len(matched) == 0 {
		return out, nil
	}

	batchSlice := reflect.MakeSlice(sliceType, int(step), int(step))
	batchPtr := reflect.New(sliceType)
	batchPtr.Elem().Set(batchSlice)
	if len(pr.SchemaHandler.ValueColumns) > 0 {
		if err := pr.unmarshalToResult(int(step), projMap, batchPtr.Interface()); err != nil {
			return out, err
		}
	}
	got := batchPtr.Elem()
	for _, idx := range matched {
		if idx < got.Len() {
			out = reflect.Append(out, got.Index(idx))
		}
	}
	return out, nil
}

func (pr *ParquetReader) prepareFilteredRowGroup(ctx context.Context, rgIdx int) (bool, error) {
	rg := pr.Footer.RowGroups[rgIdx]
	fs := pr.filterState
	if rg == nil || rg.GetNumRows() <= 0 {
		return false, nil
	}
	if !pr.evalRowGroupStats(fs.plan, rg) {
		return false, nil
	}
	bloomOK, err := pr.evalRowGroupBloom(ctx, fs.plan, rgIdx, rg)
	if err != nil {
		return false, err
	}
	if !bloomOK {
		return false, nil
	}
	intervals, pruned, err := pr.evalRowGroupPages(ctx, fs.plan, rgIdx, rg)
	if err != nil {
		return false, err
	}
	if len(intervals) == 0 {
		return false, nil
	}

	if pruned {
		pr.prefetchMu.Lock()
		if pr.skipRGPrefetch == nil {
			pr.skipRGPrefetch = make(map[int64]bool)
		}
		pr.skipRGPrefetch[int64(rgIdx)] = true
		pr.prefetchMu.Unlock()
	}

	if err := pr.advanceBuffersToRowGroup(rgIdx); err != nil {
		return false, pr.requireReset(err)
	}
	fs.rgPrepared = true
	fs.rgRow = 0
	fs.intervals = intervals
	fs.intervalIdx = 0
	return true, nil
}

func (pr *ParquetReader) advanceBuffersToRowGroup(targetRG int) error {
	advance := func(cb *ColumnBufferType) error {
		if cb == nil {
			return nil
		}
		for cb.RowGroupIndex-1 < int64(targetRG) {
			cb.resetDataTable()
			cb.dataTableNumRowsNormalized = false
			cb.pendingPage = nil
			cb.discardRowContinuation = false
			cb.indexedPagesRemaining = 0
			cb.indexedDictionaryPending = false
			if err := cb.NextRowGroup(); err != nil && !errors.Is(err, io.EOF) {
				return err
			}
		}
		return nil
	}
	for _, cb := range pr.ColumnBuffers {
		if err := advance(cb); err != nil {
			return err
		}
	}
	for _, cb := range pr.filterState.extraBuffers {
		if err := advance(cb); err != nil {
			return err
		}
	}
	pr.releaseCompletedRowGroups()
	return nil
}

func (pr *ParquetReader) skipFilteredColumns(num int64) error {
	if num <= 0 {
		return nil
	}
	for path, cb := range pr.ColumnBuffers {
		if cb == nil {
			continue
		}
		if _, err := cb.SkipRows(num); err != nil {
			return fmt.Errorf("skip column %s: %w", columnDisplayName(pr.SchemaHandler, path), err)
		}
	}
	fileSchema := pr.fileSchemaHandler()
	for path, cb := range pr.filterState.extraBuffers {
		if cb == nil {
			continue
		}
		if _, err := cb.SkipRows(num); err != nil {
			return fmt.Errorf("skip filter column %s: %w", columnDisplayName(fileSchema, path), err)
		}
	}
	return nil
}

func (pr *ParquetReader) readFilteredColumns(num int) (map[string]*layout.Table, map[string]*layout.Table, error) {
	projMap := make(map[string]*layout.Table, len(pr.ColumnBuffers))
	filterMap := make(map[string]*layout.Table, len(pr.filterState.extraBuffers))

	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	sem := make(chan struct{}, max(1, int(pr.np)))
	run := func(cb *ColumnBufferType, key string, dst map[string]*layout.Table, label string) {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			tbl, _, err := cb.ReadRowsInRowGroup(int64(num))
			mu.Lock()
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("column %s: %w", label, err)
			} else if err == nil {
				dst[key] = tbl
			}
			mu.Unlock()
		}()
	}

	for path, cb := range pr.ColumnBuffers {
		if cb != nil {
			run(cb, path, projMap, columnDisplayName(pr.SchemaHandler, path))
		}
	}
	fileSchema := pr.fileSchemaHandler()
	for path, cb := range pr.filterState.extraBuffers {
		if cb != nil {
			run(cb, path, filterMap, columnDisplayName(fileSchema, path))
		}
	}
	wg.Wait()
	if firstErr != nil {
		return nil, nil, firstErr
	}
	pr.releaseCompletedRowGroups()
	return projMap, filterMap, nil
}

func evalFilterBatch(root *compiledNode, numRows int, projMap, filterMap map[string]*layout.Table) []int {
	var matched []int
	for row := range numRows {
		if evalFilterRow(root, row, projMap, filterMap) {
			matched = append(matched, row)
		}
	}
	return matched
}

func evalFilterRow(node *compiledNode, row int, projMap, filterMap map[string]*layout.Table) bool {
	switch node.op {
	case FilterOpAnd:
		for _, ch := range node.children {
			if !evalFilterRow(ch, row, projMap, filterMap) {
				return false
			}
		}
		return true
	case FilterOpOr:
		for _, ch := range node.children {
			if evalFilterRow(ch, row, projMap, filterMap) {
				return true
			}
		}
		return false
	case FilterOpNot:
		return !evalFilterRow(node.children[0], row, projMap, filterMap)
	default:
		val, isNull := readRowColumnValue(node.col, row, projMap, filterMap)
		return evalFilterLeaf(node, val, isNull)
	}
}

func evalFilterLeaf(node *compiledNode, val any, isNull bool) bool {
	switch node.op {
	case FilterOpIsNull:
		return isNull
	case FilterOpNotNull:
		return !isNull
	case FilterOpIn:
		if isNull {
			return false
		}
		for _, v := range node.values {
			if cmp, ok := comparePhysicalValues(val, v, node.col.elem); ok && cmp == 0 {
				return true
			}
		}
		return false
	default:
		if isNull {
			return false
		}
		cmp, ok := comparePhysicalValues(val, node.value, node.col.elem)
		return ok && matchOrderedCmp(node.op, cmp)
	}
}

func matchOrderedCmp(op FilterOp, cmp int) bool {
	switch op {
	case FilterOpEq:
		return cmp == 0
	case FilterOpNe:
		return cmp != 0
	case FilterOpLt:
		return cmp < 0
	case FilterOpLe:
		return cmp <= 0
	case FilterOpGt:
		return cmp > 0
	case FilterOpGe:
		return cmp >= 0
	default:
		return false
	}
}

func readRowColumnValue(fc *filterCol, row int, projMap, filterMap map[string]*layout.Table) (any, bool) {
	var tbl *layout.Table
	if fc.isExtra {
		tbl = filterMap[fc.tableKey]
	} else {
		tbl = projMap[fc.tableKey]
	}
	if tbl == nil || row >= len(tbl.Values) {
		return nil, true
	}
	if row < len(tbl.DefinitionLevels) && tbl.DefinitionLevels[row] < fc.maxDefLevel {
		return nil, true
	}
	v := tbl.Values[row]
	if v == nil {
		return nil, true
	}
	return v, false
}
