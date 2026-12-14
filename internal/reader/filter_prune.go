package reader

import (
	"context"
	"slices"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/bloomfilter"
)

type columnBounds struct {
	allNull   bool
	noNulls   bool
	hasMinMax bool
	minVal    any
	maxVal    any
}

func extractChunkBounds(chunk *format.ColumnChunk, elem *format.SchemaElement) columnBounds {
	if chunk == nil || chunk.MetaData == nil || chunk.MetaData.Statistics == nil {
		return columnBounds{}
	}
	st := chunk.MetaData.Statistics
	numValues := chunk.MetaData.GetNumValues()
	var b columnBounds
	if st.IsSetNullCount() {
		nc := st.GetNullCount()
		b.noNulls = nc == 0
		b.allNull = numValues > 0 && nc == numValues
	}
	if !canOrderStats(elem) {
		return b
	}
	var rawMin, rawMax []byte
	if st.IsSetMinValue() && st.IsSetMaxValue() {
		rawMin, rawMax = st.GetMinValue(), st.GetMaxValue()
	} else if canUseLegacyStats(elem) && st.IsSetMin() && st.IsSetMax() {
		rawMin, rawMax = st.GetMin(), st.GetMax()
	}
	if minV, ok1 := decodeStatBound(rawMin, elem); ok1 {
		if maxV, ok2 := decodeStatBound(rawMax, elem); ok2 {
			b.hasMinMax = true
			b.minVal = minV
			b.maxVal = maxV
		}
	}
	return b
}

func evalBounds(node *compiledNode, getBounds func(*filterCol) columnBounds) rangeEval {
	switch node.op {
	case FilterOpAnd:
		res := rangeEval{canMatch: true, allMatch: true}
		for _, ch := range node.children {
			e := evalBounds(ch, getBounds)
			res.canMatch = res.canMatch && e.canMatch
			res.allMatch = res.allMatch && e.allMatch
		}
		return res
	case FilterOpOr:
		res := rangeEval{canMatch: false, allMatch: false}
		for _, ch := range node.children {
			e := evalBounds(ch, getBounds)
			res.canMatch = res.canMatch || e.canMatch
			res.allMatch = res.allMatch || e.allMatch
		}
		return res
	case FilterOpNot:
		e := evalBounds(node.children[0], getBounds)
		return rangeEval{canMatch: !e.allMatch, allMatch: !e.canMatch}
	case FilterOpIsNull:
		b := getBounds(node.col)
		return rangeEval{canMatch: !b.noNulls, allMatch: b.allNull}
	case FilterOpNotNull:
		b := getBounds(node.col)
		return rangeEval{canMatch: !b.allNull, allMatch: b.noNulls}
	case FilterOpIn:
		return evalInBounds(node, getBounds(node.col))
	default:
		return evalScalarBounds(node.op, node.value, node.col.elem, getBounds(node.col))
	}
}

func evalInBounds(node *compiledNode, b columnBounds) rangeEval {
	if len(node.values) == 0 || b.allNull {
		return rangeEval{canMatch: false, allMatch: false}
	}
	for _, v := range node.values {
		if evalScalarBounds(FilterOpEq, v, node.col.elem, b).canMatch {
			return rangeEval{canMatch: true, allMatch: false}
		}
	}
	return rangeEval{canMatch: false, allMatch: false}
}

func evalScalarBounds(op FilterOp, val any, elem *format.SchemaElement, b columnBounds) rangeEval {
	if b.allNull {
		return rangeEval{canMatch: false, allMatch: false}
	}
	if !b.hasMinMax {
		return rangeEval{canMatch: true, allMatch: false}
	}
	cmpMin, ok1 := comparePhysicalValues(val, b.minVal, elem)
	cmpMax, ok2 := comparePhysicalValues(val, b.maxVal, elem)
	if !ok1 || !ok2 {
		return rangeEval{canMatch: true, allMatch: false}
	}
	can, all := evalOrderedBoundCmp(op, cmpMin, cmpMax)
	return rangeEval{canMatch: can, allMatch: all && b.noNulls}
}

func evalOrderedBoundCmp(op FilterOp, cmpMin, cmpMax int) (canMatch, allNonNullMatch bool) {
	switch op {
	case FilterOpEq:
		return cmpMin >= 0 && cmpMax <= 0, cmpMin == 0 && cmpMax == 0
	case FilterOpNe:
		return cmpMin != 0 || cmpMax != 0, cmpMin < 0 || cmpMax > 0
	case FilterOpLt:
		return cmpMin > 0, cmpMax > 0
	case FilterOpLe:
		return cmpMin >= 0, cmpMax >= 0
	case FilterOpGt:
		return cmpMax < 0, cmpMin < 0
	case FilterOpGe:
		return cmpMax <= 0, cmpMin <= 0
	default:
		return true, false
	}
}

func (pr *ParquetReader) evalRowGroupStats(cf *compiledFilter, rg *format.RowGroup) bool {
	if rg == nil {
		return false
	}
	cols := rg.GetColumns()
	boundsCache := make(map[int]columnBounds, len(cf.cols))
	getBounds := func(fc *filterCol) columnBounds {
		if b, ok := boundsCache[fc.leafIdx]; ok {
			return b
		}
		var b columnBounds
		if fc.leafIdx >= 0 && fc.leafIdx < len(cols) {
			b = extractChunkBounds(cols[fc.leafIdx], fc.elem)
		}
		boundsCache[fc.leafIdx] = b
		return b
	}
	return evalBounds(cf.root, getBounds).canMatch
}

func (pr *ParquetReader) evalRowGroupBloom(ctx context.Context, cf *compiledFilter, rgIndex int, rg *format.RowGroup) (bool, error) {
	if rg == nil {
		return false, nil
	}
	if err := pr.setContext(ctx); err != nil {
		return false, err
	}
	cache := make(map[int]*bloomfilter.Filter)
	loaded := make(map[int]bool)
	return pr.evalBloomNode(cf.root, rgIndex, rg, cache, loaded)
}

func (pr *ParquetReader) evalBloomNode(
	node *compiledNode,
	rgIndex int,
	rg *format.RowGroup,
	cache map[int]*bloomfilter.Filter,
	loaded map[int]bool,
) (bool, error) {
	switch node.op {
	case FilterOpAnd:
		for _, ch := range node.children {
			ok, err := pr.evalBloomNode(ch, rgIndex, rg, cache, loaded)
			if err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	case FilterOpOr:
		for _, ch := range node.children {
			ok, err := pr.evalBloomNode(ch, rgIndex, rg, cache, loaded)
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	case FilterOpEq:
		return pr.checkBloomValues(node.col, []any{node.value}, rgIndex, rg, cache, loaded)
	case FilterOpIn:
		if len(node.values) == 0 {
			return false, nil
		}
		return pr.checkBloomValues(node.col, node.values, rgIndex, rg, cache, loaded)
	default:
		return true, nil
	}
}

func (pr *ParquetReader) checkBloomValues(
	fc *filterCol,
	values []any,
	rgIndex int,
	rg *format.RowGroup,
	cache map[int]*bloomfilter.Filter,
	loaded map[int]bool,
) (bool, error) {
	cols := rg.GetColumns()
	if fc.leafIdx < 0 || fc.leafIdx >= len(cols) {
		return true, nil
	}
	chunk := cols[fc.leafIdx]
	if chunk == nil || chunk.MetaData == nil || !chunk.MetaData.IsSetBloomFilterOffset() {
		return true, nil
	}
	physType := chunk.MetaData.GetType()
	if physType == format.Type_BOOLEAN {
		return true, nil
	}
	bf := cache[fc.leafIdx]
	if !loaded[fc.leafIdx] {
		var err error
		bf, err = pr.readBloomFilterForColumn(rgIndex, fc.leafIdx, rg, chunk)
		if err != nil {
			return false, err
		}
		cache[fc.leafIdx] = bf
		loaded[fc.leafIdx] = true
	}
	if bf == nil {
		return true, nil
	}
	for _, v := range values {
		hash, err := bloomfilter.HashValue(v, physType)
		if err != nil {
			return true, nil
		}
		if bf.Check(hash) {
			return true, nil
		}
	}
	return false, nil
}

type pageIndexPair struct {
	colIdx *format.ColumnIndex
	offIdx *format.OffsetIndex
}

func (pr *ParquetReader) evalRowGroupPages(ctx context.Context, cf *compiledFilter, rgIndex int, rg *format.RowGroup) ([]rowInterval, bool, error) {
	numRows := rg.GetNumRows()
	if numRows <= 0 {
		return nil, false, nil
	}
	indexes, boundaries, err := pr.loadFilterPageIndexes(ctx, cf, rgIndex, rg, numRows)
	if err != nil {
		return nil, false, err
	}
	if len(indexes) == 0 {
		return []rowInterval{{start: 0, end: numRows}}, false, nil
	}
	intervals := mergeSurvivingPageIntervals(cf.root, indexes, boundaries)
	pruned := len(intervals) != 1 || intervals[0].start != 0 || intervals[0].end != numRows
	return intervals, pruned, nil
}

func (pr *ParquetReader) loadFilterPageIndexes(
	ctx context.Context,
	cf *compiledFilter,
	rgIndex int,
	rg *format.RowGroup,
	numRows int64,
) (map[int]pageIndexPair, []int64, error) {
	cols := rg.GetColumns()
	indexes := make(map[int]pageIndexPair, len(cf.cols))
	boundarySet := map[int64]struct{}{0: {}, numRows: {}}

	for _, fc := range cf.cols {
		if fc.leafIdx < 0 || fc.leafIdx >= len(cols) {
			continue
		}
		chunk := cols[fc.leafIdx]
		if chunk == nil || !chunk.IsSetColumnIndexOffset() || !chunk.IsSetOffsetIndexOffset() {
			continue
		}
		ci, err := pr.ReadColumnIndex(ctx, rgIndex, fc.leafIdx)
		if err != nil {
			return nil, nil, err
		}
		oi, err := pr.ReadOffsetIndex(ctx, rgIndex, fc.leafIdx)
		if err != nil {
			return nil, nil, err
		}
		if ci == nil || oi == nil || len(oi.PageLocations) == 0 || len(ci.NullPages) != len(oi.PageLocations) {
			continue
		}
		indexes[fc.leafIdx] = pageIndexPair{colIdx: ci, offIdx: oi}
		for _, loc := range oi.PageLocations {
			if loc != nil && loc.FirstRowIndex > 0 && loc.FirstRowIndex < numRows {
				boundarySet[loc.FirstRowIndex] = struct{}{}
			}
		}
	}

	boundaries := make([]int64, 0, len(boundarySet))
	for b := range boundarySet {
		boundaries = append(boundaries, b)
	}
	slices.Sort(boundaries)
	return indexes, boundaries, nil
}

func mergeSurvivingPageIntervals(root *compiledNode, indexes map[int]pageIndexPair, boundaries []int64) []rowInterval {
	var intervals []rowInterval
	for i := range len(boundaries) - 1 {
		start, end := boundaries[i], boundaries[i+1]
		getBounds := func(fc *filterCol) columnBounds {
			pair, ok := indexes[fc.leafIdx]
			if !ok {
				return columnBounds{}
			}
			pageIdx := pageIndexForRow(pair.offIdx.PageLocations, start)
			if pageIdx < 0 {
				return columnBounds{}
			}
			return extractPageBounds(pair.colIdx, pageIdx, fc.elem)
		}
		if evalBounds(root, getBounds).canMatch {
			if len(intervals) > 0 && intervals[len(intervals)-1].end == start {
				intervals[len(intervals)-1].end = end
			} else {
				intervals = append(intervals, rowInterval{start: start, end: end})
			}
		}
	}
	return intervals
}

func pageIndexForRow(locs []*format.PageLocation, row int64) int {
	lo, hi := 0, len(locs)-1
	ans := -1
	for lo <= hi {
		mid := lo + (hi-lo)/2
		if locs[mid] != nil && locs[mid].FirstRowIndex <= row {
			ans = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return ans
}

func extractPageBounds(ci *format.ColumnIndex, page int, elem *format.SchemaElement) columnBounds {
	var b columnBounds
	if page < len(ci.NullPages) && ci.NullPages[page] {
		b.allNull = true
		return b
	}
	if ci.NullCounts != nil && page < len(ci.NullCounts) && ci.NullCounts[page] == 0 {
		b.noNulls = true
	}
	if !canOrderStats(elem) || page >= len(ci.MinValues) || page >= len(ci.MaxValues) {
		return b
	}
	if minV, ok1 := decodeStatBound(ci.MinValues[page], elem); ok1 {
		if maxV, ok2 := decodeStatBound(ci.MaxValues[page], elem); ok2 {
			b.hasMinMax = true
			b.minVal = minV
			b.maxVal = maxV
		}
	}
	return b
}
