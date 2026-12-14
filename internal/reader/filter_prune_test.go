package reader

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/bloomfilter"
)

func i32Bytes(v int32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, uint32(v))
	return b
}

func TestEvalScalarBoundsAllOps(t *testing.T) {
	el := makeElem("x", format.Type_INT32, nil, nil, 0)
	bNoNull := columnBounds{noNulls: true, hasMinMax: true, minVal: int32(10), maxVal: int32(20)}
	bConst := columnBounds{noNulls: true, hasMinMax: true, minVal: int32(10), maxVal: int32(10)}
	bAllNull := columnBounds{allNull: true}
	bNoStats := columnBounds{}

	// Eq
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpEq, int32(5), el, bNoNull))
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpEq, int32(25), el, bNoNull))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpEq, int32(15), el, bNoNull))
	require.Equal(t, rangeEval{true, true}, evalScalarBounds(FilterOpEq, int32(10), el, bConst))

	// Ne
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpNe, int32(10), el, bConst))
	require.Equal(t, rangeEval{true, true}, evalScalarBounds(FilterOpNe, int32(5), el, bNoNull))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpNe, int32(15), el, bNoNull))

	// Lt
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpLt, int32(10), el, bNoNull))
	require.Equal(t, rangeEval{true, true}, evalScalarBounds(FilterOpLt, int32(25), el, bNoNull))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpLt, int32(15), el, bNoNull))

	// Le
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpLe, int32(9), el, bNoNull))
	require.Equal(t, rangeEval{true, true}, evalScalarBounds(FilterOpLe, int32(20), el, bNoNull))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpLe, int32(15), el, bNoNull))

	// Gt
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpGt, int32(20), el, bNoNull))
	require.Equal(t, rangeEval{true, true}, evalScalarBounds(FilterOpGt, int32(5), el, bNoNull))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpGt, int32(15), el, bNoNull))

	// Ge
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpGe, int32(21), el, bNoNull))
	require.Equal(t, rangeEval{true, true}, evalScalarBounds(FilterOpGe, int32(10), el, bNoNull))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpGe, int32(15), el, bNoNull))

	// All-null, missing stats, NaN, and unknown op fallbacks.
	require.Equal(t, rangeEval{false, false}, evalScalarBounds(FilterOpEq, int32(10), el, bAllNull))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpEq, int32(10), el, bNoStats))
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOp(99), int32(10), el, bNoNull))
	fEl := makeElem("f", format.Type_DOUBLE, nil, nil, 0)
	require.Equal(t, rangeEval{true, false}, evalScalarBounds(FilterOpEq, math.NaN(), fEl, columnBounds{hasMinMax: true, minVal: 1.0, maxVal: 2.0}))
}

func TestExtractChunkAndPageBounds(t *testing.T) {
	el := makeElem("x", format.Type_INT32, nil, nil, 0)
	require.Equal(t, columnBounds{}, extractChunkBounds(nil, el))

	// Legacy Min/Max fallback when MinValue/MaxValue are absent.
	nc := int64(0)
	chunk := &format.ColumnChunk{
		MetaData: &format.ColumnMetaData{
			NumValues: 10,
			Statistics: &format.Statistics{
				NullCount: &nc,
				Min:       i32Bytes(1),
				Max:       i32Bytes(9),
			},
		},
	}
	b := extractChunkBounds(chunk, el)
	require.True(t, b.noNulls)
	require.True(t, b.hasMinMax)
	require.Equal(t, int32(1), b.minVal)
	require.Equal(t, int32(9), b.maxVal)

	// Non-orderable type skips min/max extraction.
	i96El := makeElem("t", format.Type_INT96, nil, nil, 0)
	b96 := extractChunkBounds(chunk, i96El)
	require.False(t, b96.hasMinMax)

	// Page bounds: null page, non-null page, and binary search pageIndexForRow.
	ci := &format.ColumnIndex{
		NullPages:  []bool{true, false},
		NullCounts: []int64{5, 0},
		MinValues:  [][]byte{nil, i32Bytes(10)},
		MaxValues:  [][]byte{nil, i32Bytes(20)},
	}
	pb0 := extractPageBounds(ci, 0, el)
	require.True(t, pb0.allNull)
	pb1 := extractPageBounds(ci, 1, el)
	require.True(t, pb1.noNulls)
	require.True(t, pb1.hasMinMax)
	require.Equal(t, int32(10), pb1.minVal)
	require.Equal(t, int32(20), pb1.maxVal)

	locs := []*format.PageLocation{
		{FirstRowIndex: 0},
		{FirstRowIndex: 50},
		{FirstRowIndex: 100},
	}
	require.Equal(t, 0, pageIndexForRow(locs, 0))
	require.Equal(t, 0, pageIndexForRow(locs, 49))
	require.Equal(t, 1, pageIndexForRow(locs, 50))
	require.Equal(t, 2, pageIndexForRow(locs, 120))
	require.Equal(t, -1, pageIndexForRow(locs, -1))

	// extractPageBounds on non-orderable type skips min/max.
	pbI96 := extractPageBounds(ci, 1, i96El)
	require.False(t, pbI96.hasMinMax)

	// mergeSurvivingPageIntervals with missing column index and out-of-range page start.
	fcMissing := &filterCol{leafIdx: 99, elem: el}
	ivsMiss := mergeSurvivingPageIntervals(&compiledNode{op: FilterOpEq, col: fcMissing, value: int32(5)}, map[int]pageIndexPair{}, []int64{0, 10})
	require.Equal(t, []rowInterval{{start: 0, end: 10}}, ivsMiss)

	fcPresent := &filterCol{leafIdx: 0, elem: el}
	badPair := map[int]pageIndexPair{
		0: {colIdx: ci, offIdx: &format.OffsetIndex{PageLocations: []*format.PageLocation{{FirstRowIndex: 50}}}},
	}
	ivs2 := mergeSurvivingPageIntervals(&compiledNode{op: FilterOpEq, col: fcPresent, value: int32(5)}, badPair, []int64{0, 10})
	require.Equal(t, []rowInterval{{start: 0, end: 10}}, ivs2)

	// Bloom filter edge cases: out-of-range leafIdx, BOOLEAN physical type, empty In, nil cached filter, hash error.
	pr := &ParquetReader{}
	cache := map[int]*bloomfilter.Filter{}
	loaded := map[int]bool{}
	bfOff := int64(10)
	rg := &format.RowGroup{
		Columns: []*format.ColumnChunk{
			{MetaData: &format.ColumnMetaData{Type: format.Type_BOOLEAN, BloomFilterOffset: &bfOff}},
			{MetaData: &format.ColumnMetaData{Type: format.Type_INT32, BloomFilterOffset: &bfOff}},
		},
	}
	ok, err := pr.checkBloomValues(&filterCol{leafIdx: 5}, []any{int32(1)}, 0, rg, cache, loaded)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = pr.checkBloomValues(&filterCol{leafIdx: 0}, []any{true}, 0, rg, cache, loaded)
	require.NoError(t, err)
	require.True(t, ok)

	loaded[1] = true
	cache[1] = nil
	ok, err = pr.checkBloomValues(&filterCol{leafIdx: 1}, []any{int32(1)}, 0, rg, cache, loaded)
	require.NoError(t, err)
	require.True(t, ok)

	cache[1] = bloomfilter.New(16)
	ok, err = pr.checkBloomValues(&filterCol{leafIdx: 1}, []any{"not-int32"}, 0, rg, cache, loaded)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = pr.evalBloomNode(&compiledNode{op: FilterOpIn, col: &filterCol{leafIdx: 1}}, 0, rg, cache, loaded)
	require.NoError(t, err)
	require.False(t, ok)

	// evalRowGroupPages when no column has page indexes falls back to full row group.
	rgNoIdx := &format.RowGroup{
		NumRows: 10,
		Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{Type: format.Type_INT32}}},
	}
	cfNoIdx := &compiledFilter{
		root: &compiledNode{op: FilterOpEq, col: fcPresent, value: int32(1)},
		cols: []*filterCol{fcPresent, fcMissing},
	}
	pageIvs, pruned, err := pr.evalRowGroupPages(t.Context(), cfNoIdx, 0, rgNoIdx)
	require.NoError(t, err)
	require.False(t, pruned)
	require.Equal(t, []rowInterval{{start: 0, end: 10}}, pageIvs)
}
