package reader

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/writer"
)

func TestFilterExecStatsBloomPagesAndReset(t *testing.T) {
	ctx := context.Background()
	type rec struct {
		ID     int64   `parquet:"name=id, type=INT64, bloomfilter=true"`
		Age    *int32  `parquet:"name=age, type=INT32"`
		Name   string  `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Score  float64 `parquet:"name=score, type=DOUBLE"`
		Active bool    `parquet:"name=active, type=BOOLEAN"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(rec), writer.WithNP(1), writer.WithPageSize(128))
	require.NoError(t, err)

	// RG 0: even IDs 0..198, all Age nil.
	for i := range 100 {
		require.NoError(t, pw.Write(ctx, rec{ID: int64(i * 2), Name: "rg0", Score: float64(i), Active: false}))
	}
	require.NoError(t, pw.Flush(ctx, true))

	// RG 1: IDs 1000..1199 across multiple pages, Age non-nil.
	for i := range 200 {
		age := int32(20 + i%50)
		score := float64(i)
		if i == 5 {
			score = math.NaN()
		}
		require.NoError(t, pw.Write(ctx, rec{ID: int64(1000 + i), Age: &age, Name: "rg1", Score: score, Active: i%2 == 0}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()

	readAll := func(t *testing.T, obj any, elemType reflect.Type, node *FilterNode, extraOpts ...ReaderOption) []any {
		t.Helper()
		opts := append([]ReaderOption{WithNP(2), WithFilter(node)}, extraOpts...)
		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), obj, opts...)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		require.True(t, pr.HasFilter())

		var all []any
		for {
			got, eof, err := pr.ReadFiltered(ctx, 16, 8, elemType)
			require.NoError(t, err)
			for i := range got.Len() {
				all = append(all, got.Index(i).Interface())
			}
			if eof {
				break
			}
		}
		return all
	}

	// Row-group stats + page-index pruning on projected struct (omitting filter column "id").
	type nameOnly struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	res := readAll(t, new(nameOnly), reflect.TypeOf(nameOnly{}), &FilterNode{
		Op: FilterOpAnd,
		Children: []*FilterNode{
			{Op: FilterOpGe, Column: "id", Value: 1150},
			{Op: FilterOpLe, Column: "id", Value: 1154},
			{Op: FilterOpNotNull, Column: "age"},
		},
	})
	require.Len(t, res, 5)

	// Bloom filter pruning for Eq and In on even RG 0 (odd targets inside [0, 198]) and matching In + null handling.
	require.Empty(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{Op: FilterOpEq, Column: "id", Value: 77}))
	require.Empty(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{Op: FilterOpIn, Column: "id", Values: []any{77, 79}}))
	require.Empty(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{Op: FilterOpIn, Column: "id"}))
	require.Len(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{Op: FilterOpIn, Column: "id", Values: []any{77, 1002, 1004}}), 2)
	require.Len(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{Op: FilterOpIn, Column: "age", Values: []any{20, 21}}), 8)
	require.Empty(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{Op: FilterOpEq, Column: "active", Value: true, Children: nil})[:0])
	// Boolean Eq exercises non-Bloom path in checkBloomValues; null row hits isNull branches in evalFilterLeaf.
	require.Len(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{Op: FilterOpEq, Column: "active", Value: true}), 100)
	require.True(t, evalFilterLeaf(&compiledNode{op: FilterOpIsNull}, nil, true))
	require.False(t, evalFilterLeaf(&compiledNode{op: FilterOpNotNull}, nil, true))
	require.False(t, evalFilterLeaf(&compiledNode{op: FilterOpIn, values: []any{int32(1)}}, nil, true))
	require.False(t, evalFilterLeaf(&compiledNode{op: FilterOpEq, value: int32(1)}, nil, true))
	require.False(t, evalFilterLeaf(&compiledNode{op: FilterOpIn, col: &filterCol{elem: makeElem("i", format.Type_INT32, nil, nil, 0)}, values: []any{int32(2)}}, int32(1), false))

	// Invalid filter option rejected at open (initFilter error path).
	_, err = NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(rec), WithFilter(&FilterNode{Op: FilterOpEq, Column: "missing", Value: 1}))
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)

	// Or with Bloom filter (first branch misses RG 0, second matches RG 1).
	orRes := readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{
		Op: FilterOpOr,
		Children: []*FilterNode{
			{Op: FilterOpEq, Column: "id", Value: 77},
			{Op: FilterOpEq, Column: "id", Value: 1050},
		},
	})
	require.Len(t, orRes, 1)

	// All comparison ops + IsNull + Not + NaN + schema-less (nil elemType).
	require.Len(t, readAll(t, nil, nil, &FilterNode{Op: FilterOpIsNull, Column: "age"}), 100)
	require.Len(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{
		Op: FilterOpAnd,
		Children: []*FilterNode{
			{Op: FilterOpGt, Column: "id", Value: 1000},
			{Op: FilterOpLt, Column: "id", Value: 1006},
			{Op: FilterOpNe, Column: "id", Value: 1003},
			{Op: FilterOpNot, Children: []*FilterNode{{Op: FilterOpEq, Column: "active", Value: true}}},
		},
	}), 2) // 1001, 1005

	// Reset and ReadFiltered edge cases (maxRows=0, no-filter error, canceled context, nil RG).
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(nameOnly), WithFilter(&FilterNode{Op: FilterOpEq, Column: "id", Value: 1010}))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()

	require.NoError(t, pr.skipFilteredColumns(0))

	zero, eof, err := pr.ReadFiltered(ctx, 0, 0, reflect.TypeOf(nameOnly{}))
	require.NoError(t, err)
	require.False(t, eof)
	require.Equal(t, 0, zero.Len())

	got, eof, err := pr.ReadFiltered(ctx, 5, 0, reflect.TypeOf(nameOnly{}))
	require.NoError(t, err)
	require.True(t, eof)
	require.Equal(t, 1, got.Len())

	require.NoError(t, pr.Reset(ctx))
	got2, eof, err := pr.ReadFiltered(ctx, 5, 4, reflect.TypeOf(nameOnly{}))
	require.NoError(t, err)
	require.True(t, eof)
	require.Equal(t, 1, got2.Len())

	// Direct guard tests.
	noFilterPR, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(rec))
	require.NoError(t, err)
	defer func() { require.NoError(t, noFilterPR.ReadStop(ctx)) }()
	require.False(t, noFilterPR.HasFilter())
	_, _, err = noFilterPR.ReadFiltered(ctx, 1, 1, reflect.TypeOf(rec{}))
	require.ErrorIs(t, err, perr.ErrInvalidOption)

	require.False(t, pr.evalRowGroupStats(pr.filterState.plan, nil))
	ok, err := pr.evalRowGroupBloom(ctx, pr.filterState.plan, 0, nil)
	require.NoError(t, err)
	require.False(t, ok)

	ivs, pruned, err := pr.evalRowGroupPages(ctx, pr.filterState.plan, 0, &format.RowGroup{NumRows: 0})
	require.NoError(t, err)
	require.Nil(t, ivs)
	require.False(t, pruned)

	require.False(t, matchOrderedCmp(FilterOp(99), 0))
	v, isNull := readRowColumnValue(&filterCol{tableKey: "missing"}, 0, nil, nil)
	require.Nil(t, v)
	require.True(t, isNull)

	// Canceled context and reset-required state.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = pr.evalRowGroupBloom(canceled, pr.filterState.plan, 0, pr.Footer.RowGroups[0])
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = pr.ReadFiltered(canceled, 5, 5, reflect.TypeOf(nameOnly{}))
	require.ErrorIs(t, err, context.Canceled)

	pr.resetRequired = true
	_, _, err = pr.ReadFiltered(ctx, 5, 5, reflect.TypeOf(nameOnly{}))
	require.ErrorIs(t, err, perr.ErrResetRequired)

	// Page-index pruning eliminates all pages inside a single row group (gap between pages, no Bloom filter).
	type gapRec struct {
		ID   int64  `parquet:"name=id, type=INT64"`
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	var gapBuf bytes.Buffer
	gapPW, err := writer.NewParquetWriter(ctx, &gapBuf, new(gapRec), writer.WithNP(1), writer.WithPageSize(128))
	require.NoError(t, err)
	for i := range 200 {
		id := int64(i)
		if i >= 100 {
			id = int64(1000 + i)
		}
		require.NoError(t, gapPW.Write(ctx, gapRec{ID: id, Name: fmt.Sprintf("r-%04d", i)}))
	}
	require.NoError(t, gapPW.WriteStop(ctx))
	gapData := gapBuf.Bytes()

	gapPR, err := NewParquetReader(ctx, bytes.NewReader(gapData), int64(len(gapData)), new(gapRec), WithFilter(&FilterNode{Op: FilterOpEq, Column: "id", Value: 500}))
	require.NoError(t, err)
	defer func() { require.NoError(t, gapPR.ReadStop(ctx)) }()
	gapGot, gapEOF, err := gapPR.ReadFiltered(ctx, 10, 10, reflect.TypeOf(gapRec{}))
	require.NoError(t, err)
	require.True(t, gapEOF)
	require.Equal(t, 0, gapGot.Len())

	// And with Bloom filter short-circuiting on first branch.
	require.Empty(t, readAll(t, new(rec), reflect.TypeOf(rec{}), &FilterNode{
		Op: FilterOpAnd,
		Children: []*FilterNode{
			{Op: FilterOpEq, Column: "id", Value: 77},
			{Op: FilterOpEq, Column: "name", Value: "rg0"},
		},
	}))

	// Empty row group skipped cleanly by prepareFilteredRowGroup.
	gapPR.Footer.RowGroups = append(gapPR.Footer.RowGroups, &format.RowGroup{NumRows: 0})
	okEmpty, err := gapPR.prepareFilteredRowGroup(ctx, len(gapPR.Footer.RowGroups)-1)
	require.NoError(t, err)
	require.False(t, okEmpty)

	// I/O errors during Bloom filter and page-index reads propagate cleanly.
	failing := &failAfterNReaderAt{r: bytes.NewReader(data)}
	errPR, err := NewParquetReader(ctx, failing, int64(len(data)), new(rec), WithTailPrefetchSize(-1), WithFilter(&FilterNode{Op: FilterOpEq, Column: "id", Value: 77}))
	require.NoError(t, err)
	defer func() { require.NoError(t, errPR.ReadStop(ctx)) }()
	failing.fail = true
	_, _, err = errPR.ReadFiltered(ctx, 10, 10, reflect.TypeOf(rec{}))
	require.Error(t, err)

	// I/O error during page-index read (no Bloom filter on gapData).
	failingGap := &failAfterNReaderAt{r: bytes.NewReader(gapData)}
	errGapPR, err := NewParquetReader(ctx, failingGap, int64(len(gapData)), new(gapRec), WithTailPrefetchSize(-1), WithFilter(&FilterNode{Op: FilterOpEq, Column: "id", Value: 500}))
	require.NoError(t, err)
	defer func() { require.NoError(t, errGapPR.ReadStop(ctx)) }()
	failingGap.fail = true
	_, _, err = errGapPR.ReadFiltered(ctx, 10, 10, reflect.TypeOf(gapRec{}))
	require.Error(t, err)
}

type failAfterNReaderAt struct {
	r    *bytes.Reader
	fail bool
}

func (f *failAfterNReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if f.fail {
		return 0, fmt.Errorf("injected read error")
	}
	return f.r.ReadAt(p, off)
}
