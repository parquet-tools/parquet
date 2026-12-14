package parquet_test

import (
	"bytes"
	"context"
	"io"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/writer"
)

type byteSpan struct {
	start int64
	end   int64
}

type recordingReaderAt struct {
	*bytes.Reader
	mu    sync.Mutex
	reads []byteSpan
}

func (r *recordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.Reader.ReadAt(p, off)
	r.mu.Lock()
	r.reads = append(r.reads, byteSpan{start: off, end: off + int64(n)})
	r.mu.Unlock()
	return n, err
}

func (r *recordingReaderAt) touchedRange(start, end int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.reads {
		if s.start < end && s.end > start {
			return true
		}
	}
	return false
}

func (r *recordingReaderAt) totalBytesRead() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for _, s := range r.reads {
		total += s.end - s.start
	}
	return total
}

type filterRow struct {
	ID     int64    `parquet:"name=id, type=INT64, bloomfilter=true"`
	Age    *int32   `parquet:"name=age, type=INT32"`
	Score  float64  `parquet:"name=score, type=DOUBLE"`
	Ratio  float32  `parquet:"name=ratio, type=FLOAT"`
	Name   string   `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	Active bool     `parquet:"name=active, type=BOOLEAN"`
	Code   string   `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	U32    int32    `parquet:"name=u32, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=32, logicaltype.issigned=false"`
	U64    int64    `parquet:"name=u64, type=INT64, logicaltype=INTEGER, logicaltype.bitwidth=64, logicaltype.issigned=false"`
	Tags   []string `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

func rowGroupDataSpan(r *parquet.Reader[filterRow], rgIdx int) (int64, int64) {
	rg := r.Footer().RowGroups[rgIdx]
	start := int64(math.MaxInt64)
	var end int64
	for _, col := range rg.Columns {
		md := col.MetaData
		off := md.GetDataPageOffset()
		if md.IsSetDictionaryPageOffset() && md.GetDictionaryPageOffset() < off {
			off = md.GetDictionaryPageOffset()
		}
		if off < start {
			start = off
		}
		if e := off + md.GetTotalCompressedSize(); e > end {
			end = e
		}
	}
	return start, end
}

func TestFilterRowGroupStatsAndBloomPruning(t *testing.T) {
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(filterRow), writer.WithNP(1), writer.WithPageSize(1024))
	require.NoError(t, err)

	// RG 0: even IDs 0, 2, ..., 198 (min=0, max=198, all ages nil)
	for i := range 100 {
		id := int64(i * 2)
		require.NoError(t, pw.Write(ctx, filterRow{
			ID: id, Name: "rg0", Active: false, Code: "AAAA",
		}))
	}
	require.NoError(t, pw.Flush(ctx, true))

	// RG 1: IDs 1000..1099 (all ages non-nil 30..129)
	for i := range 100 {
		age := int32(30 + i)
		require.NoError(t, pw.Write(ctx, filterRow{
			ID: int64(1000 + i), Age: &age, Name: "rg1", Active: true, Code: "BBBB", Score: float64(i), Ratio: float32(i),
		}))
	}
	require.NoError(t, pw.Flush(ctx, true))

	// RG 2: IDs 2000..2099
	for i := range 100 {
		var age *int32
		if i%2 == 0 {
			v := int32(50)
			age = &v
		}
		require.NoError(t, pw.Write(ctx, filterRow{
			ID: int64(2000 + i), Age: age, Name: "rg2", Active: i%2 == 0, Code: "CCCC",
		}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()

	t.Run("stats_prune_non_matching_row_groups", func(t *testing.T) {
		rec := &recordingReaderAt{Reader: bytes.NewReader(data)}
		r, err := parquet.NewReader[filterRow](
			ctx, rec, int64(len(data)),
			parquet.WithNP(1),
			parquet.WithTailPrefetchSize(512),
			parquet.WithFilter(parquet.Eq("id", 1050)),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()

		var got []filterRow
		for row, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			got = append(got, row)
		}
		require.Len(t, got, 1)
		require.Equal(t, int64(1050), got[0].ID)

		rg0Start, rg0End := rowGroupDataSpan(r, 0)
		rg2Start, rg2End := rowGroupDataSpan(r, 2)
		require.False(t, rec.touchedRange(rg0Start, rg0End), "RG 0 data pages should not be read")
		require.False(t, rec.touchedRange(rg2Start, rg2End), "RG 2 data pages should not be read")
	})

	t.Run("bloom_filter_prunes_even_rg_for_odd_value", func(t *testing.T) {
		rec := &recordingReaderAt{Reader: bytes.NewReader(data)}
		// 77 is inside RG 0's [0, 198] min/max, so stats cannot prune RG 0, but Bloom filter can!
		r, err := parquet.NewReader[filterRow](
			ctx, rec, int64(len(data)),
			parquet.WithNP(1),
			parquet.WithTailPrefetchSize(512),
			parquet.WithFilter(parquet.Eq("id", 77)),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()

		var got []filterRow
		for row, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			got = append(got, row)
		}
		require.Empty(t, got)

		rg0Start, rg0End := rowGroupDataSpan(r, 0)
		require.False(t, rec.touchedRange(rg0Start, rg0End), "Bloom filter should prune RG 0 without reading data pages")
	})

	t.Run("null_stats_prune_all_null_and_no_null_row_groups", func(t *testing.T) {
		// IsNull("age") must prune RG 1 (no nulls).
		rec := &recordingReaderAt{Reader: bytes.NewReader(data)}
		r, err := parquet.NewReader[filterRow](
			ctx, rec, int64(len(data)),
			parquet.WithNP(1),
			parquet.WithTailPrefetchSize(512),
			parquet.WithFilter(parquet.IsNull("age")),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()

		var count int
		for row, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			require.Nil(t, row.Age)
			count++
		}
		require.Equal(t, 150, count) // 100 in RG 0 + 50 in RG 2
		rg1Start, rg1End := rowGroupDataSpan(r, 1)
		require.False(t, rec.touchedRange(rg1Start, rg1End), "IsNull should prune RG 1 with zero nulls")

		// NotNull("age") must prune RG 0 (all nulls).
		rec2 := &recordingReaderAt{Reader: bytes.NewReader(data)}
		r2, err := parquet.NewReader[filterRow](
			ctx, rec2, int64(len(data)),
			parquet.WithNP(1),
			parquet.WithTailPrefetchSize(512),
			parquet.WithFilter(parquet.NotNull("age")),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r2.Close()) }()
		count = 0
		for row, iterErr := range r2.Rows(ctx) {
			require.NoError(t, iterErr)
			require.NotNil(t, row.Age)
			count++
		}
		require.Equal(t, 150, count) // 100 in RG 1 + 50 in RG 2
		rg0Start, rg0End := rowGroupDataSpan(r2, 0)
		require.False(t, rec2.touchedRange(rg0Start, rg0End), "NotNull should prune all-null RG 0")
	})
}

func TestFilterPageIndexPruning(t *testing.T) {
	ctx := context.Background()
	type pageRow struct {
		ID      int64  `parquet:"name=id, type=INT64"`
		Payload string `parquet:"name=payload, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(pageRow), writer.WithNP(1), writer.WithPageSize(128))
	require.NoError(t, err)
	for i := range 500 {
		require.NoError(t, pw.Write(ctx, pageRow{
			ID:      int64(i),
			Payload: "padding-payload-to-create-many-distinct-pages-in-row-group",
		}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()

	// Unfiltered scan bytes.
	fullRec := &recordingReaderAt{Reader: bytes.NewReader(data)}
	fullR, err := parquet.NewReader[pageRow](ctx, fullRec, int64(len(data)), parquet.WithNP(1), parquet.WithTailPrefetchSize(512))
	require.NoError(t, err)
	for _, iterErr := range fullR.Rows(ctx) {
		require.NoError(t, iterErr)
	}
	require.NoError(t, fullR.Close())

	// Filtered scan targeting a single row near the end should read far fewer bytes via page index pruning.
	filtRec := &recordingReaderAt{Reader: bytes.NewReader(data)}
	filtR, err := parquet.NewReader[pageRow](
		ctx, filtRec, int64(len(data)),
		parquet.WithNP(1),
		parquet.WithTailPrefetchSize(512),
		parquet.WithFilter(parquet.Eq("id", 450)),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, filtR.Close()) }()

	var got []pageRow
	for row, iterErr := range filtR.Rows(ctx) {
		require.NoError(t, iterErr)
		got = append(got, row)
	}
	require.Len(t, got, 1)
	require.Equal(t, int64(450), got[0].ID)
	require.Less(t, filtRec.totalBytesRead(), fullRec.totalBytesRead()/2, "page-index pruning should read significantly fewer bytes")
}

func TestFilterOperatorsTypesProjectionAndEdgeCases(t *testing.T) {
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(filterRow), writer.WithNP(1), writer.WithPageSize(256))
	require.NoError(t, err)

	rows := []filterRow{
		{ID: 1, Age: int32Ptr(10), Score: 1.5, Ratio: 1.0, Name: "alice", Active: true, Code: "A001", U32: 1, U64: 1},
		{ID: 2, Age: int32Ptr(20), Score: math.NaN(), Ratio: float32(math.Inf(1)), Name: "bob", Active: false, Code: "B002", U32: -1, U64: -1}, // unsigned MaxUint32 / MaxUint64
		{ID: 3, Age: nil, Score: -2.5, Ratio: -3.0, Name: "carol", Active: true, Code: "C003", U32: 100, U64: 100},
		{ID: 4, Age: int32Ptr(30), Score: 4.0, Ratio: 2.0, Name: "dave", Active: false, Code: "D004", U32: 50, U64: 50},
		{ID: 5, Age: int32Ptr(40), Score: 5.0, Ratio: 5.0, Name: "eve", Active: true, Code: "E005", U32: 200, U64: 200},
	}
	for _, r := range rows {
		require.NoError(t, pw.Write(ctx, r))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()

	collectIDs := func(t *testing.T, pred parquet.Predicate, opts ...parquet.ReaderOption) []int64 {
		t.Helper()
		allOpts := append([]parquet.ReaderOption{parquet.WithNP(1), parquet.WithBatchSize(2), parquet.WithFilter(pred)}, opts...)
		r, err := parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), allOpts...)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		var ids []int64
		for row, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			ids = append(ids, row.ID)
		}
		return ids
	}

	require.Equal(t, []int64{3}, collectIDs(t, parquet.Eq("name", "carol")))
	require.Equal(t, []int64{1, 2, 4, 5}, collectIDs(t, parquet.Ne("name", "carol")))
	require.Equal(t, []int64{1, 2}, collectIDs(t, parquet.Lt("id", int64(3))))
	require.Equal(t, []int64{1, 2, 3}, collectIDs(t, parquet.Le("id", int64(3))))
	require.Equal(t, []int64{4, 5}, collectIDs(t, parquet.Gt("id", int64(3))))
	require.Equal(t, []int64{3, 4, 5}, collectIDs(t, parquet.Ge("id", int64(3))))
	require.Equal(t, []int64{2, 4}, collectIDs(t, parquet.In("id", 2, 4, 99)))
	require.Empty(t, collectIDs(t, parquet.In("id")))
	require.Equal(t, []int64{3}, collectIDs(t, parquet.IsNull("age")))
	require.Equal(t, []int64{1, 2, 4, 5}, collectIDs(t, parquet.NotNull("age")))
	require.Equal(t, []int64{1, 4, 5}, collectIDs(t, parquet.And(parquet.NotNull("age"), parquet.Ge("score", 1.5))))
	require.Equal(t, []int64{1, 3, 5}, collectIDs(t, parquet.Or(parquet.Eq("active", true), parquet.Eq("code", []byte("A001")))))
	// Not(Eq("age", 20)) includes NULL row (ID 3) and non-20 rows (IDs 1, 4, 5).
	require.Equal(t, []int64{1, 3, 4, 5}, collectIDs(t, parquet.Not(parquet.Eq("age", 20))))
	// Unsigned comparisons: U32=-1 is math.MaxUint32, so > 200 matches row 2!
	require.Equal(t, []int64{2}, collectIDs(t, parquet.Gt("u32", uint32(200))))
	require.Equal(t, []int64{2}, collectIDs(t, parquet.Gt("u64", uint64(200))))
	// NaN row does not match numeric comparisons; Inf matches > 4.
	require.Equal(t, []int64{2, 5}, collectIDs(t, parquet.Gt("ratio", float32(4.0))))
	require.Empty(t, collectIDs(t, parquet.Eq("score", math.NaN())))
	// Case-insensitive column match.
	require.Equal(t, []int64{4}, collectIDs(t, parquet.Eq("NAME", "dave"), parquet.WithCaseInsensitive(true)))

	// Filter-only column: project only Name while filtering on ID, plus Read / SkipRows / Reset / pointer / any.
	type nameOnly struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	prProj, err := parquet.NewReader[nameOnly](
		ctx, bytes.NewReader(data), int64(len(data)),
		parquet.WithNP(1),
		parquet.WithBatchSize(2),
		parquet.WithFilter(parquet.Ge("id", 2)),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, prProj.Close()) }()

	// Skip first matching row (ID 2 = bob), read next 2 (carol, dave), then remaining (eve).
	require.NoError(t, prProj.SkipRows(ctx, 1))
	dst := make([]nameOnly, 2)
	n, err := prProj.Read(ctx, dst)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, []nameOnly{{Name: "carol"}, {Name: "dave"}}, dst)

	n, err = prProj.Read(ctx, dst)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, n)
	require.Equal(t, "eve", dst[0].Name)

	// Reset and read from start.
	require.NoError(t, prProj.Reset(ctx))
	n, err = prProj.Read(ctx, dst[:1])
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, "bob", dst[0].Name)

	// Reader[*nameOnly] and Reader[any] with filter.
	prPtr, err := parquet.NewReader[*nameOnly](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("id", 5)))
	require.NoError(t, err)
	defer func() { require.NoError(t, prPtr.Close()) }()
	ptrs := make([]*nameOnly, 2)
	n, err = prPtr.Read(ctx, ptrs)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, n)
	require.Equal(t, "eve", ptrs[0].Name)

	prAny, err := parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("id", 1)))
	require.NoError(t, err)
	defer func() { require.NoError(t, prAny.Close()) }()
	anyRows := make([]any, 2)
	n, err = prAny.Read(ctx, anyRows)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, n)

	// Validation error contracts.
	_, err = parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("nonexistent", 1)))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	_, err = parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("id", "not-an-int")))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	_, err = parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("code", "TOO_LONG")))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	_, err = parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("id", nil)))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.And()))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Not(nil)))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[filterRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("tags.list.element", "x")))
	require.ErrorIs(t, err, parquet.ErrUnsupported)
	_, err = parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Eq("id", 1)))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
}

func int32Ptr(v int32) *int32 { return &v }
