package reader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/pio"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/writer"
)

type countedReaderAt struct {
	*bytes.Reader
	calls atomic.Int64
	bytes atomic.Int64
	errAt int64
}

func (c *countedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	if c.errAt >= 0 && off >= c.errAt {
		return 0, errors.New("injected prefetch failure")
	}
	n, err := c.Reader.ReadAt(p, off)
	c.bytes.Add(int64(n))
	return n, err
}

// gatedReaderAt blocks each read while armed until gate closes, signaling entered first.
type gatedReaderAt struct {
	*bytes.Reader
	armed   atomic.Bool
	entered chan struct{}
	gate    chan struct{}
}

func (g *gatedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if g.armed.Load() {
		g.entered <- struct{}{}
		<-g.gate
	}
	return g.Reader.ReadAt(p, off)
}

// chunkRanges returns the byte range of every column chunk, indexed by row group and then leaf.
func chunkRanges(t *testing.T, pr *ParquetReader) [][]pio.ByteRange {
	t.Helper()
	ranges := make([][]pio.ByteRange, len(pr.Footer.RowGroups))
	for g, rg := range pr.Footer.RowGroups {
		for _, chunk := range rg.Columns {
			md := chunk.MetaData
			start := md.GetDataPageOffset()
			if md.IsSetDictionaryPageOffset() && md.GetDictionaryPageOffset() < start {
				start = md.GetDictionaryPageOffset()
			}
			ranges[g] = append(ranges[g], pio.ByteRange{Offset: start, Length: md.GetTotalCompressedSize()})
		}
	}
	return ranges
}

func TestPrefetchScope(t *testing.T) {
	type row struct {
		A int64  `parquet:"name=a, type=INT64"`
		B int64  `parquet:"name=b, type=INT64"`
		C string `parquet:"name=c, type=BYTE_ARRAY, convertedtype=UTF8"`
		D int64  `parquet:"name=d, type=INT64"`
	}
	const rowGroups, rowsPerGroup = 3, 2000
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(row), writer.WithNP(1), writer.WithPageSize(1024))
	require.NoError(t, err)
	for g := range rowGroups {
		for i := range rowsPerGroup {
			n := int64(g*rowsPerGroup + i)
			require.NoError(t, pw.Write(context.Background(), row{A: n, B: n * 7, C: fmt.Sprintf("value-%d", n), D: n * 13}))
		}
		require.NoError(t, pw.Flush(context.Background(), true))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	data := buf.Bytes()
	const numRows = rowGroups * rowsPerGroup

	open := func(t *testing.T, opts ...ReaderOption) (*ParquetReader, *countedReaderAt, [][]pio.ByteRange) {
		t.Helper()
		cr := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
		pr, err := NewParquetColumnReader(context.Background(), cr, cr.Size(), append([]ReaderOption{WithTailPrefetchSize(-1)}, opts...)...)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.Background())) })
		ranges := chunkRanges(t, pr)
		require.Len(t, ranges, rowGroups)
		cr.calls.Store(0)
		cr.bytes.Store(0)
		return pr, cr, ranges
	}

	t.Run("one_column_fetches_only_its_chunks", func(t *testing.T) {
		pr, cr, ranges := open(t)
		values, _, _, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 1), numRows)
		require.NoError(t, err)
		require.Len(t, values, numRows)

		var want int64
		for g := range ranges {
			want += ranges[g][1].Length
		}
		require.Equal(t, int64(rowGroups), cr.calls.Load())
		require.Equal(t, want, cr.bytes.Load())
	})

	t.Run("other_column_after_reset_fetches_only_its_chunks", func(t *testing.T) {
		ctx := context.Background()
		pr, cr, ranges := open(t)
		_, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 0), numRows)
		require.NoError(t, err)
		require.NoError(t, pr.Reset(ctx))
		cr.calls.Store(0)
		cr.bytes.Store(0)

		values, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 1), numRows)
		require.NoError(t, err)
		require.Len(t, values, numRows)
		var want int64
		for g := range ranges {
			want += ranges[g][1].Length
		}
		require.Equal(t, int64(rowGroups), cr.calls.Load())
		require.Equal(t, want, cr.bytes.Load())
		require.Zero(t, pr.coalesced.UsedBytes())
	})

	t.Run("limit_below_min_window_reads_as_without_prefetch", func(t *testing.T) {
		ctx := context.Background()
		plain, plainReads, _ := open(t, WithReadCoalesceGap(-1))
		_, _, _, err := plain.ReadColumn(ctx, leafAt(plain.SchemaHandler, 1), numRows)
		require.NoError(t, err)

		for name, limit := range map[string]int64{"one_byte": 1, "64_bytes": 64} {
			t.Run(name, func(t *testing.T) {
				pr, cr, _ := open(t, WithReadMemoryLimit(limit))
				values, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 1), numRows)
				require.NoError(t, err)
				require.Len(t, values, numRows)
				// Each chunk's prefetch caches what fits the limit, and the rest is read as without prefetch.
				require.LessOrEqual(t, cr.calls.Load(), plainReads.calls.Load()+rowGroups)
				require.Zero(t, pr.coalesced.UsedBytes())
			})
		}
	})

	t.Run("serial_row_read_fetches_each_row_group_once", func(t *testing.T) {
		// With one worker, each column runs through every row group before the next column starts.
		ctx := context.Background()
		cr := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
		pr, err := NewParquetReader(ctx, cr, cr.Size(), new(row), WithNP(1), WithTailPrefetchSize(-1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		cr.calls.Store(0)

		rows := make([]row, numRows)
		require.NoError(t, pr.Read(ctx, &rows))
		require.Equal(t, int64(numRows-1), rows[numRows-1].A)
		require.Equal(t, int64(rowGroups), cr.calls.Load())
		require.Zero(t, pr.coalesced.UsedBytes())
	})

	t.Run("chunk_finished_during_its_prefetch_is_freed", func(t *testing.T) {
		ctx := context.Background()
		gr := &gatedReaderAt{Reader: bytes.NewReader(data), entered: make(chan struct{}, 1), gate: make(chan struct{})}
		pr, err := NewParquetColumnReader(ctx, gr, gr.Size(), WithTailPrefetchSize(-1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		cb, err := pr.newColumnBuffer(0)
		require.NoError(t, err)
		pr.ColumnBuffers[0] = cb

		gr.armed.Store(true)
		errc := make(chan error, 1)
		go func() { errc <- pr.prefetchChunk(ctx, cb) }()
		<-gr.entered
		pr.finishChunk(cb, 0)
		gr.armed.Store(false)
		close(gr.gate)
		require.NoError(t, <-errc)
		require.Zero(t, pr.coalesced.UsedBytes())
	})

	t.Run("column_by_column_frees_each_chunk", func(t *testing.T) {
		// The budget holds two chunks, far less than a row group of four.
		_, _, ranges := open(t)
		var largest int64
		for g := range ranges {
			for _, r := range ranges[g] {
				largest = max(largest, r.Length)
			}
		}
		pr, cr, ranges := open(t, WithReadMemoryLimit(2*largest))

		var want int64
		for leaf := range ranges[0] {
			values, _, _, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, int64(leaf)), numRows)
			require.NoError(t, err)
			require.Len(t, values, numRows)
			require.Zero(t, pr.coalesced.UsedBytes(), "leaf %d", leaf)
			for g := range ranges {
				want += ranges[g][leaf].Length
			}
		}
		require.Equal(t, int64(rowGroups*len(ranges[0])), cr.calls.Load())
		require.Equal(t, want, cr.bytes.Load())
	})
}

func TestReaderPrefetchCoalescingAndOptions(t *testing.T) {
	type wideRow struct {
		A int64  `parquet:"name=a, type=INT64"`
		B int64  `parquet:"name=b, type=INT64"`
		C int64  `parquet:"name=c, type=INT64"`
		D string `parquet:"name=d, type=BYTE_ARRAY, convertedtype=UTF8"`
		E int64  `parquet:"name=e, type=INT64"`
		F int64  `parquet:"name=f, type=INT64"`
	}

	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(wideRow), writer.WithNP(1), writer.WithPageSize(512))
	require.NoError(t, err)
	for rg := range 2 {
		for i := range 200 {
			require.NoError(t, pw.Write(context.Background(), wideRow{
				A: int64(rg*1000 + i),
				B: int64(i * 2),
				C: int64(i * 3),
				D: "payload_string_value_for_coalescing",
				E: int64(i * 4),
				F: int64(i * 5),
			}))
		}
		require.NoError(t, pw.Flush(context.Background(), true))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	data := buf.Bytes()

	t.Run("option_validation", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			opt  ReaderOption
			want string
		}{
			{"tail_zero", WithTailPrefetchSize(0), "WithTailPrefetchSize"},
			{"tail_invalid_neg", WithTailPrefetchSize(-2), "WithTailPrefetchSize"},
			{"gap_invalid_neg", WithReadCoalesceGap(-2), "WithReadCoalesceGap"},
			{"span_zero", WithMaxReadSpan(0), "WithMaxReadSpan"},
			{"mem_zero", WithReadMemoryLimit(0), "WithReadMemoryLimit"},
			{"mem_invalid_neg", WithReadMemoryLimit(-2), "WithReadMemoryLimit"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(wideRow), tc.opt)
				require.ErrorContains(t, err, tc.want)
			})
		}
	})

	t.Run("coalesced_multi_row_group_reads_and_eviction", func(t *testing.T) {
		cr := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
		pr, err := NewParquetReader(
			context.Background(),
			cr,
			cr.Size(),
			new(wideRow),
			WithNP(4),
			WithTailPrefetchSize(4096),
			WithReadCoalesceGap(64*1024),
			WithMaxReadSpan(8*1024*1024),
			WithReadMemoryLimit(16*1024*1024),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

		// Opening only prefetches the tail.
		require.Equal(t, int64(1), cr.calls.Load())

		rows := make([]wideRow, 400)
		require.NoError(t, pr.Read(context.Background(), &rows))
		require.Equal(t, int64(0), rows[0].A)
		require.Equal(t, int64(1199), rows[399].A)

		// 1 tail + 2 coalesced row-group spans (instead of 12+ per-column/per-page reads).
		require.LessOrEqual(t, cr.calls.Load(), int64(4))
		// Every column read its chunks to the end, so nothing stays cached.
		require.Zero(t, pr.coalesced.UsedBytes())
	})

	t.Run("prefetch_error_propagates", func(t *testing.T) {
		cr := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
		pr, err := NewParquetReader(
			context.Background(),
			cr,
			cr.Size(),
			new(wideRow),
			WithNP(2),
			WithTailPrefetchSize(512),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

		cr.errAt = 0
		rows := make([]wideRow, 10)
		err = pr.Read(context.Background(), &rows)
		require.ErrorContains(t, err, "injected prefetch failure")
	})

	t.Run("constructor_and_prefetch_guard_paths", func(t *testing.T) {
		ctx := context.Background()
		_, err := NewParquetReader(ctx, nil, 10, nil)
		require.ErrorContains(t, err, "reader is nil")
		_, err = NewParquetReader(ctx, bytes.NewReader(data), -1, nil)
		require.ErrorContains(t, err, "negative file size")
		_, err = OpenColumnFile(ctx, "/nonexistent/path/to/file.parquet")
		require.Error(t, err)

		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(wideRow), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()

		cb := pr.ColumnBuffers[0]
		rg := cb.RowGroupIndex - 1

		// Row groups out of range are not prefetched.
		for _, index := range []int64{0, 99} {
			cb.RowGroupIndex = index
			require.NoError(t, pr.prefetchChunk(ctx, cb))
		}
		cb.RowGroupIndex = rg + 1

		// Waiting on an in-flight prefetch honors context cancellation.
		blocked := &chunkPrefetch{done: make(chan struct{})}
		pr.prefetchMu.Lock()
		pr.prefetchedChunks[chunkKey{cb, rg}] = blocked
		pr.prefetchMu.Unlock()
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, pr.prefetchChunk(canceled, cb), context.Canceled)
		close(blocked.done)
		require.NoError(t, pr.prefetchChunk(ctx, cb))

		// While every column is read, a nil buffer and missing state are tolerated, and the prefetch holds every column's chunk.
		pr.releaseAllPrefetchedChunks()
		nilGuard := len(schema.Leaves(pr.SchemaHandler))
		pr.ColumnBuffers[nilGuard] = nil
		pr.prefetchedChunks = nil
		pr.readingAllColumns = true
		require.NoError(t, pr.prefetchChunk(ctx, cb))
		delete(pr.ColumnBuffers, nilGuard)
		require.Len(t, pr.prefetchedChunks, len(schema.Leaves(pr.SchemaHandler)))
		for _, st := range pr.prefetchedChunks {
			require.True(t, st.held)
		}
		// Columns that already have their chunk are not prefetched again.
		own := pr.prefetchedChunks[chunkKey{cb, rg}]
		pr.finishLocked(own)
		delete(pr.prefetchedChunks, chunkKey{cb, rg})
		require.NoError(t, pr.prefetchChunk(ctx, cb))
		pr.readingAllColumns = false
		require.Len(t, pr.prefetchedChunks, len(schema.Leaves(pr.SchemaHandler)))
		require.NotSame(t, own, pr.prefetchedChunks[chunkKey{cb, rg}])
		pr.releaseAllPrefetchedChunks()
		require.Empty(t, pr.prefetchedChunks)

		// A chunk finished before any prefetch is recorded so no other column fetches it.
		pr.prefetchedChunks = nil
		pr.finishChunk(cb, rg)
		require.NoError(t, pr.prefetchChunk(ctx, cb))
		require.Len(t, pr.prefetchedChunks, 1)
		require.False(t, pr.prefetchedChunks[chunkKey{cb, rg}].held)
		pr.releaseAllPrefetchedChunks()

		// A row group or chunk missing from the footer has no range to prefetch.
		origRG := pr.Footer.RowGroups[0]
		pr.Footer.RowGroups[0] = nil
		_, ok := chunkRange(cb, 0)
		require.False(t, ok)
		pr.Footer.RowGroups[0] = origRG
		origMeta := origRG.Columns[0].MetaData
		origRG.Columns[0].MetaData = nil
		_, ok = chunkRange(cb, 0)
		require.False(t, ok)
		origRG.Columns[0].MetaData = origMeta

		// Readers without a coalesced cache skip prefetch bookkeeping.
		empty := &ParquetReader{}
		empty.finishChunk(cb, 0)
		empty.releaseAllPrefetchedChunks()

		// Zero-count skip/read and ColumnBufferType guard branches.
		first := pr.SchemaHandler.Columns()[0]
		require.NoError(t, pr.SkipColumnRows(ctx, leafIndex(t, pr.SchemaHandler, first), 0))
		vals, rls, dls, err := pr.ReadColumn(ctx, leafIndex(t, pr.SchemaHandler, first), 0)
		require.NoError(t, err)
		require.Empty(t, vals)
		require.Empty(t, rls)
		require.Empty(t, dls)

		require.Equal(t, "a", columnDisplayName(pr.SchemaHandler, schema.Leaves(pr.SchemaHandler)[0]))
		require.Nil(t, (&ColumnBufferType{}).readMetaData())
		require.ErrorIs(t, (&ColumnBufferType{}).advanceRowGroup(), io.EOF)
		_, err = NewColumnBuffer(bytes.NewReader(data), int64(len(data)), pr.Footer, pr.SchemaHandler, pr.SchemaHandler.Columns()[0], &layout.PageReadOptions{Context: canceled})
		require.ErrorIs(t, err, context.Canceled)

		// Negative chunk offset rejected in advanceRowGroup.
		savedOff := pr.Footer.RowGroups[0].Columns[0].MetaData.DataPageOffset
		pr.Footer.RowGroups[0].Columns[0].MetaData.DataPageOffset = -5
		_, err = NewColumnBuffer(bytes.NewReader(data), int64(len(data)), pr.Footer, pr.SchemaHandler, pr.SchemaHandler.Columns()[0], nil)
		require.ErrorContains(t, err, "negative column chunk offset")
		pr.Footer.RowGroups[0].Columns[0].MetaData.DataPageOffset = savedOff

		// Footer guard branches.
		_, _, err = (&ParquetReader{}).getFooterTail()
		require.ErrorContains(t, err, "reader is nil")
		err = (&ParquetReader{r: &countedReaderAt{Reader: bytes.NewReader(data), errAt: 0}, fileSize: int64(len(data))}).readPlainFooter(10)
		require.ErrorContains(t, err, "read footer")
	})
}

func TestPrefetchWindowsRowGroupLargerThanLimit(t *testing.T) {
	type row struct {
		A int64 `parquet:"name=a, type=INT64, encoding=PLAIN"`
		B int64 `parquet:"name=b, type=INT64, encoding=PLAIN"`
		C int64 `parquet:"name=c, type=INT64, encoding=PLAIN"`
		D int64 `parquet:"name=d, type=INT64, encoding=PLAIN"`
	}
	// Four 512 KB chunks in one row group, read 4 KiB at a time when not prefetched.
	const numRows, numColumns = 64 * 1024, 4
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(row), writer.WithNP(1), writer.WithPageSize(4096))
	require.NoError(t, err)
	var wantSum int64
	for i := range numRows {
		n := int64(i)
		wantSum += n
		require.NoError(t, pw.Write(ctx, row{A: n, B: n * 7, C: n * 13, D: n * 31}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()
	probe, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(row))
	require.NoError(t, err)
	require.Len(t, probe.Footer.RowGroups, 1)
	var groupSize int64
	for _, chunk := range probe.Footer.RowGroups[0].Columns {
		groupSize += chunk.MetaData.GetTotalCompressedSize()
	}
	require.NoError(t, probe.ReadStop(ctx))

	readRows := func(t *testing.T, r io.ReaderAt, size int64, opts ...ReaderOption) (*ParquetReader, int64) {
		pr, err := NewParquetReader(ctx, r, size, new(row), opts...)
		require.NoError(t, err)
		var sum int64
		for read := 0; read < numRows; {
			rows := make([]row, 4096)
			require.NoError(t, pr.Read(ctx, &rows))
			for _, r := range rows {
				sum += r.A
			}
			read += len(rows)
		}
		return pr, sum
	}
	readColumns := func(t *testing.T, r io.ReaderAt, size int64, opts ...ReaderOption) (*ParquetReader, int64) {
		pr, err := NewParquetColumnReader(ctx, r, size, opts...)
		require.NoError(t, err)
		var sum int64
		for leaf := range int64(numColumns) {
			values, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, leaf), numRows)
			require.NoError(t, err)
			require.Len(t, values, numRows)
			if leaf == 0 {
				for _, v := range values {
					sum += v.(int64)
				}
			}
		}
		return pr, sum
	}

	testCases := map[string]struct {
		read func(*testing.T, io.ReaderAt, int64, ...ReaderOption) (*ParquetReader, int64)
		// The limit is the row group's size over limitDivisor; a row group's windows share half of it.
		limitDivisor int64
		maxCalls     int64
	}{
		// Four columns share a quarter of the group, so each chunk takes about four windows.
		"reader": {read: readRows, limitDivisor: 2, maxCalls: 5 * numColumns},
		// Only the column being read is active, so it gets the sixteenth of the group to itself.
		"column_reader": {read: readColumns, limitDivisor: 8, maxCalls: 5 * numColumns},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cr := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
			pr, sum := tc.read(t, cr, cr.Size(), WithTailPrefetchSize(-1), WithReadMemoryLimit(groupSize/tc.limitDivisor))
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			require.Equal(t, wantSum, sum)
			// Opening reads the footer length and then the footer; every other read fetches a window.
			require.LessOrEqual(t, cr.calls.Load()-2, tc.maxCalls)
			require.Zero(t, pr.coalesced.UsedBytes())
		})
	}

	t.Run("window_guards", func(t *testing.T) {
		cr := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
		pr, err := NewParquetColumnReader(ctx, cr, cr.Size(), WithTailPrefetchSize(-1), WithReadMemoryLimit(groupSize/8))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		cb, err := pr.newColumnBuffer(1)
		require.NoError(t, err)
		pr.ColumnBuffers[1] = cb
		start := pr.Footer.RowGroups[0].Columns[1].MetaData.GetDataPageOffset()

		// A reader without a cache has no window to move.
		_, ok, err := (&ParquetReader{}).cachedEnd(ctx, cb, start, start+100)
		require.NoError(t, err)
		require.False(t, ok)

		// A chunk whose prefetch is still in flight keeps its window.
		pr.prefetchedChunks[chunkKey{cb, 0}] = &chunkPrefetch{done: make(chan struct{}), end: start + 100, window: 100}
		_, ok, err = pr.cachedEnd(ctx, cb, start, start+100)
		require.NoError(t, err)
		require.False(t, ok)
		require.Zero(t, cr.calls.Load()-2)
		pr.releaseAllPrefetchedChunks()

		// A failed window fetch fails the read that needed it.
		values, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 0), 1000)
		require.NoError(t, err)
		require.Len(t, values, 1000)
		cr.errAt = 0
		_, _, _, err = pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 0), numRows-1000)
		require.ErrorContains(t, err, "injected prefetch failure")
	})
}

func TestPrefetchWindowsPagesLargerThanWindow(t *testing.T) {
	type row struct {
		A int64 `parquet:"name=a, type=INT64, encoding=PLAIN"`
		B int64 `parquet:"name=b, type=INT64, encoding=PLAIN"`
		C int64 `parquet:"name=c, type=INT64, encoding=PLAIN"`
		D int64 `parquet:"name=d, type=INT64, encoding=PLAIN"`
	}
	// Each chunk is one page of about 256 KB. Under a 256 KiB limit, Read gives each of the four columns
	// a 64 KiB window and a ColumnReader reading one column gives it 128 KiB; both are smaller than a page.
	const numRows, numColumns, limit = 64 * 1024, 4, 256 << 10
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(row), writer.WithNP(1), writer.WithPageSize(1<<20))
	require.NoError(t, err)
	for i := range numRows {
		n := int64(i)
		require.NoError(t, pw.Write(ctx, row{A: n, B: n * 7, C: n * 13, D: n * 31}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()

	readRows := func(t *testing.T, r io.ReaderAt, opts ...ReaderOption) *ParquetReader {
		pr, err := NewParquetReader(ctx, r, int64(len(data)), new(row), opts...)
		require.NoError(t, err)
		rows := make([]row, numRows)
		require.NoError(t, pr.Read(ctx, &rows))
		require.Equal(t, int64(numRows-1)*31, rows[numRows-1].D)
		return pr
	}
	readColumns := func(t *testing.T, r io.ReaderAt, opts ...ReaderOption) *ParquetReader {
		pr, err := NewParquetColumnReader(ctx, r, int64(len(data)), opts...)
		require.NoError(t, err)
		for leaf := range int64(numColumns) {
			values, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, leaf), numRows)
			require.NoError(t, err)
			require.Len(t, values, numRows)
		}
		return pr
	}

	testCases := map[string]func(*testing.T, io.ReaderAt, ...ReaderOption) *ParquetReader{
		"reader":        readRows,
		"column_reader": readColumns,
	}
	for name, read := range testCases {
		t.Run(name, func(t *testing.T) {
			plain := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
			require.NoError(t, read(t, plain, WithTailPrefetchSize(-1), WithReadCoalesceGap(-1)).ReadStop(ctx))

			cr := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
			pr := read(t, cr, WithTailPrefetchSize(-1), WithReadMemoryLimit(limit))
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			// A page read longer than the window takes one request, as without prefetch, not one per window.
			require.LessOrEqual(t, cr.calls.Load(), plain.calls.Load())
			require.Zero(t, pr.coalesced.UsedBytes())
		})
	}
}

func TestWindowSize(t *testing.T) {
	testCases := map[string]struct {
		lengths []int64
		budget  int64
		want    int64
	}{
		"unlimited":    {lengths: []int64{1 << 30}, budget: -1, want: math.MaxInt64},
		"all-fit":      {lengths: []int64{100 << 10, 200 << 10}, budget: 300 << 10, want: math.MaxInt64},
		"equal-shares": {lengths: []int64{1 << 20, 1 << 20, 1 << 20, 1 << 20}, budget: 1 << 20, want: 256 << 10},
		// The small chunk fits whole and leaves the rest of the budget to the large ones.
		"small-chunk-whole": {lengths: []int64{4 << 20, 100 << 10, 4 << 20}, budget: 1124 << 10, want: 512 << 10},
		"floor":             {lengths: []int64{1 << 20, 1 << 20}, budget: 1 << 10, want: minWindow},
		"no-chunks":         {budget: 1 << 20, want: math.MaxInt64},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, windowSize(tc.lengths, tc.budget))
		})
	}
}
