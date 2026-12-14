package reader

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/writer"
)

type countedReaderAt struct {
	*bytes.Reader
	calls atomic.Int64
	errAt int64
}

func (c *countedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	if c.errAt >= 0 && off >= c.errAt {
		return 0, errors.New("injected prefetch failure")
	}
	return c.Reader.ReadAt(p, off)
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
		// Row group 0 spans were released once row group 1 was read.
		pr.prefetchMu.Lock()
		_, hasRG0 := pr.prefetchedRG[0]
		pr.prefetchMu.Unlock()
		require.False(t, hasRG0)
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

		// Out-of-bounds row group index and nil guards are no-ops.
		require.NoError(t, pr.ensureRowGroupPrefetched(ctx, -1))
		require.NoError(t, pr.ensureRowGroupPrefetched(ctx, 99))
		pr.prefetchedRG = nil
		require.NoError(t, pr.ensureRowGroupPrefetched(ctx, 0))

		// Waiting on an in-flight prefetch honors context cancellation.
		blocked := &rgPrefetchState{done: make(chan struct{})}
		pr.prefetchMu.Lock()
		pr.prefetchedRG[1] = blocked
		pr.prefetchMu.Unlock()
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, pr.ensureRowGroupPrefetched(canceled, 1), context.Canceled)
		close(blocked.done)
		require.NoError(t, pr.ensureRowGroupPrefetched(ctx, 1))

		// Guard branches in releaseCompletedRowGroups and rowGroupPrefetchRanges.
		pr.ColumnBuffers["nil_guard"] = nil
		pr.releaseCompletedRowGroups()
		delete(pr.ColumnBuffers, "nil_guard")

		origRG := pr.Footer.RowGroups[0]
		pr.Footer.RowGroups[0] = nil
		require.Nil(t, pr.rowGroupPrefetchRanges(0))
		pr.Footer.RowGroups[0] = origRG

		// Direct releaseCompletedRowGroups on empty buffers.
		empty := &ParquetReader{}
		empty.releaseCompletedRowGroups()
		empty.releaseAllPrefetchedGroups()

		// Zero-count skip/read and ColumnBufferType guard branches.
		require.NoError(t, pr.SkipRowsByPath(ctx, pr.SchemaHandler.ValueColumns[0], 0))
		vals, rls, dls, err := pr.ReadColumnByPath(ctx, pr.SchemaHandler.ValueColumns[0], 0)
		require.NoError(t, err)
		require.Empty(t, vals)
		require.Empty(t, rls)
		require.Empty(t, dls)

		require.Equal(t, "a.b", columnDisplayName(nil, "a\x01b"))
		require.Nil(t, (&ColumnBufferType{}).readMetaData())
		require.ErrorIs(t, (&ColumnBufferType{}).advanceRowGroup(), io.EOF)
		_, err = NewColumnBuffer(bytes.NewReader(data), int64(len(data)), pr.Footer, pr.SchemaHandler, pr.SchemaHandler.ValueColumns[0], &layout.PageReadOptions{Context: canceled})
		require.ErrorIs(t, err, context.Canceled)

		// Negative chunk offset rejected in advanceRowGroup.
		savedOff := pr.Footer.RowGroups[0].Columns[0].MetaData.DataPageOffset
		pr.Footer.RowGroups[0].Columns[0].MetaData.DataPageOffset = -5
		_, err = NewColumnBuffer(bytes.NewReader(data), int64(len(data)), pr.Footer, pr.SchemaHandler, pr.SchemaHandler.ValueColumns[0], nil)
		require.ErrorContains(t, err, "negative column chunk offset")
		pr.Footer.RowGroups[0].Columns[0].MetaData.DataPageOffset = savedOff

		// Footer guard branches.
		_, _, err = (&ParquetReader{}).getFooterTail()
		require.ErrorContains(t, err, "reader is nil")
		err = (&ParquetReader{r: &countedReaderAt{Reader: bytes.NewReader(data), errAt: 0}, fileSize: int64(len(data))}).readPlainFooter(10)
		require.ErrorContains(t, err, "read footer")
	})
}
