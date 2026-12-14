package reader

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/writer"
)

type contextTrackingReader struct {
	io.ReaderAt
	mu       sync.Mutex
	contexts *[]context.Context
}

func (r *contextTrackingReader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	r.mu.Lock()
	*r.contexts = append(*r.contexts, ctx)
	r.mu.Unlock()
	return r.ReadAt(p, off)
}

func TestParquetReaderWithContext(t *testing.T) {
	var file bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &file, new(Record), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), Record{Str1: "context"}))
	require.NoError(t, pw.Write(context.Background(), Record{Str1: "context"}))
	require.NoError(t, pw.WriteStop(context.Background()))

	var contexts []context.Context
	data := file.Bytes()
	tracking := &contextTrackingReader{ReaderAt: bytes.NewReader(data), contexts: &contexts}
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "constructor")
	pr, err := NewParquetReader(ctx, tracking, int64(len(data)), new(Record), WithNP(1), WithTailPrefetchSize(-1))
	require.NoError(t, err)
	require.NotEmpty(t, contexts)
	for _, got := range contexts {
		require.Equal(t, "constructor", got.Value(contextKey{}))
	}

	contexts = nil
	rows := make([]Record, 1)
	readCtx := context.WithValue(context.Background(), contextKey{}, "read")
	require.NoError(t, pr.Read(readCtx, &rows))
	require.Equal(t, "context", rows[0].Str1)
	require.Equal(t, "read", pr.context().Value(contextKey{}))
	require.NotEmpty(t, contexts)
	for _, got := range contexts {
		require.Equal(t, "read", got.Value(contextKey{}))
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, pr.Read(canceled, &rows), context.Canceled)
}

func TestParquetReaderContextVariantsRejectCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pr := new(ParquetReader)
	dummy := bytes.NewReader([]byte("PAR1"))
	_, err := NewParquetReader(ctx, dummy, dummy.Size(), nil)
	require.ErrorIs(t, err, context.Canceled)
	_, err = NewParquetColumnReader(ctx, dummy, dummy.Size())
	require.ErrorIs(t, err, context.Canceled)
	nilCtx := map[string]context.Context{}["missing"]
	_, err = NewParquetReader(nilCtx, dummy, dummy.Size(), nil)
	require.ErrorContains(t, err, "context is nil")
	_, err = NewParquetColumnReader(nilCtx, dummy, dummy.Size())
	require.ErrorContains(t, err, "context is nil")

	tests := []struct {
		name string
		run  func() error
	}{
		{name: "footer size", run: func() error { _, err := pr.GetFooterSize(ctx); return err }},
		{name: "footer", run: func() error { return pr.ReadFooter(ctx) }},
		{name: "read", run: func() error { return pr.Read(ctx, nil) }},
		{name: "read by number", run: func() error { _, err := pr.ReadByNumber(ctx, 1); return err }},
		{name: "skip", run: func() error { return pr.SkipRows(ctx, 1) }},
		{name: "skip by path", run: func() error { return pr.SkipRowsByPath(ctx, "", 1) }},
		{name: "skip by index", run: func() error { return pr.SkipRowsByIndex(ctx, 0, 1) }},
		{name: "column by path", run: func() error { _, _, _, err := pr.ReadColumnByPath(ctx, "", 1); return err }},
		{name: "column by index", run: func() error { _, _, _, err := pr.ReadColumnByIndex(ctx, 0, 1); return err }},
		{name: "bloom filter", run: func() error { _, err := pr.BloomFilterCheck(ctx, "", 0, nil); return err }},
		{name: "column index", run: func() error { _, err := pr.ReadColumnIndex(ctx, 0, 0); return err }},
		{name: "offset index", run: func() error { _, err := pr.ReadOffsetIndex(ctx, 0, 0); return err }},
		{name: "all page headers", run: func() error { _, err := pr.GetAllPageHeaders(ctx, 0, 0); return err }},
		{name: "first page header", run: func() error { _, err := pr.GetFirstDataPageHeader(ctx, 0, 0); return err }},
		{name: "dictionary values", run: func() error { _, err := pr.ReadDictionaryPageValues(ctx, 0, 0, 0); return err }},
		{name: "column dictionary values", run: func() error { _, err := pr.ReadDictionaryPageValuesInColumn(ctx, 0, 0); return err }},
		{name: "reset", run: func() error { return pr.Reset(ctx) }},
		{name: "stop", run: func() error { return pr.ReadStop(ctx) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorIs(t, tt.run(), context.Canceled)
		})
	}

	ctx = nil
	for _, tt := range tests {
		t.Run("nil/"+tt.name, func(t *testing.T) {
			pr = new(ParquetReader)
			require.ErrorContains(t, tt.run(), "context is nil")
		})
	}
}
