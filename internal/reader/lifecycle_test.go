package reader

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/writer"
)

type closeErrorCloser struct{}

func (closeErrorCloser) Close() error { return io.ErrClosedPipe }

type closeTrackingReaderAt struct {
	*bytes.Reader
	closeCalls int
}

func (r *closeTrackingReaderAt) Close() error {
	r.closeCalls++
	return nil
}

func TestLifecycleWithAlreadyCancelledContext(t *testing.T) {
	tests := []struct {
		name       string
		run        func(*ParquetReader, context.Context) error
		wantClosed bool
	}{
		{name: "reset", run: func(pr *ParquetReader, ctx context.Context) error { return pr.Reset(ctx) }},
		{name: "stop", wantClosed: true, run: func(pr *ParquetReader, ctx context.Context) error { return pr.ReadStop(ctx) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			owned := &closeTrackingReaderAt{Reader: bytes.NewReader(nil)}
			pr := &ParquetReader{ownedCloser: owned}
			require.ErrorIs(t, tt.run(pr, ctx), context.Canceled)
			require.Equal(t, tt.wantClosed, owned.closeCalls == 1)
		})
	}
}

func TestReadStopOwnedCloserError(t *testing.T) {
	pr := &ParquetReader{ownedCloser: closeErrorCloser{}}
	err := pr.ReadStop(context.Background())
	require.Error(t, err)
	require.True(t, errors.Is(err, io.ErrClosedPipe))
	// Second ReadStop is idempotent and does not re-close.
	require.NoError(t, pr.ReadStop(context.Background()))
}

func TestAlreadyCancelledResetPreservesPosition(t *testing.T) {
	pr := newCancellationReader(t)
	rows := make([]cancellationRow, 1)
	require.NoError(t, pr.Read(t.Context(), &rows))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := pr.Reset(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrResetRequired)
	require.NoError(t, pr.Read(t.Context(), &rows))
	require.Equal(t, []cancellationRow{{1, 1, 1}}, rows)
}

func TestOpenFileAndOwnership(t *testing.T) {
	type row struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}

	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(row), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), row{ID: 99}))
	require.NoError(t, pw.WriteStop(context.Background()))
	data := buf.Bytes()

	t.Run("caller_owned_reader_not_closed", func(t *testing.T) {
		cr := &closeTrackingReaderAt{Reader: bytes.NewReader(data)}
		pr, err := NewParquetReader(context.Background(), cr, cr.Size(), new(row), WithNP(1))
		require.NoError(t, err)
		got := make([]row, 1)
		require.NoError(t, pr.Read(context.Background(), &got))
		require.Equal(t, int64(99), got[0].ID)
		require.NoError(t, pr.ReadStop(context.Background()))
		require.Zero(t, cr.closeCalls)
	})

	t.Run("open_file_and_column_file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		require.NoError(t, os.WriteFile(path, data, 0o600))

		var nilCtx context.Context
		_, err := OpenFile(nilCtx, path, new(row))
		require.ErrorContains(t, err, "context is nil")

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = OpenFile(canceled, path, new(row))
		require.ErrorIs(t, err, context.Canceled)

		_, err = OpenFile(context.Background(), filepath.Join(t.TempDir(), "missing.parquet"), new(row))
		require.ErrorContains(t, err, "open file")

		pr, err := OpenFile(context.Background(), path, new(row), WithNP(1))
		require.NoError(t, err)
		got := make([]row, 1)
		require.NoError(t, pr.Read(context.Background(), &got))
		require.Equal(t, int64(99), got[0].ID)
		require.NoError(t, pr.ReadStop(context.Background()))
		require.NoError(t, pr.ReadStop(context.Background()))

		cr, err := OpenColumnFile(context.Background(), path, WithNP(1))
		require.NoError(t, err)
		vals, _, _, err := cr.ReadColumn(context.Background(), leafAt(cr.SchemaHandler, 0), 1)
		require.NoError(t, err)
		require.Equal(t, []any{int64(99)}, vals)
		require.NoError(t, cr.ReadStop(context.Background()))

		// Invalid file closes handle cleanly on failure.
		badPath := filepath.Join(t.TempDir(), "bad.parquet")
		require.NoError(t, os.WriteFile(badPath, []byte("not-parquet"), 0o600))
		_, err = OpenFile(context.Background(), badPath, new(row))
		require.Error(t, err)
		_, err = OpenColumnFile(context.Background(), badPath)
		require.Error(t, err)
	})
}
