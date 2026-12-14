package parquet

import (
	"context"
	"io"

	"github.com/parquet-tools/parquet/internal/perr"
	ireader "github.com/parquet-tools/parquet/internal/reader"
)

var (
	_ io.Closer     = (*ColumnReader)(nil)
	_ CloserContext = (*ColumnReader)(nil)
)

// ColumnReader reads and skips individual Parquet columns independently without exposing row-oriented cursors.
type ColumnReader struct {
	baseReader
}

// NewColumnReader creates a ColumnReader over r of byte length size using ctx; the caller retains ownership of r.
func NewColumnReader(ctx context.Context, r io.ReaderAt, size int64, opts ...ReaderOption) (*ColumnReader, error) {
	cfg, err := buildReaderConfig(opts)
	if err != nil {
		return nil, err
	}
	if cfg.hasFilter {
		return nil, perr.Errorf(perr.ErrInvalidOption, "WithFilter is not supported on ColumnReader")
	}
	pr, err := ireader.NewParquetColumnReader(ctx, r, size, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &ColumnReader{baseReader: baseReader{pr: pr}}, nil
}

// OpenColumnFile opens the local file at path and returns a ColumnReader that owns and closes it on Close.
func OpenColumnFile(ctx context.Context, path string, opts ...ReaderOption) (*ColumnReader, error) {
	cfg, err := buildReaderConfig(opts)
	if err != nil {
		return nil, err
	}
	if cfg.hasFilter {
		return nil, perr.Errorf(perr.ErrInvalidOption, "WithFilter is not supported on ColumnReader")
	}
	pr, err := ireader.OpenColumnFile(ctx, path, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &ColumnReader{baseReader: baseReader{pr: pr}}, nil
}

// ReadColumnByPath reads up to num values from the column at pathStr along with its repetition and definition levels.
func (cr *ColumnReader) ReadColumnByPath(ctx context.Context, pathStr string, num int64) (values []any, rls, dls []int32, err error) {
	return cr.pr.ReadColumnByPath(ctx, pathStr, num)
}

// ReadColumnByIndex reads up to num values from the leaf column at index along with its repetition and definition levels.
func (cr *ColumnReader) ReadColumnByIndex(ctx context.Context, index, num int64) (values []any, rls, dls []int32, err error) {
	return cr.pr.ReadColumnByIndex(ctx, index, num)
}

// SkipRowsByPath skips num rows in the column at pathStr.
func (cr *ColumnReader) SkipRowsByPath(ctx context.Context, pathStr string, num int64) error {
	return cr.pr.SkipRowsByPath(ctx, pathStr, num)
}

// SkipRowsByIndex skips num rows in the leaf column at index.
func (cr *ColumnReader) SkipRowsByIndex(ctx context.Context, index, num int64) error {
	return cr.pr.SkipRowsByIndex(ctx, index, num)
}

// Reset restarts all column cursors at row zero and clears ErrResetRequired.
func (cr *ColumnReader) Reset(ctx context.Context) error {
	return cr.pr.Reset(ctx)
}
