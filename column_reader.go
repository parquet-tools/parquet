package parquet

import (
	"context"
	"io"

	ireader "github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/source"
)

var _ io.Closer = (*ColumnReader)(nil)

// ColumnReader reads and skips individual Parquet columns independently without exposing row-oriented cursors.
type ColumnReader struct {
	baseReader
}

// NewColumnReader creates a ColumnReader over pFile using ctx; the caller retains ownership of pFile.
func NewColumnReader(ctx context.Context, pFile source.ParquetFileReader, opts ...ReaderOption) (*ColumnReader, error) {
	cfg, err := buildReaderConfig(opts)
	if err != nil {
		return nil, err
	}
	pr, err := ireader.NewParquetColumnReader(ctx, pFile, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &ColumnReader{baseReader: baseReader{pr: pr}}, nil
}

// OpenColumnFile opens the local Parquet file at path and returns a ColumnReader that closes it on Close.
func OpenColumnFile(ctx context.Context, path string, opts ...ReaderOption) (*ColumnReader, error) {
	cfg, err := buildReaderConfig(opts)
	if err != nil {
		return nil, err
	}
	pr, err := ireader.OpenColumnFile(ctx, path, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &ColumnReader{baseReader: baseReader{pr: pr}}, nil
}

// ReadColumnByPath reads up to num values from the column at pathStr along with its repetition and definition levels.
func (cr *ColumnReader) ReadColumnByPath(ctx context.Context, pathStr string, num int64) (values []any, rls, dls []int32, err error) {
	if err := cr.checkOpen(ctx); err != nil {
		return nil, nil, nil, err
	}
	return cr.pr.ReadColumnByPath(ctx, pathStr, num)
}

// ReadColumnByIndex reads up to num values from the leaf column at index along with its repetition and definition levels.
func (cr *ColumnReader) ReadColumnByIndex(ctx context.Context, index, num int64) (values []any, rls, dls []int32, err error) {
	if err := cr.checkOpen(ctx); err != nil {
		return nil, nil, nil, err
	}
	return cr.pr.ReadColumnByIndex(ctx, index, num)
}

// SkipRowsByPath skips num rows in the column at pathStr.
func (cr *ColumnReader) SkipRowsByPath(ctx context.Context, pathStr string, num int64) error {
	if err := cr.checkOpen(ctx); err != nil {
		return err
	}
	return cr.pr.SkipRowsByPath(ctx, pathStr, num)
}

// SkipRowsByIndex skips num rows in the leaf column at index.
func (cr *ColumnReader) SkipRowsByIndex(ctx context.Context, index, num int64) error {
	if err := cr.checkOpen(ctx); err != nil {
		return err
	}
	return cr.pr.SkipRowsByIndex(ctx, index, num)
}

// Reset restarts all column cursors at row zero and clears ErrResetRequired.
func (cr *ColumnReader) Reset(ctx context.Context) error {
	if err := cr.checkOpen(ctx); err != nil {
		return err
	}
	return cr.pr.Reset(ctx)
}
