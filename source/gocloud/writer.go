package gocloud

import (
	"context"
	"errors"
	"fmt"
	"io"

	"gocloud.dev/blob"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.Writer             = (*Writer)(nil)
	_ parquet.WriterContext = (*Writer)(nil)
	_ io.Closer             = (*Writer)(nil)
	_ parquet.CloserContext = (*Writer)(nil)
)

// Writer streams writes to a GoCloud CDK blob object.
// The caller retains ownership of the underlying blob.Bucket.
type Writer struct {
	writer *blob.Writer
	closed bool
}

// NewWriter creates a Writer for key in b using ctx.
func NewWriter(ctx context.Context, b *blob.Bucket, key string) (*Writer, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil {
		return nil, fmt.Errorf("bucket is nil")
	}
	if key == "" {
		return nil, fmt.Errorf("key is empty")
	}
	w, err := b.NewWriter(ctx, key, nil)
	if err != nil {
		return nil, fmt.Errorf("create blob writer %q: %w", key, err)
	}
	return &Writer{writer: w}, nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes p to the blob after checking ctx.
func (w *Writer) WriteContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if w.closed || w.writer == nil {
		return 0, fmt.Errorf("writer is closed")
	}
	return w.writer.Write(p)
}

// Close commits the blob upload. Repeated calls are no-ops.
func (w *Writer) Close() error {
	if w.closed || w.writer == nil {
		return nil
	}
	w.closed = true
	return w.writer.Close()
}

// CloseContext commits the blob upload and reports both ctx.Err() and any close error.
func (w *Writer) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), w.Close())
}
