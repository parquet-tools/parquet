package swiftsource

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/ncw/swift"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.Writer             = (*Writer)(nil)
	_ parquet.WriterContext = (*Writer)(nil)
	_ io.Closer             = (*Writer)(nil)
	_ parquet.CloserContext = (*Writer)(nil)
)

// Writer streams writes to an OpenStack Swift object.
// The caller retains ownership of the underlying swift.Connection.
type Writer struct {
	fileWriter *swift.ObjectCreateFile
	closed     bool

	closeOnce sync.Once
	closeErr  error
}

// NewWriter creates an OpenStack Swift Writer for container/path using ctx.
func NewWriter(ctx context.Context, conn *swift.Connection, container, path string) (*Writer, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if conn == nil {
		return nil, fmt.Errorf("connection is nil")
	}
	if container == "" {
		return nil, fmt.Errorf("container is empty")
	}
	if path == "" {
		return nil, fmt.Errorf("path is empty")
	}
	fw, err := conn.ObjectCreate(container, path, false, "", "", nil)
	if err != nil {
		return nil, fmt.Errorf("swift object create: %w", err)
	}
	return &Writer{fileWriter: fw}, nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes p to the Swift object after checking ctx.
func (w *Writer) WriteContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if w.closed || w.fileWriter == nil {
		return 0, fmt.Errorf("writer is closed")
	}
	return w.fileWriter.Write(p)
}

// Close commits the Swift object upload. Repeated calls return the first result.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.closed = true
		if w.fileWriter != nil {
			if err := w.fileWriter.Close(); err != nil {
				w.closeErr = fmt.Errorf("close Swift writer: %w", err)
			}
		}
	})
	return w.closeErr
}

// CloseContext commits the upload and reports both ctx.Err() and any close error.
func (w *Writer) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), w.Close())
}
