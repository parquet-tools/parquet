package hdfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.Writer             = (*Writer)(nil)
	_ parquet.WriterContext = (*Writer)(nil)
	_ io.Closer             = (*Writer)(nil)
	_ parquet.CloserContext = (*Writer)(nil)
)

// Writer writes sequentially to an HDFS file.
type Writer struct {
	client      hdfsClientIface
	ownedClient bool
	fileWriter  hdfsFileWriterIface
	closed      bool

	closeOnce sync.Once
	closeErr  error
}

// NewWriter creates an HDFS file at path using ctx and optional configuration.
func NewWriter(ctx context.Context, hosts []string, path string, opts ...Option) (*Writer, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == "" {
		return nil, fmt.Errorf("path is empty")
	}
	client, ownedClient, _, err := resolveClient(hosts, opts)
	if err != nil {
		return nil, err
	}
	fw, err := client.Create(path)
	if err != nil {
		if ownedClient {
			err = errors.Join(err, client.Close())
		}
		return nil, fmt.Errorf("create hdfs file %q: %w", path, err)
	}
	return &Writer{
		client:      client,
		ownedClient: ownedClient,
		fileWriter:  fw,
	}, nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes p to the HDFS file after checking ctx.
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

// Close closes the HDFS file writer and an internally created client. Repeated calls return the first result.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.closed = true
		var fileErr, clientErr error
		if w.fileWriter != nil {
			if err := w.fileWriter.Close(); err != nil {
				fileErr = fmt.Errorf("close HDFS file writer: %w", err)
			}
		}
		if w.ownedClient && w.client != nil {
			if err := w.client.Close(); err != nil {
				clientErr = fmt.Errorf("close HDFS client: %w", err)
			}
		}
		w.closeErr = errors.Join(fileErr, clientErr)
	})
	return w.closeErr
}

// CloseContext closes the writer and reports both ctx.Err() and any close error.
func (w *Writer) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), w.Close())
}
