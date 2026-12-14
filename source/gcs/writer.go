package gcs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"cloud.google.com/go/storage"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.Writer             = (*Writer)(nil)
	_ parquet.WriterContext = (*Writer)(nil)
	_ io.Closer             = (*Writer)(nil)
	_ parquet.CloserContext = (*Writer)(nil)
)

// Writer streams writes to a GCS object.
type Writer struct {
	client      *storage.Client
	ownedClient bool
	writer      *storage.Writer
	closed      bool

	closeOnce sync.Once
	closeErr  error
}

// NewWriter creates a GCS Writer for bucket/name using ctx.
func NewWriter(ctx context.Context, bucket, name string, opts ...Option) (*Writer, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if bucket == "" {
		return nil, fmt.Errorf("bucket is empty")
	}
	if name == "" {
		return nil, fmt.Errorf("object name is empty")
	}

	cfg := applyOptions(opts)
	var (
		client      *storage.Client
		ownedClient bool
		err         error
	)
	if cfg.clientSet {
		if cfg.client == nil {
			return nil, fmt.Errorf("client is nil")
		}
		client = cfg.client
	} else {
		client, err = storage.NewClient(ctx)
		if err != nil {
			return nil, fmt.Errorf("create storage client: %w", err)
		}
		ownedClient = true
	}

	obj := client.Bucket(bucket).Object(name)
	return &Writer{
		client:      client,
		ownedClient: ownedClient,
		writer:      obj.NewWriter(ctx),
	}, nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes p to the GCS object after checking ctx.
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

// Close commits the upload and closes an internally created client. Repeated calls return the first result.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.closed = true
		var uploadErr, clientErr error
		if w.writer != nil {
			if err := w.writer.Close(); err != nil {
				uploadErr = fmt.Errorf("close GCS writer: %w", err)
			}
		}
		if w.ownedClient && w.client != nil {
			if err := w.client.Close(); err != nil {
				clientErr = fmt.Errorf("close GCS client: %w", err)
			}
		}
		w.closeErr = errors.Join(uploadErr, clientErr)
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
