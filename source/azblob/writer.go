package azblob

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

// Writer streams writes to an Azure Block Blob.
type Writer struct {
	cancelUpload context.CancelFunc
	pipeWriter   *io.PipeWriter
	writeDone    chan error

	mu        sync.Mutex
	uploadErr error
	closed    bool

	closeOnce sync.Once
	closeErr  error
}

// NewWriter starts a streaming upload to blobURL using ctx.
func NewWriter(ctx context.Context, blobURL string, opts ...Option) (*Writer, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client, err := resolveClient(blobURL, opts)
	if err != nil {
		return nil, err
	}

	pr, pw := io.Pipe()
	uploadCtx, cancel := context.WithCancel(ctx)
	w := &Writer{
		cancelUpload: cancel,
		pipeWriter:   pw,
		writeDone:    make(chan error, 1),
	}
	go func() {
		defer close(w.writeDone)
		defer cancel()
		_, uploadErr := client.UploadStream(uploadCtx, pr, nil)
		if uploadErr != nil {
			w.mu.Lock()
			w.uploadErr = uploadErr
			w.mu.Unlock()
			_ = pr.CloseWithError(uploadErr)
		}
		w.writeDone <- uploadErr
	}()
	return w, nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes p to the blob upload stream and aborts a blocked upload on cancellation.
func (w *Writer) WriteContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	w.mu.Lock()
	closed := w.closed
	uploadErr := w.uploadErr
	w.mu.Unlock()
	if closed {
		return 0, fmt.Errorf("writer is closed")
	}
	if uploadErr != nil {
		return 0, uploadErr
	}

	var stop func() bool
	var canceled chan struct{}
	if ctx.Done() != nil {
		canceled = make(chan struct{})
		stop = context.AfterFunc(ctx, func() {
			// The SDK may be waiting for a network response instead of reading the pipe.
			w.cancelUpload()
			_ = w.pipeWriter.CloseWithError(ctx.Err())
			close(canceled)
		})
	}
	n, err := w.pipeWriter.Write(p)
	if stop != nil && !stop() {
		// A subsequent Close must not signal EOF before the callback closes the pipe.
		<-canceled
		return n, errors.Join(ctx.Err(), err)
	}
	if err != nil {
		w.mu.Lock()
		if w.uploadErr != nil {
			err = w.uploadErr
		}
		w.mu.Unlock()
		return n, err
	}
	return n, nil
}

// Close commits the upload and waits for completion. Repeated calls return the first result.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()

		var pipeErr error
		if w.pipeWriter != nil {
			pipeErr = w.pipeWriter.Close()
		}
		var uploadErr error
		if w.writeDone != nil {
			if err := <-w.writeDone; err != nil {
				uploadErr = fmt.Errorf("azure blob upload: %w", err)
			}
		}
		w.closeErr = errors.Join(pipeErr, uploadErr)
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
