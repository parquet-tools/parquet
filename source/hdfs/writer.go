package hdfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/colinmarc/hdfs/v2"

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

	mu       sync.Mutex
	closeErr error

	// Protect the active retry sequence independently of potentially blocking HDFS I/O.
	closeMu sync.Mutex
	active  *closeAttempt
}

type closeAttempt struct {
	done chan struct{}
	err  error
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
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.fileWriter == nil {
		return 0, fmt.Errorf("writer is closed")
	}
	return w.fileWriter.Write(p)
}

// Close closes the HDFS file and retries while the namenode waits for replication.
func (w *Writer) Close() error {
	return w.CloseContext(context.Background())
}

// CloseContext attempts to close the file and lets ctx interrupt replication backoff.
func (w *Writer) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	w.closeMu.Lock()
	if active := w.active; active != nil {
		w.closeMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-active.done:
			return errors.Join(ctx.Err(), active.err)
		}
	}
	active := &closeAttempt{done: make(chan struct{})}
	w.active = active
	w.closeMu.Unlock()

	active.err = w.closeWithRetries(ctx)
	w.closeMu.Lock()
	close(active.done)
	w.active = nil
	w.closeMu.Unlock()
	return errors.Join(ctx.Err(), active.err)
}

func (w *Writer) closeWithRetries(ctx context.Context) error {
	const maxAttempts = 6
	delay := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		retry, err := w.closeFile()
		if !retry || attempt == maxAttempts {
			return err
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		if ctx.Err() != nil {
			return err
		}
		delay *= 2
	}
}

// closeFile makes one close attempt and keeps the file and client for a replication retry.
func (w *Writer) closeFile() (retry bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed && w.fileWriter == nil {
		return false, w.closeErr
	}
	w.closed = true
	if w.fileWriter != nil {
		if fileErr := w.fileWriter.Close(); fileErr != nil {
			err = fmt.Errorf("close HDFS file writer: %w", fileErr)
			if errors.Is(fileErr, hdfs.ErrReplicating) {
				return true, err
			}
		}
		w.fileWriter = nil
	}
	if w.ownedClient && w.client != nil {
		if clientErr := w.client.Close(); clientErr != nil {
			err = errors.Join(err, fmt.Errorf("close HDFS client: %w", clientErr))
		}
	}
	w.closeErr = err
	return false, err
}
