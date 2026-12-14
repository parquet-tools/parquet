package hdfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.ReaderAt             = (*Reader)(nil)
	_ parquet.ReaderAtContext = (*Reader)(nil)
	_ io.Closer               = (*Reader)(nil)
	_ parquet.CloserContext   = (*Reader)(nil)
)

// Reader provides concurrent positional reads over an HDFS file using a bounded stream pool.
type Reader struct {
	pool  *streamPool
	path  string
	size  int64
	isDir bool

	closeOnce sync.Once
	closeErr  error
}

// NewReader opens an HDFS Reader for path using ctx and optional configuration.
func NewReader(ctx context.Context, hosts []string, path string, opts ...Option) (*Reader, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == "" {
		return nil, fmt.Errorf("path is empty")
	}
	client, ownedClient, cfg, err := resolveClient(hosts, opts)
	if err != nil {
		return nil, err
	}
	info, err := client.Stat(path)
	if err != nil {
		if ownedClient {
			err = errors.Join(err, client.Close())
		}
		return nil, fmt.Errorf("stat hdfs file %q: %w", path, err)
	}
	return &Reader{
		pool:  newStreamPool(client, ownedClient, path, cfg.streamLimit),
		path:  path,
		size:  info.Size(),
		isDir: info.IsDir(),
	}, nil
}

// Size returns the HDFS file's byte length from Stat.
func (r *Reader) Size() int64 {
	return r.size
}

// ReadAt implements io.ReaderAt using context.Background().
func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext reads len(p) bytes starting at off from HDFS using a pooled stream.
func (r *Reader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r.isDir {
		return 0, &os.PathError{Op: "read", Path: r.path, Err: errors.New("is a directory")}
	}
	if off >= r.size {
		return 0, io.EOF
	}

	h, err := r.pool.acquire(ctx, off)
	if err != nil {
		return 0, err
	}
	// Even a seek to the current offset can disconnect the upstream block reader.
	if h.offset != off {
		if _, err := h.file.Seek(off, io.SeekStart); err != nil {
			return 0, errors.Join(err, r.pool.discard(h))
		}
		h.offset = off
	}

	want := p
	pastEnd := false
	if rem := r.size - off; int64(len(want)) > rem {
		want = want[:rem]
		pastEnd = true
	}
	n, err := io.ReadFull(h.file, want)
	h.offset += int64(n)
	if (pastEnd && err == nil) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.EOF
	}
	if err != nil || h.offset >= r.size {
		if closeErr := r.pool.discard(h); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	} else {
		r.pool.put(h)
	}
	return n, err
}

// Close closes all pooled streams and an internally created HDFS client.
func (r *Reader) Close() error {
	r.closeOnce.Do(func() {
		r.closeErr = r.pool.close()
	})
	return r.closeErr
}

// CloseContext closes the reader and reports both ctx.Err() and any close error.
func (r *Reader) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), r.Close())
}
