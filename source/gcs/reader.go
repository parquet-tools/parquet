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
	_ io.ReaderAt             = (*Reader)(nil)
	_ parquet.ReaderAtContext = (*Reader)(nil)
	_ io.Closer               = (*Reader)(nil)
	_ parquet.CloserContext   = (*Reader)(nil)
)

// Reader performs stateless range reads against a GCS object.
// It is safe for concurrent calls from multiple goroutines.
type Reader struct {
	client      *storage.Client
	ownedClient bool
	object      *storage.ObjectHandle
	size        int64

	closeOnce sync.Once
	closeErr  error
}

// NewReader opens a GCS Reader for bucket/name using ctx to probe object size.
func NewReader(ctx context.Context, bucket, name string, opts ...Option) (*Reader, error) {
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
	if cfg.generationSet && cfg.generation >= 0 {
		obj = obj.Generation(cfg.generation)
	}
	attrs, err := obj.Attrs(ctx)
	if err != nil {
		if ownedClient {
			err = errors.Join(err, client.Close())
		}
		return nil, fmt.Errorf("get GCS object attributes: %w", err)
	}

	return &Reader{
		client:      client,
		ownedClient: ownedClient,
		object:      obj,
		size:        attrs.Size,
	}, nil
}

// Size returns the object's byte length.
func (r *Reader) Size() int64 {
	return r.size
}

// ReadAt implements io.ReaderAt using context.Background().
func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext reads len(p) bytes starting at off from the GCS object using ctx.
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
	if off >= r.size {
		return 0, io.EOF
	}
	want := p
	pastEnd := false
	if rem := r.size - off; int64(len(want)) > rem {
		want = want[:rem]
		pastEnd = true
	}

	rr, err := r.object.NewRangeReader(ctx, off, int64(len(want)))
	if err != nil {
		return 0, fmt.Errorf("open GCS range reader at offset %d: %w", off, err)
	}
	n, readErr := io.ReadFull(rr, want)
	closeErr := rr.Close()
	if readErr != nil {
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return n, errors.Join(io.ErrUnexpectedEOF, closeErr)
		}
		return n, errors.Join(readErr, closeErr)
	}
	if closeErr != nil {
		return n, closeErr
	}
	if pastEnd {
		return n, io.EOF
	}
	return n, nil
}

// Close closes an internally created storage.Client; caller-supplied clients are left open.
func (r *Reader) Close() error {
	r.closeOnce.Do(func() {
		if r.ownedClient && r.client != nil {
			if err := r.client.Close(); err != nil {
				r.closeErr = fmt.Errorf("close GCS client: %w", err)
			}
		}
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
