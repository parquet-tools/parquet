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
	_ io.ReaderAt             = (*Reader)(nil)
	_ parquet.ReaderAtContext = (*Reader)(nil)
	_ io.Closer               = (*Reader)(nil)
)

// Reader performs stateless range reads against a GoCloud CDK blob object.
// It is safe for concurrent calls from multiple goroutines; the caller owns bucket.
type Reader struct {
	bucket *blob.Bucket
	key    string
	size   int64
}

// NewReader opens a Reader for key in b using ctx to fetch object attributes.
func NewReader(ctx context.Context, b *blob.Bucket, key string) (*Reader, error) {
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
	attrs, err := b.Attributes(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("get attributes for blob %q: %w", key, err)
	}
	return &Reader{
		bucket: b,
		key:    key,
		size:   attrs.Size,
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

// ReadAtContext reads len(p) bytes starting at off from the blob using ctx.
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

	rr, err := r.bucket.NewRangeReader(ctx, r.key, off, int64(len(want)), nil)
	if err != nil {
		return 0, fmt.Errorf("open range reader key=%q offset=%d len=%d: %w", r.key, off, len(want), err)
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

// Close is a no-op; the caller retains ownership of the underlying blob.Bucket.
func (r *Reader) Close() error {
	return nil
}

// CloseContext releases owned resources even when ctx has been canceled.
func (r *Reader) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), r.Close())
}
