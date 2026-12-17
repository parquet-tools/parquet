// Package swiftsource provides OpenStack Swift Reader and Writer adapters.
package swiftsource

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/ncw/swift"

	"github.com/parquet-tools/parquet"
)

const defaultStreamLimit = 256

var (
	_ io.ReaderAt             = (*Reader)(nil)
	_ parquet.ReaderAtContext = (*Reader)(nil)
	_ io.Closer               = (*Reader)(nil)
)

// ReaderOption configures a Swift Reader.
type ReaderOption func(*readerOptions)

type readerOptions struct {
	streamLimit    int
	streamLimitSet bool
}

// WithStreamLimit bounds concurrent Swift object requests issued by Reader. Default is 256.
func WithStreamLimit(limit int32) ReaderOption {
	return func(o *readerOptions) {
		o.streamLimit = int(limit)
		o.streamLimitSet = true
	}
}

// Reader performs bounded, ETag-verified range reads against an OpenStack Swift object.
// It is safe for concurrent calls from multiple goroutines; the caller owns conn.
type Reader struct {
	conn      *swift.Connection
	container string
	path      string
	size      int64
	etag      string
	sem       chan struct{}
}

// NewReader probes container/path via Object metadata using ctx and returns a Swift Reader.
func NewReader(ctx context.Context, conn *swift.Connection, container, path string, opts ...ReaderOption) (*Reader, error) {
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

	cfg := readerOptions{streamLimit: defaultStreamLimit}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.streamLimitSet && cfg.streamLimit < 1 {
		return nil, fmt.Errorf("swift stream limit must be positive: %d", cfg.streamLimit)
	}

	info, _, err := conn.Object(container, path)
	if err != nil {
		return nil, fmt.Errorf("swift object metadata: %w", err)
	}
	etag := strings.Trim(info.Hash, "\"")
	if etag == "" {
		return nil, fmt.Errorf("swift object ETag is missing")
	}
	if info.Bytes < 0 {
		return nil, fmt.Errorf("swift object size is negative: %d", info.Bytes)
	}

	return &Reader{
		conn:      conn,
		container: container,
		path:      path,
		size:      info.Bytes,
		etag:      etag,
		sem:       make(chan struct{}, cfg.streamLimit),
	}, nil
}

// Size returns the Swift object's byte length.
func (r *Reader) Size() int64 {
	return r.size
}

// ReadAt implements io.ReaderAt using context.Background().
func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext reads len(p) bytes starting at off from Swift while honoring ctx during slot acquisition.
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

	select {
	case r.sem <- struct{}{}:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	defer func() { <-r.sem }()

	end := off + int64(len(want)) - 1
	headers := swift.Headers{
		"If-Match": fmt.Sprintf("%q", r.etag),
		"Range":    fmt.Sprintf("bytes=%d-%d", off, end),
	}
	file, responseHeaders, err := r.conn.ObjectOpen(r.container, r.path, false, headers)
	if err != nil {
		if file != nil {
			_ = file.Close()
		}
		var swiftErr *swift.Error
		if errors.As(err, &swiftErr) && swiftErr.StatusCode == http.StatusPreconditionFailed {
			return 0, fmt.Errorf("swift object changed while reading %q: %w", r.path, err)
		}
		return 0, fmt.Errorf("swift object open: %w", err)
	}
	if strings.Trim(responseHeaders["Etag"], "\"") != r.etag {
		_ = file.Close()
		return 0, fmt.Errorf("swift object changed while reading %q", r.path)
	}
	if !validContentRange(responseHeaders["Content-Range"], off, end, r.size) {
		_ = file.Close()
		return 0, fmt.Errorf("invalid Swift Content-Range %q: expected bytes %d-%d/%d", responseHeaders["Content-Range"], off, end, r.size)
	}

	n, readErr := io.ReadFull(file, want)
	closeErr := file.Close()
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

// Close is a no-op; the caller retains ownership of the underlying swift.Connection.
func (r *Reader) Close() error {
	return nil
}

func validContentRange(value string, wantStart, wantEnd, wantSize int64) bool {
	spec, ok := strings.CutPrefix(value, "bytes ")
	if !ok {
		return false
	}
	bounds, totalText, ok := strings.Cut(spec, "/")
	if !ok {
		return false
	}
	startText, endText, ok := strings.Cut(bounds, "-")
	if !ok {
		return false
	}
	start, startErr := strconv.ParseInt(startText, 10, 64)
	end, endErr := strconv.ParseInt(endText, 10, 64)
	total, totalErr := strconv.ParseInt(totalText, 10, 64)
	if startErr != nil || endErr != nil || totalErr != nil {
		return false
	}
	return start == wantStart && end == wantEnd && total == wantSize
}

// CloseContext releases owned resources even when ctx has been canceled.
func (r *Reader) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), r.Close())
}
