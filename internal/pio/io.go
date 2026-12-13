package pio

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet"
)

// ReadAt reads len(p) bytes from r at off using ctx.
func ReadAt(ctx context.Context, r io.ReaderAt, p []byte, off int64) (int, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if r == nil {
		return 0, fmt.Errorf("reader is nil")
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if rc, ok := r.(parquet.ReaderAtContext); ok {
		return rc.ReadAtContext(ctx, p, off)
	}
	return r.ReadAt(p, off)
}

// ReadFullAt reads exactly len(p) bytes from r starting at off using ctx.
func ReadFullAt(ctx context.Context, r io.ReaderAt, p []byte, off int64) (int, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if r == nil {
		return 0, fmt.Errorf("reader is nil")
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	var total int
	for total < len(p) {
		n, err := ReadAt(ctx, r, p[total:], off+int64(total))
		total += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				if total == len(p) {
					return total, nil
				}
				if total > 0 {
					return total, io.ErrUnexpectedEOF
				}
				return 0, io.EOF
			}
			return total, err
		}
		if n == 0 {
			return total, io.ErrNoProgress
		}
	}
	return total, nil
}

// Write writes p to w using ctx, preferring parquet.WriterContext when implemented.
func Write(ctx context.Context, w io.Writer, p []byte) (int, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if w == nil {
		return 0, fmt.Errorf("writer is nil")
	}
	if wc, ok := w.(parquet.WriterContext); ok {
		return wc.WriteContext(ctx, p)
	}
	return w.Write(p)
}

// Close closes c while detaching cancellation from ctx, reporting both ctx.Err() and any close error.
func Close(ctx context.Context, c io.Closer) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	if c == nil {
		return ctx.Err()
	}
	var closeErr error
	if cc, ok := c.(parquet.CloserContext); ok {
		closeErr = cc.CloseContext(context.WithoutCancel(ctx))
	} else {
		closeErr = c.Close()
	}
	return errors.Join(ctx.Err(), closeErr)
}

func contextError(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return ctx.Err()
}
