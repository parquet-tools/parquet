package pio

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/internal/perr"
)

const defaultThriftBufferSize = 4096

// SectionReader reads sequentially from a bounded section [base, limit) of an io.ReaderAt using ctx.
type SectionReader struct {
	ctx   context.Context
	r     io.ReaderAt
	base  int64
	off   int64
	limit int64
}

// NewSectionReader returns a SectionReader over [off, off+n) of r.
func NewSectionReader(ctx context.Context, r io.ReaderAt, off, n int64) (*SectionReader, error) {
	if ctx == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if r == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if off < 0 {
		return nil, fmt.Errorf("negative offset %d", off)
	}
	if n < 0 {
		return nil, fmt.Errorf("negative section size %d", n)
	}
	return &SectionReader{
		ctx:   ctx,
		r:     r,
		base:  off,
		off:   off,
		limit: off + n,
	}, nil
}

// SetContext updates the context used by subsequent Read and Seek calls.
func (s *SectionReader) SetContext(ctx context.Context) error {
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	s.ctx = ctx
	return nil
}

// Read implements io.Reader within the bounded section.
func (s *SectionReader) Read(p []byte) (int, error) {
	if err := contextError(s.ctx); err != nil {
		return 0, err
	}
	if s.off >= s.limit {
		return 0, io.EOF
	}
	if maxN := s.limit - s.off; int64(len(p)) > maxN {
		p = p[:maxN]
	}
	n, err := ReadAt(s.ctx, s.r, p, s.off)
	s.off += int64(n)
	if errors.Is(err, io.EOF) && n > 0 {
		return n, nil
	}
	return n, err
}

// Seek implements io.Seeker relative to the section bounds.
func (s *SectionReader) Seek(offset int64, whence int) (int64, error) {
	if err := contextError(s.ctx); err != nil {
		return 0, err
	}
	switch whence {
	case io.SeekStart:
		offset += s.base
	case io.SeekCurrent:
		offset += s.off
	case io.SeekEnd:
		offset += s.limit
	default:
		return 0, fmt.Errorf("invalid whence %d", whence)
	}
	if offset < s.base {
		return 0, fmt.Errorf("seek before section start: %d", offset-s.base)
	}
	s.off = offset
	return offset - s.base, nil
}

// NewThriftReader returns a buffered Thrift transport reading from [off, off+n) of r using ctx.
func NewThriftReader(ctx context.Context, r io.ReaderAt, off, n int64) (*thrift.TBufferedTransport, error) {
	sr, err := NewSectionReader(ctx, r, off, n)
	if err != nil {
		return nil, err
	}
	bufSize := defaultThriftBufferSize
	if n > 0 && n < int64(bufSize) {
		bufSize = int(n)
	}
	tr := thrift.NewStreamTransportR(sr)
	return thrift.NewTBufferedTransport(tr, bufSize), nil
}
