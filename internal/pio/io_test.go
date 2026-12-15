package pio

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

type ctxKey string

type stubReaderAt struct {
	data       []byte
	maxChunk   int
	zeroRead   bool
	readErr    error
	lastOffset int64
}

func (s *stubReaderAt) ReadAt(p []byte, off int64) (int, error) {
	s.lastOffset = off
	if s.readErr != nil {
		return 0, s.readErr
	}
	if s.zeroRead {
		return 0, nil
	}
	if off >= int64(len(s.data)) {
		return 0, io.EOF
	}
	avail := s.data[off:]
	if s.maxChunk > 0 && len(avail) > s.maxChunk {
		avail = avail[:s.maxChunk]
	}
	n := copy(p, avail)
	if off+int64(n) >= int64(len(s.data)) {
		return n, io.EOF
	}
	return n, nil
}

type stubContextReaderAt struct {
	data    []byte
	seenCtx context.Context
}

func (s *stubContextReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return bytes.NewReader(s.data).ReadAt(p, off)
}

func (s *stubContextReaderAt) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	s.seenCtx = ctx
	return bytes.NewReader(s.data).ReadAt(p, off)
}

type stubContextWriter struct {
	buf     bytes.Buffer
	seenCtx context.Context
}

func (s *stubContextWriter) Write(p []byte) (int, error) {
	return s.buf.Write(p)
}

func (s *stubContextWriter) WriteContext(ctx context.Context, p []byte) (int, error) {
	s.seenCtx = ctx
	return s.buf.Write(p)
}

type stubCloser struct {
	closed bool
	err    error
}

func (s *stubCloser) Close() error {
	s.closed = true
	return s.err
}

type stubContextCloser struct {
	seenCtx context.Context
	closed  bool
	err     error
}

func (s *stubContextCloser) Close() error {
	s.closed = true
	return s.err
}

func (s *stubContextCloser) CloseContext(ctx context.Context) error {
	s.seenCtx = ctx
	s.closed = true
	return s.err
}

func TestReadAt(t *testing.T) {
	data := []byte("hello world")
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	t.Run("validation errors", func(t *testing.T) {
		var nilCtx context.Context
		_, err := ReadAt(nilCtx, bytes.NewReader(data), make([]byte, 2), 0)
		require.ErrorContains(t, err, "context is nil")

		_, err = ReadAt(canceledCtx, bytes.NewReader(data), make([]byte, 2), 0)
		require.ErrorIs(t, err, context.Canceled)

		_, err = ReadAt(context.Background(), nil, make([]byte, 2), 0)
		require.ErrorContains(t, err, "reader is nil")

		_, err = ReadAt(context.Background(), bytes.NewReader(data), make([]byte, 2), -1)
		require.ErrorContains(t, err, "negative offset")
	})

	t.Run("empty buffer", func(t *testing.T) {
		n, err := ReadAt(context.Background(), bytes.NewReader(data), nil, 0)
		require.NoError(t, err)
		require.Equal(t, 0, n)
	})

	t.Run("plain io.ReaderAt", func(t *testing.T) {
		buf := make([]byte, 5)
		n, err := ReadAt(context.Background(), bytes.NewReader(data), buf, 6)
		require.NoError(t, err)
		require.Equal(t, 5, n)
		require.Equal(t, "world", string(buf))
	})

	t.Run("ReaderAtContext preferred", func(t *testing.T) {
		ctx := context.WithValue(context.Background(), ctxKey("k"), "v")
		r := &stubContextReaderAt{data: data}
		buf := make([]byte, 5)
		n, err := ReadAt(ctx, r, buf, 0)
		require.NoError(t, err)
		require.Equal(t, 5, n)
		require.Equal(t, "hello", string(buf))
		require.Equal(t, "v", r.seenCtx.Value(ctxKey("k")))
	})
}

func TestReadFullAt(t *testing.T) {
	data := []byte("abcdefghij")
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	t.Run("validation errors", func(t *testing.T) {
		var nilCtx context.Context
		_, err := ReadFullAt(nilCtx, bytes.NewReader(data), make([]byte, 2), 0)
		require.ErrorContains(t, err, "context is nil")

		_, err = ReadFullAt(canceledCtx, bytes.NewReader(data), make([]byte, 2), 0)
		require.ErrorIs(t, err, context.Canceled)

		_, err = ReadFullAt(context.Background(), nil, make([]byte, 2), 0)
		require.ErrorContains(t, err, "reader is nil")

		_, err = ReadFullAt(context.Background(), bytes.NewReader(data), make([]byte, 2), -1)
		require.ErrorContains(t, err, "negative offset")
	})

	t.Run("chunked reads and exact EOF", func(t *testing.T) {
		r := &stubReaderAt{data: data, maxChunk: 3}
		buf := make([]byte, len(data))
		n, err := ReadFullAt(context.Background(), r, buf, 0)
		require.NoError(t, err)
		require.Equal(t, len(data), n)
		require.Equal(t, data, buf)
	})

	t.Run("partial and missing range", func(t *testing.T) {
		buf := make([]byte, 8)
		n, err := ReadFullAt(context.Background(), bytes.NewReader(data), buf, 6)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, 4, n)

		n, err = ReadFullAt(context.Background(), bytes.NewReader(data), buf, int64(len(data)))
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, 0, n)
	})

	t.Run("error and no progress", func(t *testing.T) {
		wantErr := errors.New("boom")
		_, err := ReadFullAt(context.Background(), &stubReaderAt{data: data, readErr: wantErr}, make([]byte, 4), 0)
		require.ErrorIs(t, err, wantErr)

		_, err = ReadFullAt(context.Background(), &stubReaderAt{data: data, zeroRead: true}, make([]byte, 4), 0)
		require.ErrorIs(t, err, io.ErrNoProgress)
	})
}

func TestWrite(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	var nilCtx context.Context
	_, err := Write(nilCtx, new(bytes.Buffer), []byte("a"))
	require.ErrorContains(t, err, "context is nil")

	_, err = Write(canceledCtx, new(bytes.Buffer), []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	_, err = Write(context.Background(), nil, []byte("a"))
	require.ErrorContains(t, err, "writer is nil")

	var buf bytes.Buffer
	n, err := Write(context.Background(), &buf, []byte("plain"))
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, "plain", buf.String())

	ctx := context.WithValue(context.Background(), ctxKey("k"), "v")
	cw := &stubContextWriter{}
	n, err = Write(ctx, cw, []byte("ctx"))
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, "ctx", cw.buf.String())
	require.Equal(t, "v", cw.seenCtx.Value(ctxKey("k")))
}

func TestClose(t *testing.T) {
	var nilCtx context.Context
	require.ErrorContains(t, Close(nilCtx, nil), "context is nil")
	require.NoError(t, Close(context.Background(), nil))

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey("k"), "v"))
	cancel()

	require.ErrorIs(t, Close(ctx, nil), context.Canceled)

	plain := &stubCloser{err: errors.New("close failed")}
	err := Close(ctx, plain)
	require.True(t, plain.closed)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, plain.err)

	ctxCloser := &stubContextCloser{}
	err = Close(ctx, ctxCloser)
	require.True(t, ctxCloser.closed)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, ctxCloser.seenCtx.Err())
	require.Equal(t, "v", ctxCloser.seenCtx.Value(ctxKey("k")))
}
