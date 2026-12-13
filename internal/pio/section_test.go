package pio

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSectionReader(t *testing.T) {
	data := []byte("0123456789abcdef")
	r := bytes.NewReader(data)

	t.Run("constructor validation", func(t *testing.T) {
		var nilCtx context.Context
		_, err := NewSectionReader(nilCtx, r, 0, 4)
		require.ErrorContains(t, err, "context is nil")

		_, err = NewSectionReader(context.Background(), nil, 0, 4)
		require.ErrorContains(t, err, "reader is nil")

		_, err = NewSectionReader(context.Background(), r, -1, 4)
		require.ErrorContains(t, err, "negative offset")

		_, err = NewSectionReader(context.Background(), r, 0, -1)
		require.ErrorContains(t, err, "negative section size")
	})

	t.Run("bounded read and seek", func(t *testing.T) {
		sr, err := NewSectionReader(context.Background(), r, 4, 6) // "456789"
		require.NoError(t, err)

		buf := make([]byte, 4)
		n, err := sr.Read(buf)
		require.NoError(t, err)
		require.Equal(t, 4, n)
		require.Equal(t, "4567", string(buf))

		n, err = sr.Read(buf)
		require.NoError(t, err)
		require.Equal(t, 2, n)
		require.Equal(t, "89", string(buf[:n]))

		n, err = sr.Read(buf)
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 0, n)

		pos, err := sr.Seek(1, io.SeekStart)
		require.NoError(t, err)
		require.Equal(t, int64(1), pos)

		pos, err = sr.Seek(2, io.SeekCurrent)
		require.NoError(t, err)
		require.Equal(t, int64(3), pos)

		pos, err = sr.Seek(-1, io.SeekEnd)
		require.NoError(t, err)
		require.Equal(t, int64(5), pos)

		b := make([]byte, 1)
		n, err = sr.Read(b)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, "9", string(b))

		_, err = sr.Seek(-1, io.SeekStart)
		require.ErrorContains(t, err, "seek before section start")

		_, err = sr.Seek(0, 99)
		require.ErrorContains(t, err, "invalid whence")
	})

	t.Run("context updates and cancellation", func(t *testing.T) {
		sr, err := NewSectionReader(context.Background(), r, 0, 4)
		require.NoError(t, err)

		var nilCtx context.Context
		require.ErrorContains(t, sr.SetContext(nilCtx), "context is nil")

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		require.NoError(t, sr.SetContext(canceled))

		_, err = sr.Read(make([]byte, 2))
		require.ErrorIs(t, err, context.Canceled)

		_, err = sr.Seek(0, io.SeekStart)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestNewThriftReader(t *testing.T) {
	data := []byte("0123456789")
	r := bytes.NewReader(data)

	_, err := NewThriftReader(context.Background(), nil, 0, 4)
	require.ErrorContains(t, err, "reader is nil")

	tr, err := NewThriftReader(context.Background(), r, 2, 5)
	require.NoError(t, err)

	got := make([]byte, 5)
	n, err := io.ReadFull(tr, got)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, "23456", string(got))
}
