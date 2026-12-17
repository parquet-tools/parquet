package gocloud

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"gocloud.dev/blob/memblob"
)

func TestReader(t *testing.T) {
	ctx := context.Background()
	b := memblob.OpenBucket(nil)
	defer func() { require.NoError(t, b.Close()) }()

	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	require.NoError(t, b.WriteAll(ctx, "test.parquet", payload, nil))

	var nilCtx context.Context
	_, err := NewReader(nilCtx, b, "test.parquet")
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewReader(canceled, b, "test.parquet")
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewReader(ctx, nil, "test.parquet")
	require.ErrorContains(t, err, "bucket is nil")

	_, err = NewReader(ctx, b, "")
	require.ErrorContains(t, err, "key is empty")

	_, err = NewReader(ctx, b, "missing.parquet")
	require.ErrorContains(t, err, "get attributes")

	r, err := NewReader(ctx, b, "test.parquet")
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	require.Equal(t, int64(len(payload)), r.Size())

	_, err = r.ReadAtContext(nilCtx, make([]byte, 4), 0)
	require.ErrorContains(t, err, "context is nil")
	_, err = r.ReadAtContext(canceled, make([]byte, 4), 0)
	require.ErrorIs(t, err, context.Canceled)
	_, err = r.ReadAt(make([]byte, 4), -1)
	require.ErrorContains(t, err, "negative offset")

	n, err := r.ReadAt(nil, 0)
	require.NoError(t, err)
	require.Zero(t, n)

	n, err = r.ReadAt(make([]byte, 4), r.Size())
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, n)

	buf := make([]byte, 10)
	n, err = r.ReadAt(buf, 5)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, payload[5:15], buf)

	tail := make([]byte, 10)
	n, err = r.ReadAt(tail, r.Size()-4)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 4, n)
	require.Equal(t, payload[len(payload)-4:], tail[:n])

	// Concurrent reads on a single Reader.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(off int64) {
			defer wg.Done()
			got := make([]byte, 4)
			gotN, readErr := r.ReadAtContext(ctx, got, off)
			require.NoError(t, readErr)
			require.Equal(t, 4, gotN)
			require.Equal(t, payload[off:off+4], got)
		}(int64(i * 3))
	}
	wg.Wait()

	// Shrunk blob triggers io.ErrUnexpectedEOF; deleted blob triggers NewRangeReader error.
	require.NoError(t, b.WriteAll(ctx, "test.parquet", []byte("ab"), nil))
	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	require.NoError(t, b.Delete(ctx, "test.parquet"))
	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "open range reader")
}

func TestReaderCloseContext(t *testing.T) {
	r := new(Reader)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, r.CloseContext(ctx), context.Canceled)
	require.NoError(t, r.CloseContext(t.Context()))
	var missing context.Context
	require.Error(t, r.CloseContext(missing))
}
