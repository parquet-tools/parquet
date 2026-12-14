package gocloud

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"gocloud.dev/blob/memblob"
)

func TestWriter(t *testing.T) {
	ctx := context.Background()
	b := memblob.OpenBucket(nil)
	defer func() { require.NoError(t, b.Close()) }()

	var nilCtx context.Context
	_, err := NewWriter(nilCtx, b, "out.parquet")
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewWriter(canceled, b, "out.parquet")
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewWriter(ctx, nil, "out.parquet")
	require.ErrorContains(t, err, "bucket is nil")

	_, err = NewWriter(ctx, b, "")
	require.ErrorContains(t, err, "key is empty")

	w, err := NewWriter(ctx, b, "out.parquet")
	require.NoError(t, err)

	_, err = w.WriteContext(nilCtx, []byte("a"))
	require.ErrorContains(t, err, "context is nil")
	_, err = w.WriteContext(canceled, []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	n, err := w.Write([]byte("hello "))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	n, err = w.WriteContext(ctx, []byte("world"))
	require.NoError(t, err)
	require.Equal(t, 5, n)

	require.ErrorContains(t, w.CloseContext(nilCtx), "context is nil")
	require.NoError(t, w.CloseContext(ctx))
	require.NoError(t, w.Close()) // idempotent

	_, err = w.Write([]byte("after"))
	require.ErrorContains(t, err, "writer is closed")

	got, err := b.ReadAll(ctx, "out.parquet")
	require.NoError(t, err)
	require.Equal(t, "hello world", string(got))
}
