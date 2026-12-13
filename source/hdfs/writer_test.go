package hdfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

type fakeHdfsFileWriter struct {
	buf      bytes.Buffer
	writeErr error
	closeErr error
	closed   bool
}

func (f *fakeHdfsFileWriter) Write(b []byte) (int, error) {
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	return f.buf.Write(b)
}

func (f *fakeHdfsFileWriter) Close() error {
	f.closed = true
	return f.closeErr
}

type fakeWriteClient struct {
	fw        *fakeHdfsFileWriter
	createErr error
	closeErr  error
	closed    bool
}

func (c *fakeWriteClient) Stat(string) (os.FileInfo, error)         { return nil, os.ErrNotExist }
func (c *fakeWriteClient) Open(string) (hdfsFileReaderIface, error) { return nil, os.ErrNotExist }
func (c *fakeWriteClient) Create(string) (hdfsFileWriterIface, error) {
	if c.createErr != nil {
		return nil, c.createErr
	}
	return c.fw, nil
}

func (c *fakeWriteClient) Close() error {
	c.closed = true
	return c.closeErr
}

func TestWriter(t *testing.T) {
	ctx := context.Background()
	fw := &fakeHdfsFileWriter{}
	client := &fakeWriteClient{fw: fw}

	var nilCtx context.Context
	_, err := NewWriter(nilCtx, nil, "/out.parquet", withClientIface(client))
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewWriter(canceled, nil, "/out.parquet", withClientIface(client))
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewWriter(ctx, nil, "", withClientIface(client))
	require.ErrorContains(t, err, "path is empty")
	_, err = NewWriter(ctx, nil, "/out.parquet", WithClient(nil))
	require.ErrorContains(t, err, "client is nil")

	failClient := &fakeWriteClient{createErr: errors.New("denied")}
	_, err = NewWriter(ctx, nil, "/out.parquet", withClientIface(failClient))
	require.ErrorContains(t, err, "create hdfs file")

	w, err := NewWriter(ctx, nil, "/out.parquet", withClientIface(client), WithUser("alice"))
	require.NoError(t, err)

	_, err = w.WriteContext(nilCtx, []byte("a"))
	require.ErrorContains(t, err, "context is nil")
	_, err = w.WriteContext(canceled, []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	n, err := w.Write([]byte("hello "))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	n, err = w.WriteContext(ctx, []byte("hdfs"))
	require.NoError(t, err)
	require.Equal(t, 4, n)

	require.ErrorContains(t, w.CloseContext(nilCtx), "context is nil")
	require.NoError(t, w.CloseContext(ctx))
	require.NoError(t, w.Close()) // idempotent
	require.True(t, fw.closed)
	require.False(t, client.closed, "caller-owned client must stay open")
	require.Equal(t, "hello hdfs", fw.buf.String())

	_, err = w.Write([]byte("after"))
	require.ErrorContains(t, err, "writer is closed")

	// Owned client closes on Close even when file close returns an error.
	errFW := &fakeHdfsFileWriter{closeErr: errors.New("flush failed")}
	ownedClient := &fakeWriteClient{fw: errFW, closeErr: errors.New("client close failed")}
	ownedW := &Writer{client: ownedClient, ownedClient: true, fileWriter: errFW}
	err = ownedW.Close()
	require.ErrorContains(t, err, "flush failed")
	require.ErrorContains(t, err, "client close failed")
	require.True(t, ownedClient.closed)
}
