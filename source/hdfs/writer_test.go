package hdfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/colinmarc/hdfs/v2"

	"github.com/stretchr/testify/require"
)

type fakeHdfsFileWriter struct {
	buf           bytes.Buffer
	writeErr      error
	closeErr      error
	firstCloseErr error
	closeCalls    int
	closed        bool
}

func (f *fakeHdfsFileWriter) Write(b []byte) (int, error) {
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	return f.buf.Write(b)
}

func (f *fakeHdfsFileWriter) Close() error {
	f.closeCalls++
	f.closed = true
	if f.closeCalls == 1 && f.firstCloseErr != nil {
		return f.firstCloseErr
	}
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

func TestWriterCloseReplication(t *testing.T) {
	pending := &os.PathError{Op: "create", Path: "/out", Err: hdfs.ErrReplicating}
	for _, tc := range []struct {
		name         string
		timeout      time.Duration
		wantAttempts int
	}{
		{"bounded retries", 0, 6},
		{"deadline during backoff", time.Millisecond, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				file := &fakeHdfsFileWriter{closeErr: pending}
				client := &fakeWriteClient{fw: file}
				w := &Writer{fileWriter: file, client: client, ownedClient: true}
				var err error
				if tc.timeout > 0 {
					ctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
					defer cancel()
					err = w.CloseContext(ctx)
					require.ErrorIs(t, err, context.DeadlineExceeded)
				} else {
					err = w.Close()
				}
				require.ErrorIs(t, err, hdfs.ErrReplicating)
				require.Equal(t, tc.wantAttempts, file.closeCalls)
				require.False(t, client.closed)
				_, err = w.Write([]byte("late"))
				require.ErrorContains(t, err, "writer is closed")

				file.closeErr = nil
				require.NoError(t, w.Close())
				require.True(t, client.closed)
				require.NoError(t, w.Close())
				require.Equal(t, tc.wantAttempts+1, file.closeCalls)
			})
		})
	}
}

func TestWriterCloseReplicationCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		file := &fakeHdfsFileWriter{firstCloseErr: hdfs.ErrReplicating}
		client := &fakeWriteClient{fw: file}
		w := &Writer{fileWriter: file, client: client}
		start := time.Now()
		require.NoError(t, w.Close())
		require.Equal(t, 100*time.Millisecond, time.Since(start))
		require.Equal(t, 2, file.closeCalls)
		require.False(t, client.closed)
	})
}

func TestConcurrentCloseDuringReplication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		file := &fakeHdfsFileWriter{closeErr: hdfs.ErrReplicating}
		w := &Writer{fileWriter: file}
		start := time.Now()
		results := make(chan error, 2)
		go func() { results <- w.Close() }()
		synctest.Wait()
		go func() { results <- w.Close() }()
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		require.ErrorIs(t, w.CloseContext(ctx), context.DeadlineExceeded)
		require.Equal(t, time.Millisecond, time.Since(start))
		for range 2 {
			require.ErrorIs(t, <-results, hdfs.ErrReplicating)
		}
		require.Equal(t, 6, file.closeCalls)
		require.Equal(t, 3100*time.Millisecond, time.Since(start))
	})
}
