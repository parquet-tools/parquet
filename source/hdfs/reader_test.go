package hdfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
)

type fakeFileInfo struct {
	name  string
	size  int64
	isDir bool
}

func (f fakeFileInfo) Name() string       { return f.name }
func (f fakeFileInfo) Size() int64        { return f.size }
func (f fakeFileInfo) Mode() fs.FileMode  { return 0 }
func (f fakeFileInfo) ModTime() time.Time { return time.Time{} }
func (f fakeFileInfo) IsDir() bool        { return f.isDir }
func (f fakeFileInfo) Sys() any           { return nil }

type fakeHdfsFileReader struct {
	r        *bytes.Reader
	seeks    *atomic.Int64
	seekErr  error
	readErr  error
	closeErr error
	block    chan struct{}
	entered  chan struct{}
	closed   atomic.Bool
}

func (f *fakeHdfsFileReader) Read(p []byte) (int, error) {
	if f.entered != nil {
		select {
		case f.entered <- struct{}{}:
		default:
		}
	}
	if f.block != nil {
		<-f.block
	}
	if f.readErr != nil {
		return 0, f.readErr
	}
	return f.r.Read(p)
}

func (f *fakeHdfsFileReader) Seek(offset int64, whence int) (int64, error) {
	if f.seeks != nil {
		f.seeks.Add(1)
	}
	if f.seekErr != nil {
		return 0, f.seekErr
	}
	return f.r.Seek(offset, whence)
}

func (f *fakeHdfsFileReader) Close() error {
	f.closed.Store(true)
	return f.closeErr
}

type fakeHdfsClient struct {
	files          map[string][]byte
	dirs           map[string]bool
	statErr        error
	openErr        error
	seekErr        error
	readErr        error
	fileCloseErr   error
	clientCloseErr error
	opens          atomic.Int64
	seeks          atomic.Int64
	closed         atomic.Bool
	block          chan struct{}
	entered        chan struct{}
}

func (c *fakeHdfsClient) Stat(name string) (os.FileInfo, error) {
	if c.statErr != nil {
		return nil, c.statErr
	}
	if c.dirs[name] {
		return fakeFileInfo{name: name, isDir: true}, nil
	}
	data, ok := c.files[name]
	if !ok {
		return nil, os.ErrNotExist
	}
	return fakeFileInfo{name: name, size: int64(len(data))}, nil
}

func (c *fakeHdfsClient) Open(name string) (hdfsFileReaderIface, error) {
	c.opens.Add(1)
	if c.openErr != nil {
		return nil, c.openErr
	}
	return &fakeHdfsFileReader{
		r:        bytes.NewReader(c.files[name]),
		seeks:    &c.seeks,
		seekErr:  c.seekErr,
		readErr:  c.readErr,
		closeErr: c.fileCloseErr,
		block:    c.block,
		entered:  c.entered,
	}, nil
}

func (c *fakeHdfsClient) Create(string) (hdfsFileWriterIface, error) {
	return nil, errors.New("not implemented")
}

func (c *fakeHdfsClient) Close() error {
	c.closed.Store(true)
	return c.clientCloseErr
}

func TestReaderAndPool(t *testing.T) {
	ctx := context.Background()
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	client := &fakeHdfsClient{
		files: map[string][]byte{"/data.parquet": payload},
		dirs:  map[string]bool{"/dir": true},
	}

	var nilCtx context.Context
	_, err := NewReader(nilCtx, nil, "/data.parquet", withClientIface(client))
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewReader(canceled, nil, "/data.parquet", withClientIface(client))
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewReader(ctx, nil, "", withClientIface(client))
	require.ErrorContains(t, err, "path is empty")
	_, err = NewReader(ctx, nil, "/data.parquet", WithClient(nil))
	require.ErrorContains(t, err, "client is nil")
	_, err = NewReader(ctx, nil, "/data.parquet", withClientIface(client), WithStreamLimit(0))
	require.ErrorContains(t, err, "stream limit must be positive")
	_, err = NewReader(ctx, nil, "/missing", withClientIface(client))
	require.ErrorContains(t, err, "stat hdfs file")

	// Directory read returns PathError.
	dirR, err := NewReader(ctx, nil, "/dir", withClientIface(client))
	require.NoError(t, err)
	_, err = dirR.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "is a directory")
	require.NoError(t, dirR.Close())

	// Sequential reads reuse the same stream at matching offset with zero seeks.
	r, err := NewReader(ctx, nil, "/data.parquet", withClientIface(client), WithStreamLimit(2))
	require.NoError(t, err)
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

	b1 := make([]byte, 10)
	n, err = r.ReadAt(b1, 0)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, payload[:10], b1)

	b2 := make([]byte, 10)
	n, err = r.ReadAt(b2, 10)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, payload[10:20], b2)
	require.Equal(t, int64(1), client.opens.Load(), "sequential reads should reuse one stream")
	require.Equal(t, int64(0), client.seeks.Load(), "matching offset should avoid seeks")

	tail := make([]byte, 10)
	n, err = r.ReadAt(tail, r.Size()-4)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 4, n)
	require.Equal(t, payload[len(payload)-4:], tail[:n])

	require.ErrorContains(t, r.CloseContext(nilCtx), "context is nil")
	require.NoError(t, r.CloseContext(ctx))
	require.NoError(t, r.Close()) // idempotent
	require.False(t, client.closed.Load(), "caller-owned client must stay open")

	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorIs(t, err, os.ErrClosed)
}

func TestReaderCancellablePoolWait(t *testing.T) {
	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	client := &fakeHdfsClient{
		files:   map[string][]byte{"/f": []byte("0123456789")},
		block:   block,
		entered: entered,
	}
	r, err := NewReader(context.Background(), nil, "/f", withClientIface(client), WithStreamLimit(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = r.ReadAt(make([]byte, 4), 0)
	}()
	<-entered

	waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err = r.ReadAtContext(waitCtx, make([]byte, 4), 4)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	close(block)
	wg.Wait()
}

func TestReaderPoolErrorAndClosePaths(t *testing.T) {
	ctx := context.Background()

	// Default client creation fails without valid addresses.
	_, err := NewReader(ctx, nil, "/f", WithUser("u"))
	require.ErrorContains(t, err, "new hdfs client")

	// Open error releases pool slot cleanly.
	openErrClient := &fakeHdfsClient{
		files:   map[string][]byte{"/f": []byte("0123456789")},
		openErr: errors.New("open failed"),
	}
	rOpenErr, err := NewReader(ctx, nil, "/f", withClientIface(openErrClient), WithStreamLimit(1))
	require.NoError(t, err)
	_, err = rOpenErr.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "open failed")
	require.NoError(t, rOpenErr.Close())

	// Seek error and read error discard stream and report close errors too.
	seekErrClient := &fakeHdfsClient{
		files:        map[string][]byte{"/f": []byte("0123456789")},
		seekErr:      errors.New("seek failed"),
		fileCloseErr: errors.New("close stream failed"),
	}
	rSeekErr, err := NewReader(ctx, nil, "/f", withClientIface(seekErrClient), WithStreamLimit(1))
	require.NoError(t, err)
	_, err = rSeekErr.ReadAt(make([]byte, 4), 2)
	require.ErrorContains(t, err, "seek failed")
	require.ErrorContains(t, err, "close stream failed")
	require.NoError(t, rSeekErr.Close())

	readErrClient := &fakeHdfsClient{
		files:   map[string][]byte{"/f": []byte("0123456789")},
		readErr: errors.New("read failed"),
	}
	rReadErr, err := NewReader(ctx, nil, "/f", withClientIface(readErrClient), WithStreamLimit(1))
	require.NoError(t, err)
	_, err = rReadErr.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "read failed")
	require.NoError(t, rReadErr.Close())

	// Close while a handle is checked out exercises put-after-close, idle close error, and owned client close error.
	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	closeClient := &fakeHdfsClient{
		files:          map[string][]byte{"/f": []byte("0123456789")},
		block:          block,
		entered:        entered,
		fileCloseErr:   errors.New("idle close err"),
		clientCloseErr: errors.New("client close err"),
	}
	pool := newStreamPool(closeClient, true, "/f", 2)
	h1, err := pool.acquire(ctx, 0)
	require.NoError(t, err)
	pool.put(h1) // idle stream
	h2, err := pool.acquire(ctx, 0)
	require.NoError(t, err)
	h3, err := pool.acquire(ctx, 4)
	require.NoError(t, err)
	pool.put(h3) // back to idle; h2 still checked out

	closeErr := pool.close()
	require.ErrorContains(t, closeErr, "idle close err")
	require.ErrorContains(t, closeErr, "client close err")
	require.NoError(t, pool.close()) // idempotent
	pool.put(h2)                     // returned after close
}

func TestReaderParquetRoundTrip(t *testing.T) {
	ctx := context.Background()
	var data bytes.Buffer
	metadata := []string{"name=a, type=INT64", "name=b, type=INT64", "name=c, type=INT64"}
	pw, err := parquet.NewCSVWriter(ctx, metadata, &data, parquet.WithNP(1))
	require.NoError(t, err)
	for i := range int64(50) {
		require.NoError(t, pw.Write(ctx, []any{i, i * 2, i * 3}))
	}
	require.NoError(t, pw.Close())

	client := &fakeHdfsClient{files: map[string][]byte{"/wide.parquet": data.Bytes()}}
	r, err := NewReader(ctx, nil, "/wide.parquet", withClientIface(client), WithStreamLimit(2))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()

	// WithNP reads the three columns at once, each through its own stream.
	type wide struct {
		A int64 `parquet:"name=a, type=INT64"`
		B int64 `parquet:"name=b, type=INT64"`
		C int64 `parquet:"name=c, type=INT64"`
	}
	pr, err := parquet.NewReader[wide](ctx, r, r.Size(), parquet.WithNP(4))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.Close()) }()

	rows := make([]wide, 50)
	n, err := pr.Read(ctx, rows)
	require.NoError(t, err)
	require.EqualValues(t, 50, n)
	require.Equal(t, wide{49, 49 * 2, 49 * 3}, rows[49])
}
