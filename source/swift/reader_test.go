package swiftsource

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ncw/swift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
)

type fakeSwiftServer struct {
	mu           sync.Mutex
	payload      []byte
	etag         string
	responseETag string
	badRange     bool
	headStatus   int
	getStatus    int
	truncateBody bool
	block        chan struct{}
	entered      chan struct{}
}

func (fs *fakeSwiftServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/auth" {
		w.Header().Set("X-Storage-Url", "http://"+r.Host+"/v1/acc")
		w.Header().Set("X-Auth-Token", "token")
		w.WriteHeader(http.StatusOK)
		return
	}
	switch r.Method {
	case http.MethodHead:
		fs.handleHead(w)
	case http.MethodGet:
		fs.handleGet(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (fs *fakeSwiftServer) handleHead(w http.ResponseWriter) {
	fs.mu.Lock()
	payloadLen := len(fs.payload)
	etag := fs.etag
	headStatus := fs.headStatus
	fs.mu.Unlock()

	if headStatus != 0 {
		w.WriteHeader(headStatus)
		return
	}
	if etag != "" {
		w.Header().Set("Etag", etag)
	}
	w.Header().Set("Content-Length", strconv.Itoa(payloadLen))
	w.WriteHeader(http.StatusOK)
}

func (fs *fakeSwiftServer) handleGet(w http.ResponseWriter, r *http.Request) {
	fs.mu.Lock()
	payload := fs.payload
	etag := fs.etag
	respETag := fs.responseETag
	badRange := fs.badRange
	getStatus := fs.getStatus
	truncateBody := fs.truncateBody
	block := fs.block
	entered := fs.entered
	fs.mu.Unlock()

	if getStatus != 0 {
		w.WriteHeader(getStatus)
		return
	}
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if block != nil {
		<-block
	}
	if ifMatch := strings.Trim(r.Header.Get("If-Match"), "\""); ifMatch != "" && ifMatch != etag {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	rng := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
	parts := strings.Split(rng, "-")
	start, err1 := strconv.ParseInt(parts[0], 10, 64)
	end, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil || start < 0 || end >= int64(len(payload)) || start > end {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	chunk := payload[start : end+1]
	w.Header().Set("Etag", respETag)
	if badRange {
		w.Header().Set("Content-Range", "bytes 0-0/999")
	} else {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
	w.WriteHeader(http.StatusPartialContent)
	if truncateBody && len(chunk) > 1 {
		_, _ = w.Write(chunk[:1])
		return
	}
	_, _ = w.Write(chunk)
}

func startFakeSwift(t *testing.T, payload []byte) (*fakeSwiftServer, *swift.Connection) {
	t.Helper()
	fs := &fakeSwiftServer{
		payload:      payload,
		etag:         "etag123",
		responseETag: "etag123",
	}
	server := httptest.NewServer(fs)
	t.Cleanup(server.Close)

	conn := &swift.Connection{
		UserName:    "test",
		ApiKey:      "test",
		AuthUrl:     server.URL + "/auth",
		AuthVersion: 1,
		Transport:   server.Client().Transport,
	}
	require.NoError(t, conn.Authenticate())
	return fs, conn
}

func TestReader(t *testing.T) {
	ctx := context.Background()
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	fs, conn := startFakeSwift(t, payload)

	var nilCtx context.Context
	_, err := NewReader(nilCtx, conn, "c", "p")
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewReader(canceled, conn, "c", "p")
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewReader(ctx, nil, "c", "p")
	require.ErrorContains(t, err, "connection is nil")
	_, err = NewReader(ctx, conn, "", "p")
	require.ErrorContains(t, err, "container is empty")
	_, err = NewReader(ctx, conn, "c", "")
	require.ErrorContains(t, err, "path is empty")
	_, err = NewReader(ctx, conn, "c", "p", WithStreamLimit(0))
	require.ErrorContains(t, err, "stream limit must be positive")

	// Missing ETag rejected on open.
	fs.mu.Lock()
	fs.etag = ""
	fs.mu.Unlock()
	_, err = NewReader(ctx, conn, "c", "p")
	require.ErrorContains(t, err, "ETag is missing")
	fs.mu.Lock()
	fs.etag = "etag123"
	fs.mu.Unlock()

	r, err := NewReader(ctx, conn, "c", "p", WithStreamLimit(4))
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

	// Concurrent reads.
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

	// Invalid Content-Range rejected.
	fs.mu.Lock()
	fs.badRange = true
	fs.mu.Unlock()
	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "invalid Swift Content-Range")
	fs.mu.Lock()
	fs.badRange = false
	fs.responseETag = "different"
	fs.mu.Unlock()
	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "swift object changed")

	// Precondition failed (412) rejected.
	fs.mu.Lock()
	fs.etag = "new-etag"
	fs.responseETag = "new-etag"
	fs.mu.Unlock()
	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "swift object changed")

	// Server error on GET and HEAD, plus truncated body.
	fs.mu.Lock()
	fs.etag = "etag123"
	fs.responseETag = "etag123"
	fs.getStatus = http.StatusInternalServerError
	fs.mu.Unlock()
	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "swift object open")

	fs.mu.Lock()
	fs.getStatus = 0
	fs.truncateBody = true
	fs.mu.Unlock()
	_, err = r.ReadAt(make([]byte, 4), 0)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	fs.mu.Lock()
	fs.headStatus = http.StatusNotFound
	fs.mu.Unlock()
	_, err = NewReader(ctx, conn, "c", "missing")
	require.ErrorContains(t, err, "swift object metadata")

	// validContentRange edge cases.
	require.False(t, validContentRange("", 0, 3, 10))
	require.False(t, validContentRange("bytes 0-3", 0, 3, 10))
	require.False(t, validContentRange("bytes 0/10", 0, 3, 10))
	require.False(t, validContentRange("bytes a-b/10", 0, 3, 10))
	require.True(t, validContentRange("bytes 0-3/10", 0, 3, 10))
}

func TestReaderCancellableStreamLimit(t *testing.T) {
	fs, conn := startFakeSwift(t, []byte("0123456789"))
	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	fs.mu.Lock()
	fs.block = block
	fs.entered = entered
	fs.mu.Unlock()

	r, err := NewReader(context.Background(), conn, "c", "p", WithStreamLimit(1))
	require.NoError(t, err)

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

func TestReaderParquetRoundTrip(t *testing.T) {
	ctx := context.Background()
	var data bytes.Buffer
	metadata := []string{"name=a, type=INT64", "name=b, type=INT64"}
	pw, err := parquet.NewCSVWriter(ctx, metadata, &data, parquet.WithNP(1))
	require.NoError(t, err)
	for i := range int64(30) {
		require.NoError(t, pw.Write(ctx, []any{i, i * 10}))
	}
	require.NoError(t, pw.Close())

	_, conn := startFakeSwift(t, data.Bytes())
	r, err := NewReader(ctx, conn, "c", "data.parquet", WithStreamLimit(2))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()

	// WithNP reads both columns at once, each through its own stream.
	type pair struct {
		A int64 `parquet:"name=a, type=INT64"`
		B int64 `parquet:"name=b, type=INT64"`
	}
	pr, err := parquet.NewReader[pair](ctx, r, r.Size(), parquet.WithNP(2))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.Close()) }()

	rows := make([]pair, 30)
	n, err := pr.Read(ctx, rows)
	require.NoError(t, err)
	require.EqualValues(t, 30, n)
	require.Equal(t, pair{29, 290}, rows[29])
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
