package gcs

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

func startReaderEmulator(t *testing.T, payload []byte) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/storage/v1/b/test-bucket/o/file":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"bucket":"test-bucket","name":"file","size":"%d"}`, len(payload))
		case "/storage/v1/b/test-bucket/o/short":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"bucket":"test-bucket","name":"short","size":"%d"}`, len(payload))
		case "/test-bucket/short":
			w.Header().Set("Content-Range", "bytes 0-1/2")
			w.Header().Set("Content-Length", "2")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("ab"))
		case "/storage/v1/b/test-bucket/o/failget":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"bucket":"test-bucket","name":"failget","size":"%d"}`, len(payload))
		case "/test-bucket/failget":
			w.WriteHeader(http.StatusNotFound)
		case "/test-bucket/file":
			rng := r.Header.Get("Range")
			if rng == "" {
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				_, _ = w.Write(payload)
				return
			}
			spec := strings.TrimPrefix(rng, "bytes=")
			parts := strings.Split(spec, "-")
			start, err1 := strconv.ParseInt(parts[0], 10, 64)
			end, err2 := strconv.ParseInt(parts[1], 10, 64)
			if err1 != nil || err2 != nil || start < 0 || end >= int64(len(payload)) || start > end {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			chunk := payload[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(chunk)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("STORAGE_EMULATOR_HOST", server.URL)
	return server
}

func TestReader(t *testing.T) {
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	server := startReaderEmulator(t, payload)
	ctx := context.Background()

	var nilCtx context.Context
	_, err := NewReader(nilCtx, "test-bucket", "file")
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewReader(canceled, "test-bucket", "file")
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewReader(ctx, "", "file")
	require.ErrorContains(t, err, "bucket is empty")

	_, err = NewReader(ctx, "test-bucket", "")
	require.ErrorContains(t, err, "object name is empty")

	_, err = NewReader(ctx, "test-bucket", "file", WithClient(nil))
	require.ErrorContains(t, err, "client is nil")

	_, err = NewReader(ctx, "test-bucket", "missing")
	require.ErrorContains(t, err, "get GCS object attributes")

	// Owned client path (via STORAGE_EMULATOR_HOST).
	owned, err := NewReader(ctx, "test-bucket", "file", WithGeneration(1))
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), owned.Size())

	_, err = owned.ReadAtContext(nilCtx, make([]byte, 4), 0)
	require.ErrorContains(t, err, "context is nil")
	_, err = owned.ReadAtContext(canceled, make([]byte, 4), 0)
	require.ErrorIs(t, err, context.Canceled)
	_, err = owned.ReadAt(make([]byte, 4), -1)
	require.ErrorContains(t, err, "negative offset")

	n, err := owned.ReadAt(nil, 0)
	require.NoError(t, err)
	require.Zero(t, n)

	n, err = owned.ReadAt(make([]byte, 4), owned.Size())
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, n)

	buf := make([]byte, 10)
	n, err = owned.ReadAt(buf, 5)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, payload[5:15], buf)

	tail := make([]byte, 10)
	n, err = owned.ReadAt(tail, owned.Size()-4)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 4, n)
	require.Equal(t, payload[len(payload)-4:], tail[:n])

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(off int64) {
			defer wg.Done()
			got := make([]byte, 4)
			gotN, readErr := owned.ReadAtContext(ctx, got, off)
			require.NoError(t, readErr)
			require.Equal(t, 4, gotN)
			require.Equal(t, payload[off:off+4], got)
		}(int64(i * 3))
	}
	wg.Wait()

	require.ErrorContains(t, owned.CloseContext(nilCtx), "context is nil")
	require.NoError(t, owned.CloseContext(ctx))
	require.NoError(t, owned.Close()) // idempotent

	// Caller-owned client stays open after Reader.Close.
	client, err := storage.NewClient(ctx, option.WithEndpoint(server.URL+"/storage/v1/"), option.WithoutAuthentication())
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	r, err := NewReader(ctx, "test-bucket", "file", WithClient(client))
	require.NoError(t, err)
	require.NoError(t, r.Close())
	_, err = client.Bucket("test-bucket").Object("file").Attrs(ctx)
	require.NoError(t, err)

	// Truncated range read and failed range open.
	rShort, err := NewReader(ctx, "test-bucket", "short")
	require.NoError(t, err)
	defer func() { require.NoError(t, rShort.Close()) }()
	_, err = rShort.ReadAt(make([]byte, 4), 0)
	require.Error(t, err)

	rFail, err := NewReader(ctx, "test-bucket", "failget")
	require.NoError(t, err)
	defer func() { require.NoError(t, rFail.Close()) }()
	_, err = rFail.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "open GCS range reader")
}
