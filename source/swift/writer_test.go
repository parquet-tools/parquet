package swiftsource

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/ncw/swift"
	"github.com/stretchr/testify/require"
)

func TestWriter(t *testing.T) {
	var (
		mu       sync.Mutex
		uploaded []byte
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/auth" {
			w.Header().Set("X-Storage-Url", "http://"+r.Host+"/v1/acc")
			w.Header().Set("X-Auth-Token", "token")
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodPut {
			data, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			uploaded = append([]byte(nil), data...)
			mu.Unlock()
			w.Header().Set("Etag", "abc")
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	defer server.Close()

	conn := &swift.Connection{
		UserName:    "test",
		ApiKey:      "test",
		AuthUrl:     server.URL + "/auth",
		AuthVersion: 1,
		Transport:   server.Client().Transport,
	}
	require.NoError(t, conn.Authenticate())
	ctx := context.Background()

	var nilCtx context.Context
	_, err := NewWriter(nilCtx, conn, "c", "out.parquet")
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewWriter(canceled, conn, "c", "out.parquet")
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewWriter(ctx, nil, "c", "out.parquet")
	require.ErrorContains(t, err, "connection is nil")
	_, err = NewWriter(ctx, conn, "", "out.parquet")
	require.ErrorContains(t, err, "container is empty")
	_, err = NewWriter(ctx, conn, "c", "")
	require.ErrorContains(t, err, "path is empty")

	w, err := NewWriter(ctx, conn, "c", "out.parquet")
	require.NoError(t, err)

	_, err = w.WriteContext(nilCtx, []byte("a"))
	require.ErrorContains(t, err, "context is nil")
	_, err = w.WriteContext(canceled, []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	n, err := w.Write([]byte("hello "))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	n, err = w.WriteContext(ctx, []byte("swift"))
	require.NoError(t, err)
	require.Equal(t, 5, n)

	require.ErrorContains(t, w.CloseContext(nilCtx), "context is nil")
	require.NoError(t, w.CloseContext(ctx))
	require.NoError(t, w.Close()) // idempotent

	_, err = w.Write([]byte("after"))
	require.ErrorContains(t, err, "writer is closed")

	mu.Lock()
	require.Equal(t, []byte("hello swift"), uploaded)
	mu.Unlock()
}
