package gcs

import (
	"context"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

func uploadedData(r *http.Request) (string, error) {
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return "", err
	}
	parts := multipart.NewReader(r.Body, params["boundary"])
	if _, err := parts.NextPart(); err != nil {
		return "", err
	}
	media, err := parts.NextPart()
	if err != nil {
		return "", err
	}
	data, err := io.ReadAll(media)
	return string(data), err
}

func startWriterEmulator(t *testing.T) (*httptest.Server, func() string) {
	t.Helper()
	var (
		mu   sync.Mutex
		body string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/test-bucket/o") {
			data, err := uploadedData(r)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			body = data
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"kind":"storage#object","bucket":"test-bucket","name":"out.parquet","size":"0"}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	t.Setenv("STORAGE_EMULATOR_HOST", server.URL)
	return server, func() string {
		mu.Lock()
		defer mu.Unlock()
		return body
	}
}

func TestWriter(t *testing.T) {
	server, gotBody := startWriterEmulator(t)
	ctx := context.Background()

	var nilCtx context.Context
	_, err := NewWriter(nilCtx, "test-bucket", "out.parquet")
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewWriter(canceled, "test-bucket", "out.parquet")
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewWriter(ctx, "", "out.parquet")
	require.ErrorContains(t, err, "bucket is empty")

	_, err = NewWriter(ctx, "test-bucket", "")
	require.ErrorContains(t, err, "object name is empty")

	_, err = NewWriter(ctx, "test-bucket", "out.parquet", WithClient(nil))
	require.ErrorContains(t, err, "client is nil")

	// Owned client path.
	w, err := NewWriter(ctx, "test-bucket", "out.parquet")
	require.NoError(t, err)
	_, err = w.WriteContext(nilCtx, []byte("a"))
	require.ErrorContains(t, err, "context is nil")
	_, err = w.WriteContext(canceled, []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	n, err := w.Write([]byte("hello "))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	n, err = w.WriteContext(ctx, []byte("gcs"))
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.ErrorContains(t, w.CloseContext(nilCtx), "context is nil")
	require.NoError(t, w.CloseContext(ctx))
	require.NoError(t, w.Close()) // idempotent
	require.Equal(t, "hello gcs", gotBody())

	_, err = w.Write([]byte("after"))
	require.ErrorContains(t, err, "writer is closed")

	// Caller-owned client path.
	client, err := storage.NewClient(ctx, option.WithEndpoint(server.URL), option.WithoutAuthentication())
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	cw, err := NewWriter(ctx, "test-bucket", "out.parquet", WithClient(client))
	require.NoError(t, err)
	_, err = cw.Write([]byte("custom-client"))
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.Equal(t, "custom-client", gotBody())
}
