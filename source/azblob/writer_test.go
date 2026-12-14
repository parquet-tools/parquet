package azblob

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/stretchr/testify/require"
)

func startUploadServer(t *testing.T, failStatus int) (*httptest.Server, func() []byte) {
	t.Helper()
	var (
		mu       sync.Mutex
		uploaded []byte
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failStatus != 0 {
			w.WriteHeader(failStatus)
			return
		}
		if r.Method == http.MethodPut {
			data, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			uploaded = append(uploaded, data...)
			mu.Unlock()
			w.Header().Set("ETag", `"etag1"`)
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	t.Cleanup(server.Close)
	return server, func() []byte {
		mu.Lock()
		defer mu.Unlock()
		return append([]byte(nil), uploaded...)
	}
}

func TestWriter(t *testing.T) {
	ctx := context.Background()
	server, gotData := startUploadServer(t, 0)
	blobURL := server.URL + "/container/out.parquet"

	var nilCtx context.Context
	_, err := NewWriter(nilCtx, blobURL)
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewWriter(canceled, blobURL)
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewWriter(ctx, "")
	require.ErrorContains(t, err, "blob URL is empty")
	_, err = NewWriter(ctx, blobURL, WithClient(nil))
	require.ErrorContains(t, err, "client is nil")

	w, err := NewWriter(ctx, blobURL)
	require.NoError(t, err)

	_, err = w.WriteContext(nilCtx, []byte("a"))
	require.ErrorContains(t, err, "context is nil")
	_, err = w.WriteContext(canceled, []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	n, err := w.Write([]byte("hello "))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	n, err = w.WriteContext(ctx, []byte("azure"))
	require.NoError(t, err)
	require.Equal(t, 5, n)

	require.ErrorContains(t, w.CloseContext(nilCtx), "context is nil")
	require.NoError(t, w.CloseContext(ctx))
	require.NoError(t, w.Close()) // idempotent
	require.Equal(t, []byte("hello azure"), gotData())

	_, err = w.Write([]byte("after"))
	require.ErrorContains(t, err, "writer is closed")

	// Server error propagates on Close without retries hanging the test.
	failSrv, _ := startUploadServer(t, http.StatusForbidden)
	noRetry := blockblob.ClientOptions{
		ClientOptions: policy.ClientOptions{
			Retry: policy.RetryOptions{MaxRetries: -1},
		},
	}
	fw, err := NewWriter(ctx, failSrv.URL+"/container/fail.parquet", WithClientOptions(noRetry))
	require.NoError(t, err)
	_, err = fw.Write([]byte("data"))
	require.NoError(t, err)
	require.ErrorContains(t, fw.Close(), "azure blob upload")

	// WriteContext surfaces uploadErr both before and after a broken pipe write.
	pr, pw := io.Pipe()
	_ = pr.Close()
	broken := &Writer{pipeWriter: pw}
	_, err = broken.Write([]byte("x"))
	require.ErrorIs(t, err, io.ErrClosedPipe)

	broken.uploadErr = errors.New("async upload error")
	_, err = broken.Write([]byte("x"))
	require.ErrorContains(t, err, "async upload error")
}
