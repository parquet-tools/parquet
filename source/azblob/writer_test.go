package azblob

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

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

func TestCancelBlockedWrite(t *testing.T) {
	r, p := io.Pipe()
	defer func() { require.NoError(t, r.Close()) }()
	uploadCtx, cancelUpload := context.WithCancel(t.Context())
	defer cancelUpload()
	w := &Writer{pipeWriter: p, cancelUpload: cancelUpload}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := w.WriteContext(ctx, []byte("ab")); done <- err }()
	_, err := io.ReadFull(r, make([]byte, 1))
	require.NoError(t, err)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("blocked write ignored cancellation")
	}
	_, err = io.ReadAll(r)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, uploadCtx.Err(), context.Canceled)
}

type stalledTransport struct {
	started chan struct{}
	once    sync.Once
}

func (s *stalledTransport) Do(req *http.Request) (*http.Response, error) {
	// After the stalled block is canceled the SDK may still send a block it already read.
	s.once.Do(func() { close(s.started) })
	<-req.Context().Done()
	return nil, req.Context().Err()
}

func TestCancelStalledUpload(t *testing.T) {
	parent, cleanup := context.WithCancel(t.Context())
	defer cleanup()
	started := make(chan struct{})
	// Stall the first block upload so the SDK cannot read the entire payload.
	t.Setenv("AZURE_STORAGE_USE_LEGACY_DEFAULT_CONCURRENCY", "true")
	opts := blockblob.ClientOptions{ClientOptions: policy.ClientOptions{Transport: &stalledTransport{started: started}, Retry: policy.RetryOptions{MaxRetries: -1}}}
	w, err := NewWriter(parent, "https://example.invalid/container/blob", WithClientOptions(opts))
	data := make([]byte, 3<<20)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	written := make(chan error, 1)
	go func() { _, err := w.WriteContext(ctx, data); written <- err }()
	select {
	case <-started:
	case err := <-written:
		t.Fatalf("write finished before SDK request: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("SDK request never started")
	}
	cancel()
	select {
	case err := <-written:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("write blocked after cancellation")
	}
	closed := make(chan error, 1)
	go func() { closed <- w.Close() }()
	select {
	case err := <-closed:
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, w.Close(), context.Canceled)
		require.NoError(t, parent.Err())
	case <-time.After(2 * time.Second):
		t.Fatal("Close still waiting on stalled SDK request")
	}
}

func TestCloseAfterCanceledWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, p := io.Pipe()
		defer func() { require.NoError(t, r.Close()) }()
		release := make(chan struct{})
		w := &Writer{pipeWriter: p, cancelUpload: func() { <-release }}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		written := make(chan error, 1)
		closed := make(chan error, 1)
		go func() {
			_, err := w.WriteContext(ctx, []byte("ab"))
			written <- err
			closed <- w.Close()
		}()
		// Finish the pipe write while the cancellation callback is paused.
		var b [1]byte
		_, err := io.ReadFull(r, b[:])
		require.NoError(t, err)
		cancel()
		synctest.Wait()
		_, err = io.ReadFull(r, b[:])
		require.NoError(t, err)
		synctest.Wait()
		early := len(written) > 0
		close(release)
		require.ErrorIs(t, <-written, context.Canceled)
		require.NoError(t, <-closed)
		_, err = r.Read(b[:])
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, early, "WriteContext returned before cancellation completed")
	})
}
