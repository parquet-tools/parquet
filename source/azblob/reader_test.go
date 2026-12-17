package azblob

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

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/stretchr/testify/require"
)

type stubTokenCredential struct{}

func (stubTokenCredential) GetToken(_ context.Context, _ policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "stub"}, nil
}

func startBlobServer(t *testing.T, payload []byte) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("ETag", `"etag1"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			rng := r.Header.Get("x-ms-range")
			if rng == "" {
				rng = r.Header.Get("Range")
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
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func TestReader(t *testing.T) {
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	server := startBlobServer(t, payload)
	blobURL := server.URL + "/container/test.parquet"
	ctx := context.Background()

	var nilCtx context.Context
	_, err := NewReader(nilCtx, blobURL)
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewReader(canceled, blobURL)
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewReader(ctx, "")
	require.ErrorContains(t, err, "blob URL is empty")
	_, err = NewReader(ctx, blobURL, WithClient(nil))
	require.ErrorContains(t, err, "client is nil")
	_, err = NewReader(ctx, blobURL, WithCredential("bad-cred"))
	require.ErrorContains(t, err, "invalid credential type")

	// Credential options construct clients cleanly.
	sharedKey, err := blob.NewSharedKeyCredential("account", "a2V5")
	require.NoError(t, err)
	_, err = NewReader(ctx, blobURL, WithCredential(sharedKey), WithClientOptions(blockblob.ClientOptions{}))
	require.NoError(t, err)
	_, err = NewReader(ctx, blobURL, WithCredential(stubTokenCredential{}), WithClientOptions(blockblob.ClientOptions{
		ClientOptions: policy.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
	}))
	require.ErrorContains(t, err, "get blob properties")

	// Server error paths: 404 HEAD, missing Content-Length, 500 GET, truncated GET body.
	noRetry := blockblob.ClientOptions{
		ClientOptions: policy.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
	}
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/missing":
			w.WriteHeader(http.StatusNotFound)
		case "/nolen":
			w.Header().Set("Transfer-Encoding", "chunked")
			w.WriteHeader(http.StatusOK)
		case "/getfail":
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", "10")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		case "/short":
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", "10")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Range", "bytes 0-3/10")
			w.Header().Set("Content-Length", "4")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("ab"))
		}
	}))
	defer errSrv.Close()
	_, err = NewReader(ctx, errSrv.URL+"/missing", WithClientOptions(noRetry))
	require.ErrorContains(t, err, "get blob properties")
	_, err = NewReader(ctx, errSrv.URL+"/nolen", WithClientOptions(noRetry))
	require.ErrorContains(t, err, "Content-Length")

	rFail, err := NewReader(ctx, errSrv.URL+"/getfail", WithClientOptions(noRetry))
	require.NoError(t, err)
	_, err = rFail.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "download blob range")

	rShort, err := NewReader(ctx, errSrv.URL+"/short", WithClientOptions(noRetry))
	require.NoError(t, err)
	_, err = rShort.ReadAt(make([]byte, 4), 0)
	require.Error(t, err)

	r, err := NewReader(ctx, blobURL)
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

	// Caller-owned client option.
	client, err := blockblob.NewClientWithNoCredential(blobURL, nil)
	require.NoError(t, err)
	r2, err := NewReader(ctx, "", WithClient(client))
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), r2.Size())
	require.NoError(t, r2.Close())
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
