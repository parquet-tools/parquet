package s3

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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
)

type mockS3WriteClient struct {
	uploads     map[string][]byte
	uploadError error
	mu          sync.Mutex
}

func newMockS3WriteClient() *mockS3WriteClient {
	return &mockS3WriteClient{uploads: make(map[string][]byte)}
}

func (m *mockS3WriteClient) PutObject(_ context.Context, input *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	m.mu.Lock()
	uploadErr := m.uploadError
	m.mu.Unlock()
	if uploadErr != nil {
		return nil, uploadErr
	}
	data, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.uploads[*input.Bucket+"/"+*input.Key] = data
	m.mu.Unlock()
	return &s3.PutObjectOutput{}, nil
}

func (m *mockS3WriteClient) UploadPart(_ context.Context, _ *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	return &s3.UploadPartOutput{}, nil
}

func (m *mockS3WriteClient) CreateMultipartUpload(_ context.Context, _ *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	return &s3.CreateMultipartUploadOutput{}, nil
}

func (m *mockS3WriteClient) CompleteMultipartUpload(_ context.Context, _ *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return &s3.CompleteMultipartUploadOutput{}, nil
}

func (m *mockS3WriteClient) AbortMultipartUpload(_ context.Context, _ *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return &s3.AbortMultipartUploadOutput{}, nil
}

func (m *mockS3WriteClient) GetObject(_ context.Context, _ *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return &s3.GetObjectOutput{}, nil
}

func (m *mockS3WriteClient) HeadObject(_ context.Context, _ *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return &s3.HeadObjectOutput{}, nil
}

func (m *mockS3WriteClient) ListObjectsV2(_ context.Context, _ *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return &s3.ListObjectsV2Output{}, nil
}

func TestWriter(t *testing.T) {
	ctx := context.Background()
	client := newMockS3WriteClient()

	var nilCtx context.Context
	_, err := NewWriter(nilCtx, "b", "k", WithWriteClient(client))
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewWriter(canceled, "b", "k", WithWriteClient(client))
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewWriter(ctx, "", "k", WithWriteClient(client))
	require.ErrorContains(t, err, "bucket is empty")
	_, err = NewWriter(ctx, "b", "", WithWriteClient(client))
	require.ErrorContains(t, err, "key is empty")
	_, err = NewWriter(ctx, "b", "k", WithWriteClient(nil))
	require.ErrorContains(t, err, "client is nil")

	var customContentType string
	w, err := NewWriter(
		ctx, "b", "k.parquet",
		WithWriteClient(client),
		WithTransferManagerOptions(func(o *transfermanager.Options) { o.Concurrency = 1 }),
		WithUploadInputOptions(func(in *transfermanager.UploadObjectInput) {
			in.ContentType = aws.String("application/octet-stream")
			customContentType = aws.ToString(in.ContentType)
		}),
	)
	require.NoError(t, err)
	require.Equal(t, "application/octet-stream", customContentType)

	_, err = w.WriteContext(nilCtx, []byte("a"))
	require.ErrorContains(t, err, "context is nil")
	_, err = w.WriteContext(canceled, []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	n, err := w.Write([]byte("hello "))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	n, err = w.WriteContext(ctx, []byte("s3"))
	require.NoError(t, err)
	require.Equal(t, 2, n)

	require.ErrorContains(t, w.CloseContext(nilCtx), "context is nil")
	require.NoError(t, w.CloseContext(ctx))
	require.NoError(t, w.Close()) // idempotent
	require.Equal(t, []byte("hello s3"), client.uploads["b/k.parquet"])

	_, err = w.Write([]byte("after"))
	require.ErrorContains(t, err, "writer is closed")

	// Upload failure propagates cleanly on Close, and WriteContext surfaces async upload errors.
	failClient := newMockS3WriteClient()
	failClient.uploadError = errors.New("upload rejected")
	fw, err := NewWriter(ctx, "b", "fail.parquet", WithWriteClient(failClient))
	require.NoError(t, err)
	_, err = fw.Write([]byte("data"))
	require.NoError(t, err)
	require.ErrorContains(t, fw.Close(), "upload rejected")

	pr, pw := io.Pipe()
	_ = pr.Close()
	broken := &Writer{pipeWriter: pw}
	_, err = broken.Write([]byte("x"))
	require.ErrorIs(t, err, io.ErrClosedPipe)

	broken.uploadErr = errors.New("async upload error")
	_, err = broken.Write([]byte("x"))
	require.ErrorContains(t, err, "async upload error")

	// WithWriteAWSConfig and default AWS config paths against a local HTTP stub.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	cfg := aws.Config{
		Region:           "us-east-1",
		Credentials:      aws.AnonymousCredentials{},
		BaseEndpoint:     aws.String(srv.URL),
		HTTPClient:       srv.Client(),
		RetryMaxAttempts: 1,
	}
	wCfg, err := NewWriter(ctx, "b", "k", WithWriteAWSConfig(cfg))
	require.NoError(t, err)
	require.ErrorContains(t, wCfg.Close(), "S3 upload")

	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_ENDPOINT_URL", srv.URL)
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	wDef, err := NewWriter(ctx, "b", "k")
	require.NoError(t, err)
	require.ErrorContains(t, wDef.Close(), "S3 upload")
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

type stalledMultipartClient struct {
	*mockS3WriteClient
	started chan struct{}
}

func (c *stalledMultipartClient) CreateMultipartUpload(ctx context.Context, _ *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	close(c.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestCancelStalledUpload(t *testing.T) {
	parent, cleanup := context.WithCancel(t.Context())
	defer cleanup()
	started := make(chan struct{})
	client := &stalledMultipartClient{newMockS3WriteClient(), started}
	w, err := NewWriter(parent, "bucket", "key", WithWriteClient(client))
	// Exceed the transfer manager's 16 MiB multipart threshold.
	data := make([]byte, 17<<20)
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
