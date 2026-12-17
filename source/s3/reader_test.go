package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
)

type failingBody struct {
	readErr  error
	closeErr error
}

func (f failingBody) Read(p []byte) (int, error) {
	if f.readErr != nil {
		return 0, f.readErr
	}
	for i := range p {
		p[i] = 'x'
	}
	return len(p), nil
}

func (f failingBody) Close() error { return f.closeErr }

type mockS3ReadClient struct {
	data        []byte
	headErr     error
	getErr      error
	nilLength   bool
	nilBody     bool
	shortBody   bool
	customBody  io.ReadCloser
	lastVersion string
	mu          sync.Mutex
}

func (m *mockS3ReadClient) HeadObject(ctx context.Context, input *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	if input.VersionId != nil {
		m.lastVersion = *input.VersionId
	}
	m.mu.Unlock()
	if m.headErr != nil {
		return nil, m.headErr
	}
	if m.nilLength {
		return &s3.HeadObjectOutput{}, nil
	}
	n := int64(len(m.data))
	return &s3.HeadObjectOutput{ContentLength: &n}, nil
}

func (m *mockS3ReadClient) GetObject(ctx context.Context, input *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.getErr != nil {
		return nil, m.getErr
	}
	if m.nilBody {
		return &s3.GetObjectOutput{}, nil
	}
	if m.shortBody {
		return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(nil))}, nil
	}
	if m.customBody != nil {
		return &s3.GetObjectOutput{Body: m.customBody}, nil
	}
	rng := strings.TrimPrefix(aws.ToString(input.Range), "bytes=")
	parts := strings.Split(rng, "-")
	start, err1 := strconv.ParseInt(parts[0], 10, 64)
	end, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil || start < 0 || end >= int64(len(m.data)) || start > end {
		return nil, fmt.Errorf("invalid range %q", rng)
	}
	chunk := m.data[start : end+1]
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(chunk))}, nil
}

type objectMap map[string][]byte

func (objects objectMap) HeadObject(_ context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return &s3.HeadObjectOutput{ContentLength: aws.Int64(int64(len(objects[aws.ToString(in.Key)])))}, nil
}

func (objects objectMap) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(objects[aws.ToString(in.Key)]))}, nil
}

func TestReaderMapClient(t *testing.T) {
	ctx := t.Context()
	_, err := NewReader(ctx, "bucket", "key", WithReadClient(objectMap(nil)))
	require.ErrorContains(t, err, "client is nil")

	r, err := NewReader(ctx, "bucket", "key", WithReadClient(objectMap{"key": []byte("ok")}))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	require.Equal(t, int64(2), r.Size())
	buf := make([]byte, 2)
	_, err = r.ReadAtContext(ctx, buf, 0)
	require.NoError(t, err)
	require.Equal(t, []byte("ok"), buf)
}

func TestReader(t *testing.T) {
	ctx := context.Background()
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	client := &mockS3ReadClient{data: payload}

	var nilCtx context.Context
	_, err := NewReader(nilCtx, "b", "k", WithReadClient(client))
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewReader(canceled, "b", "k", WithReadClient(client))
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewReader(ctx, "", "k", WithReadClient(client))
	require.ErrorContains(t, err, "bucket is empty")
	_, err = NewReader(ctx, "b", "", WithReadClient(client))
	require.ErrorContains(t, err, "key is empty")
	for _, opt := range []ReaderOption{WithReadClient(nil), WithReadClient((*s3.Client)(nil)), WithReadClient((*mockS3ReadClient)(nil))} {
		_, err = NewReader(ctx, "b", "k", opt)
		require.ErrorContains(t, err, "client is nil")
	}

	_, err = NewReader(ctx, "b", "k", WithReadClient(&mockS3ReadClient{headErr: errors.New("denied")}))
	require.ErrorContains(t, err, "head S3 object")
	_, err = NewReader(ctx, "b", "k", WithReadClient(&mockS3ReadClient{nilLength: true}))
	require.ErrorContains(t, err, "Content-Length")

	r, err := NewReader(ctx, "b", "k", WithReadClient(client), WithVersion("v1"))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	require.Equal(t, int64(len(payload)), r.Size())
	require.Equal(t, "v1", client.lastVersion)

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

	// GetObject error paths.
	errR := &Reader{client: &mockS3ReadClient{data: payload, getErr: errors.New("boom")}, bucket: "b", key: "k", size: int64(len(payload))}
	_, err = errR.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "boom")

	nilBodyR := &Reader{client: &mockS3ReadClient{data: payload, nilBody: true}, bucket: "b", key: "k", size: int64(len(payload))}
	_, err = nilBodyR.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "empty body")

	shortBodyR := &Reader{client: &mockS3ReadClient{data: payload, shortBody: true}, bucket: "b", key: "k", size: int64(len(payload))}
	_, err = shortBodyR.ReadAt(make([]byte, 4), 0)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	readErrR := &Reader{client: &mockS3ReadClient{data: payload, customBody: failingBody{readErr: errors.New("stream reset")}}, bucket: "b", key: "k", size: int64(len(payload))}
	_, err = readErrR.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "stream reset")

	closeErrR := &Reader{client: &mockS3ReadClient{data: payload, customBody: failingBody{closeErr: errors.New("close failed")}}, bucket: "b", key: "k", size: int64(len(payload))}
	_, err = closeErrR.ReadAt(make([]byte, 4), 0)
	require.ErrorContains(t, err, "close failed")

	// WithAWSConfig and default AWS config paths against a local HTTP stub.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	cfg := aws.Config{
		Region:           "us-east-1",
		Credentials:      aws.AnonymousCredentials{},
		BaseEndpoint:     aws.String(srv.URL),
		HTTPClient:       srv.Client(),
		RetryMaxAttempts: 1,
	}
	_, err = NewReader(ctx, "b", "k", WithReadClient(s3.NewFromConfig(cfg)))
	require.ErrorContains(t, err, "head S3 object")
	_, err = NewReader(ctx, "b", "k", WithAWSConfig(cfg))
	require.ErrorContains(t, err, "head S3 object")

	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_ENDPOINT_URL", srv.URL)
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	_, err = NewReader(ctx, "b", "k")
	require.ErrorContains(t, err, "head S3 object")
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
