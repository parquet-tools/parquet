package s3

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/internal/common"
)

// readClient is the subset of *s3.Client required by Reader.
type readClient interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
}

var (
	_ io.ReaderAt             = (*Reader)(nil)
	_ parquet.ReaderAtContext = (*Reader)(nil)
	_ io.Closer               = (*Reader)(nil)
)

// ReaderOption configures an S3 Reader.
type ReaderOption func(*readerOptions)

type readerOptions struct {
	client    readClient
	clientSet bool
	awsCfg    *aws.Config
	version   *string
}

// WithReadClient uses a non-nil caller-owned client implementing the AWS SDK v2 HeadObject and GetObject methods.
func WithReadClient(client readClient) ReaderOption {
	return func(o *readerOptions) {
		o.client = client
		o.clientSet = true
	}
}

// WithAWSConfig supplies the AWS config used to construct a default S3 client when WithReadClient is not set.
func WithAWSConfig(cfg aws.Config) ReaderOption {
	return func(o *readerOptions) {
		c := cfg
		o.awsCfg = &c
	}
}

// WithVersion selects a specific S3 object version ID.
func WithVersion(version string) ReaderOption {
	return func(o *readerOptions) {
		if version != "" {
			v := version
			o.version = &v
		}
	}
}

// Reader performs stateless range reads against an S3 object.
// It is safe for concurrent calls from multiple goroutines.
type Reader struct {
	client  readClient
	bucket  string
	key     string
	version *string
	size    int64
}

const rangeHeader = "bytes=%d-%d"

// NewReader probes bucket/key via HeadObject using ctx and returns an S3 Reader.
func NewReader(ctx context.Context, bucket, key string, opts ...ReaderOption) (*Reader, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if bucket == "" {
		return nil, fmt.Errorf("bucket is empty")
	}
	if key == "" {
		return nil, fmt.Errorf("key is empty")
	}

	var cfg readerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var client readClient
	switch {
	case cfg.clientSet:
		if common.IsNil(cfg.client) {
			return nil, fmt.Errorf("client is nil")
		}
		client = cfg.client
	case cfg.awsCfg != nil:
		client = s3.NewFromConfig(*cfg.awsCfg)
	default:
		awsCfg, err := getConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("load AWS config: %w", err)
		}
		client = s3.NewFromConfig(awsCfg)
	}

	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(key),
		VersionId: cfg.version,
	})
	if err != nil {
		return nil, fmt.Errorf("head S3 object s3://%s/%s: %w", bucket, key, err)
	}
	if head == nil || head.ContentLength == nil || *head.ContentLength < 0 {
		return nil, fmt.Errorf("head S3 object s3://%s/%s: missing or invalid Content-Length", bucket, key)
	}

	return &Reader{
		client:  client,
		bucket:  bucket,
		key:     key,
		version: cfg.version,
		size:    *head.ContentLength,
	}, nil
}

// Size returns the S3 object's byte length from HeadObject.
func (r *Reader) Size() int64 {
	return r.size
}

// ReadAt implements io.ReaderAt using context.Background().
func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext reads len(p) bytes starting at off via a ranged GetObject request using ctx.
func (r *Reader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}

	want := p
	pastEnd := false
	if rem := r.size - off; int64(len(want)) > rem {
		want = want[:rem]
		pastEnd = true
	}

	rng := fmt.Sprintf(rangeHeader, off, off+int64(len(want))-1)
	out, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:    aws.String(r.bucket),
		Key:       aws.String(r.key),
		VersionId: r.version,
		Range:     aws.String(rng),
	})
	if err != nil {
		return 0, fmt.Errorf("get S3 object range %s: %w", rng, err)
	}
	if out == nil || out.Body == nil {
		return 0, fmt.Errorf("get S3 object range %s: empty body", rng)
	}
	n, readErr := io.ReadFull(out.Body, want)
	closeErr := out.Body.Close()
	if readErr != nil {
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return n, errors.Join(io.ErrUnexpectedEOF, closeErr)
		}
		return n, errors.Join(readErr, closeErr)
	}
	if closeErr != nil {
		return n, closeErr
	}
	if pastEnd {
		return n, io.EOF
	}
	return n, nil
}

// Close is a no-op; the caller retains ownership of any client supplied via WithReadClient.
func (r *Reader) Close() error {
	return nil
}

// CloseContext releases owned resources even when ctx has been canceled.
func (r *Reader) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), r.Close())
}
