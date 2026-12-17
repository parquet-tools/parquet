package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.Writer             = (*Writer)(nil)
	_ parquet.WriterContext = (*Writer)(nil)
	_ io.Closer             = (*Writer)(nil)
	_ parquet.CloserContext = (*Writer)(nil)
)

// WriterOption configures an S3 Writer.
type WriterOption func(*writerOptions)

type writerOptions struct {
	client             transfermanager.S3APIClient
	clientSet          bool
	awsCfg             *aws.Config
	tmOptions          []func(*transfermanager.Options)
	uploadInputOptions []func(*transfermanager.UploadObjectInput)
}

// WithWriteClient supplies the S3 client used for uploads; the caller retains ownership of client.
func WithWriteClient(client transfermanager.S3APIClient) WriterOption {
	return func(o *writerOptions) {
		o.client = client
		o.clientSet = true
	}
}

// WithWriteAWSConfig supplies the AWS config used when WithWriteClient is not set.
func WithWriteAWSConfig(cfg aws.Config) WriterOption {
	return func(o *writerOptions) {
		c := cfg
		o.awsCfg = &c
	}
}

// WithTransferManagerOptions configures the underlying S3 transfer manager.
func WithTransferManagerOptions(opts ...func(*transfermanager.Options)) WriterOption {
	return func(o *writerOptions) {
		o.tmOptions = append(o.tmOptions, opts...)
	}
}

// WithUploadInputOptions customizes the UploadObjectInput passed to S3.
func WithUploadInputOptions(opts ...func(*transfermanager.UploadObjectInput)) WriterOption {
	return func(o *writerOptions) {
		o.uploadInputOptions = append(o.uploadInputOptions, opts...)
	}
}

// Writer streams writes to an S3 object via the AWS transfer manager.
type Writer struct {
	cancelUpload context.CancelFunc
	pipeWriter   *io.PipeWriter
	writeDone    chan error

	mu        sync.Mutex
	uploadErr error
	closed    bool

	closeOnce sync.Once
	closeErr  error
}

// NewWriter starts a streaming upload to bucket/key using ctx.
func NewWriter(ctx context.Context, bucket, key string, opts ...WriterOption) (*Writer, error) {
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

	var cfg writerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var client transfermanager.S3APIClient
	switch {
	case cfg.clientSet:
		if cfg.client == nil {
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

	pr, pw := io.Pipe()
	tm := transfermanager.New(client, cfg.tmOptions...)
	params := &transfermanager.UploadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   pr,
	}
	for _, fn := range cfg.uploadInputOptions {
		if fn != nil {
			fn(params)
		}
	}

	uploadCtx, cancel := context.WithCancel(ctx)
	w := &Writer{
		cancelUpload: cancel,
		pipeWriter:   pw,
		writeDone:    make(chan error, 1),
	}
	go func() {
		defer close(w.writeDone)
		defer cancel()
		_, err := tm.UploadObject(uploadCtx, params)
		if err != nil {
			w.mu.Lock()
			w.uploadErr = err
			w.mu.Unlock()
			_ = pr.CloseWithError(err)
		}
		w.writeDone <- err
	}()
	return w, nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes p to the upload stream and aborts a blocked upload on cancellation.
func (w *Writer) WriteContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	w.mu.Lock()
	closed := w.closed
	uploadErr := w.uploadErr
	w.mu.Unlock()
	if closed {
		return 0, fmt.Errorf("writer is closed")
	}
	if uploadErr != nil {
		return 0, uploadErr
	}

	var stop func() bool
	var canceled chan struct{}
	if ctx.Done() != nil {
		canceled = make(chan struct{})
		stop = context.AfterFunc(ctx, func() {
			// The SDK may be waiting for a network response instead of reading the pipe.
			w.cancelUpload()
			_ = w.pipeWriter.CloseWithError(ctx.Err())
			close(canceled)
		})
	}
	n, err := w.pipeWriter.Write(p)
	if stop != nil && !stop() {
		// A subsequent Close must not signal EOF before the callback closes the pipe.
		<-canceled
		return n, errors.Join(ctx.Err(), err)
	}
	if err != nil {
		w.mu.Lock()
		if w.uploadErr != nil {
			err = w.uploadErr
		}
		w.mu.Unlock()
		return n, err
	}
	return n, nil
}

// Close finishes the upload and waits for completion. Repeated calls return the first result.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()

		var pipeErr error
		if w.pipeWriter != nil {
			pipeErr = w.pipeWriter.Close()
		}
		var uploadErr error
		if w.writeDone != nil {
			if err := <-w.writeDone; err != nil {
				uploadErr = fmt.Errorf("S3 upload: %w", err)
			}
		}
		w.closeErr = errors.Join(pipeErr, uploadErr)
	})
	return w.closeErr
}

// CloseContext finishes the upload and reports both ctx.Err() and any close error.
func (w *Writer) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), w.Close())
}
