package azblob

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.ReaderAt             = (*Reader)(nil)
	_ parquet.ReaderAtContext = (*Reader)(nil)
	_ io.Closer               = (*Reader)(nil)
)

// Reader performs stateless range reads against an Azure Block Blob.
// It is safe for concurrent calls from multiple goroutines.
type Reader struct {
	client *blockblob.Client
	size   int64
}

// NewReader probes blobURL via GetProperties using ctx and returns an Azure Blob Reader.
func NewReader(ctx context.Context, blobURL string, opts ...Option) (*Reader, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client, err := resolveClient(blobURL, opts)
	if err != nil {
		return nil, err
	}
	props, err := client.GetProperties(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("get blob properties: %w", err)
	}
	if props.ContentLength == nil || *props.ContentLength < 0 {
		return nil, fmt.Errorf("get blob properties: missing or invalid Content-Length")
	}
	return &Reader{
		client: client,
		size:   *props.ContentLength,
	}, nil
}

// Size returns the blob's byte length.
func (r *Reader) Size() int64 {
	return r.size
}

// ReadAt implements io.ReaderAt using context.Background().
func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext reads len(p) bytes starting at off from Azure Blob Storage using ctx.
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

	resp, err := r.client.DownloadStream(ctx, &blob.DownloadStreamOptions{
		Range: blob.HTTPRange{
			Offset: off,
			Count:  int64(len(want)),
		},
	})
	if err != nil {
		return 0, fmt.Errorf("download blob range at offset %d: %w", off, err)
	}
	if resp.Body == nil {
		return 0, fmt.Errorf("download blob range at offset %d: empty body", off)
	}
	n, readErr := io.ReadFull(resp.Body, want)
	closeErr := resp.Body.Close()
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

// Close is a no-op; the caller retains ownership of any client supplied via WithClient.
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
