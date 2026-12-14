// Package perr defines sentinel errors shared by internal packages and re-exported by package parquet.
package perr

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidFile indicates a malformed, truncated, or corrupt Parquet file or page.
	ErrInvalidFile = errors.New("invalid parquet file")

	// ErrUnsupported indicates a Parquet feature, encoding, codec, or operation that is not supported.
	ErrUnsupported = errors.New("unsupported parquet feature")

	// ErrSchemaMismatch indicates an incompatibility between the file schema and the requested Go type, schema, or column.
	ErrSchemaMismatch = errors.New("parquet schema mismatch")

	// ErrInvalidOption indicates an invalid constructor argument or option value.
	ErrInvalidOption = errors.New("invalid parquet option")

	// ErrMissingKey indicates an encryption key required to decrypt a footer, column, index, or Bloom filter is unavailable.
	ErrMissingKey = errors.New("decryption key required")

	// ErrDecryption indicates decryption, authentication tag, or signature verification failure.
	ErrDecryption = errors.New("parquet decryption failed")

	// ErrResetRequired indicates a reader cursor was invalidated after an error and must be Reset before further reads.
	ErrResetRequired = errors.New("reader cursor is invalid; reset required")

	// ErrWriterClosed indicates an operation was attempted on a writer that has already been closed.
	ErrWriterClosed = errors.New("writer is closed")

	// ErrIncompleteFile indicates a write or flush to the underlying output failed and the resulting file is incomplete.
	ErrIncompleteFile = errors.New("file is incomplete after write error")
)

// RowError reports a row rejected during Write along with its zero-based position.
type RowError struct {
	Row int64
	Err error
}

func (e *RowError) Error() string {
	return fmt.Sprintf("row %d: %v", e.Row, e.Err)
}

func (e *RowError) Unwrap() error {
	return e.Err
}

type taggedError struct {
	sentinel error
	err      error
}

func (e *taggedError) Error() string {
	return e.err.Error()
}

func (e *taggedError) Unwrap() []error {
	return []error{e.sentinel, e.err}
}

// Wrap associates sentinel with err for errors.Is matching without altering err's message.
func Wrap(sentinel, err error) error {
	if err == nil {
		return nil
	}
	return &taggedError{sentinel: sentinel, err: err}
}

// Errorf formats an error and associates sentinel with it for errors.Is matching without prepending sentinel text.
func Errorf(sentinel error, format string, args ...any) error {
	return &taggedError{sentinel: sentinel, err: fmt.Errorf(format, args...)}
}
