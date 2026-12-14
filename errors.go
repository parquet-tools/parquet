package parquet

import (
	"errors"
	"fmt"

	"github.com/parquet-tools/parquet/internal/perr"
)

// Stable sentinel errors returned by parquet operations for matching with errors.Is.
var (
	// ErrInvalidFile indicates a malformed, truncated, or corrupt Parquet file or page.
	ErrInvalidFile = perr.ErrInvalidFile

	// ErrUnsupported indicates a Parquet feature, encoding, codec, or operation that is not supported.
	ErrUnsupported = perr.ErrUnsupported

	// ErrSchemaMismatch indicates an incompatibility between the file schema and the requested Go type, schema, or column.
	ErrSchemaMismatch = perr.ErrSchemaMismatch

	// ErrInvalidOption indicates an invalid constructor argument or option value.
	ErrInvalidOption = perr.ErrInvalidOption

	// ErrMissingKey indicates an encryption key required to decrypt a footer, column, index, or Bloom filter is unavailable.
	ErrMissingKey = perr.ErrMissingKey

	// ErrDecryption indicates decryption, authentication tag, or signature verification failure.
	ErrDecryption = perr.ErrDecryption

	// ErrResetRequired indicates a reader cursor was invalidated after an error and must be Reset before further reads.
	ErrResetRequired = perr.ErrResetRequired

	// ErrWriterClosed indicates an operation was attempted on a writer that has already been closed.
	ErrWriterClosed = perr.ErrWriterClosed

	// ErrIncompleteFile indicates a write or flush to the underlying output failed and the resulting file is incomplete.
	ErrIncompleteFile = perr.ErrIncompleteFile
)

// RowError reports a row rejected by a writer's Write call along with its zero-based
// position among rows accepted before it. The writer remains usable after a RowError.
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

func wrapRowError(err error) error {
	if err == nil {
		return nil
	}
	var pe *perr.RowError
	if errors.As(err, &pe) {
		return &RowError{Row: pe.Row, Err: pe.Err}
	}
	return err
}
