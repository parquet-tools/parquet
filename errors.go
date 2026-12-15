package parquet

import (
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

	// ErrWriterClosed indicates an operation was attempted on a writer that has already been closed.
	ErrWriterClosed = perr.ErrWriterClosed

	// ErrIncompleteFile indicates a write or flush to the underlying output failed and the resulting file is incomplete.
	ErrIncompleteFile = perr.ErrIncompleteFile
)

// RowError reports a rejected row and its zero-based position among accepted rows.
type RowError = perr.RowError
