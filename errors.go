package parquet

import "github.com/parquet-tools/parquet/internal/perr"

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
)
