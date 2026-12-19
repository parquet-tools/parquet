package bloomfilter

import (
	"fmt"

	"github.com/cespare/xxhash/v2"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encoding"
)

// HashValue hashes a value's plain encoding with xxHash, without a BYTE_ARRAY's length prefix,
// as parquet-java and parquet-cpp do.
func HashValue(value any, pT format.Type) (uint64, error) {
	encoded, err := encoding.WritePlain([]any{value}, pT)
	if err != nil {
		return 0, fmt.Errorf("encode value for bloom filter hash: %w", err)
	}

	// For BYTE_ARRAY, strip the 4-byte length prefix
	if pT == format.Type_BYTE_ARRAY && len(encoded) >= 4 {
		encoded = encoded[4:]
	}

	return xxhash.Sum64(encoded), nil
}
