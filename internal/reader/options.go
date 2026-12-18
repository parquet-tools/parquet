package reader

import (
	"context"

	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
)

// ReaderOption configures a ParquetReader when passed to constructors such as
// NewParquetReader or NewParquetColumnReader. ReaderOption values are opaque;
// callers should not use them to mutate an already-created reader.
type ReaderOption interface {
	apply(*ParquetReader)
}

type readerOptionFunc func(*ParquetReader)

func (fn readerOptionFunc) apply(pr *ParquetReader) {
	fn(pr)
}

// KeyRetriever resolves a Parquet encryption key from file key metadata.
type KeyRetriever func(ctx context.Context, keyMetadata []byte) ([]byte, error)

// WithNP sets the number of goroutines for parallel processing. Default is 4.
func WithNP(np int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.np = np })
}

// WithReadUTF8 validates decoded text before returning it to callers.
func WithReadUTF8(enabled bool) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.enforceUTF8 = enabled })
}

// WithByteSlices also returns STRING, ENUM and JSON values as []byte when enabled.
func WithByteSlices(enabled bool) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.byteSlices = enabled })
}

// WithCaseInsensitive enables case-insensitive schema matching.
func WithCaseInsensitive(enabled bool) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.caseInsensitive = enabled })
}

// WithCRCMode sets the CRC validation mode when reading pages.
func WithCRCMode(mode CRCMode) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.crcMode = mode })
}

// WithFooterKey sets the key used to decrypt encrypted footers or verify
// plaintext-footer signatures when no key retriever is configured.
func WithFooterKey(key []byte) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.footerKey = append(pr.footerKey[:0], key...)
	})
}

// WithKeyRetriever sets a callback for resolving encryption keys from Parquet
// key_metadata fields.
func WithKeyRetriever(retriever KeyRetriever) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.keyRetriever = retriever
	})
}

// WithAADPrefix supplies the prefix WithSupplyAADPrefix files need, or one checked against a stored prefix; empty means unset.
func WithAADPrefix(prefix []byte) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.aadPrefix = append(pr.aadPrefix[:0], prefix...)
	})
}

// WithRequireEncryption rejects unencrypted files, and plaintext footers not verified with the footer key, at open.
func WithRequireEncryption(enabled bool) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.requireEncryption = enabled
	})
}

// WithColumnKey sets the key used to decrypt a column. The path is rootless and
// matched against external Parquet names in PathInSchema. Path components must be
// separated by common.ParGoPathDelimiter (build it with common.PathToStr); "." is
// treated as an ordinary character in a name. WithCaseInsensitive accepts
// case-only differences.
func WithColumnKey(path string, key []byte) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		if pr.columnKeys == nil {
			pr.columnKeys = make(map[string][]byte)
		}
		pr.columnKeys[path] = append([]byte(nil), key...)
	})
}

// WithMaxPageSize limits each page's stored size; default 256 MB, -1 for none (unsafe for untrusted files).
func WithMaxPageSize(size int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.maxPageSize = size })
}

// WithMaxDecompressedSize limits each page's decoded size; default 256 MB, -1 for none (unsafe for untrusted files).
func WithMaxDecompressedSize(size int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.maxDecompressedSize = size })
}

// WithMaxDecodedBatchBytes limits DELTA byte-array bytes decoded per 1,024 values; default 256 MB, -1 for none.
func WithMaxDecodedBatchBytes(size int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) { pr.maxDecodedBatchBytes = size })
}

// WithTailPrefetchSize sets how many trailing bytes are prefetched when opening a file; default 64 KiB, -1 disables.
func WithTailPrefetchSize(size int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.tailPrefetchSize = size
		pr.tailPrefetchSizeSet = true
	})
}

// WithReadCoalesceGap sets the maximum gap merged between coalesced column-chunk reads; default 64 KiB, -1 disables coalescing.
func WithReadCoalesceGap(gap int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.coalesceGap = gap
		pr.coalesceGapSet = true
	})
}

// WithMaxReadSpan sets the maximum byte span of a single coalesced range read; default 8 MiB.
func WithMaxReadSpan(size int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.maxReadSpan = size
		pr.maxReadSpanSet = true
	})
}

// WithReadMemoryLimit bounds the column-chunk bytes, merged gaps included, that one reader holds prefetched; default 64 MiB, -1 for unlimited.
func WithReadMemoryLimit(size int64) ReaderOption {
	return readerOptionFunc(func(pr *ParquetReader) {
		pr.readMemoryLimit = size
		pr.readMemoryLimitSet = true
	})
}

// applyReaderDefaults sets defaults, applies constructor options, and validates them.
func applyReaderDefaults(pr *ParquetReader, opts []ReaderOption) error {
	pr.np = 4 // default parallel number
	pr.maxPageSize = layout.DefaultMaxPageSize
	pr.maxDecompressedSize = compress.DefaultMaxDecompressedSize
	pr.maxDecodedBatchBytes = layout.DefaultMaxDecodedBatchBytes
	pr.tailPrefetchSize = pio.DefaultTailPrefetchSize
	pr.coalesceGap = pio.DefaultCoalesceGap
	pr.maxReadSpan = pio.DefaultMaxReadSpan
	pr.readMemoryLimit = pio.DefaultReadMemoryLimit

	for _, opt := range opts {
		opt.apply(pr)
	}

	if pr.np <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithNP: value must be positive, got %d", pr.np)
	}
	for _, limit := range []struct {
		name string
		size int64
	}{
		{"WithMaxPageSize", pr.maxPageSize},
		{"WithMaxDecompressedSize", pr.maxDecompressedSize},
		{"WithMaxDecodedBatchBytes", pr.maxDecodedBatchBytes},
	} {
		if limit.size <= 0 && limit.size != layout.NoSizeLimit {
			return perr.Errorf(perr.ErrInvalidOption, "%s: value must be positive or -1, got %d", limit.name, limit.size)
		}
	}
	if pr.tailPrefetchSizeSet && pr.tailPrefetchSize <= 0 && pr.tailPrefetchSize != layout.NoSizeLimit {
		return perr.Errorf(perr.ErrInvalidOption, "WithTailPrefetchSize: value must be positive or -1, got %d", pr.tailPrefetchSize)
	}
	if pr.coalesceGapSet && pr.coalesceGap < 0 && pr.coalesceGap != layout.NoSizeLimit {
		return perr.Errorf(perr.ErrInvalidOption, "WithReadCoalesceGap: value must be non-negative or -1, got %d", pr.coalesceGap)
	}
	if pr.maxReadSpanSet && pr.maxReadSpan <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithMaxReadSpan: value must be positive, got %d", pr.maxReadSpan)
	}
	if pr.readMemoryLimitSet && pr.readMemoryLimit <= 0 && pr.readMemoryLimit != layout.NoSizeLimit {
		return perr.Errorf(perr.ErrInvalidOption, "WithReadMemoryLimit: value must be positive or -1, got %d", pr.readMemoryLimit)
	}
	if pr.maxDecompressedSize != compress.DefaultMaxDecompressedSize {
		pr.compressor = compress.DefaultCompressor().WithMaxDecompressedSize(pr.maxDecompressedSize)
	}
	switch pr.crcMode {
	case CRCIgnore, CRCAuto, CRCStrict:
		// valid
	default:
		return perr.Errorf(perr.ErrInvalidOption, "WithCRCMode: unsupported mode %d", pr.crcMode)
	}
	return nil
}
