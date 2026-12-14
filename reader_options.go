package parquet

import (
	"github.com/parquet-tools/parquet/internal/perr"
	ireader "github.com/parquet-tools/parquet/internal/reader"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
)

const defaultBatchSize = 256

// ReaderOption configures a Reader or ColumnReader at construction time.
type ReaderOption interface {
	applyReader(*readerConfig)
}

// WriterOption configures a Writer, CSVWriter, or JSONWriter at construction time.
type WriterOption interface {
	applyWriter(*writerConfig)
}

// Option configures both readers and writers for shared settings such as parallelism, schema, and encryption keys.
type Option interface {
	ReaderOption
	WriterOption
}

type readerOptionFunc func(*readerConfig)

func (fn readerOptionFunc) applyReader(cfg *readerConfig) {
	fn(cfg)
}

type sharedOption struct {
	reader func(*readerConfig)
	writer func(*writerConfig)
}

func (o sharedOption) applyReader(cfg *readerConfig) {
	if o.reader != nil {
		o.reader(cfg)
	}
}

func (o sharedOption) applyWriter(cfg *writerConfig) {
	if o.writer != nil {
		o.writer(cfg)
	}
}

// KeyRetriever resolves a Parquet encryption key from file key metadata.
type KeyRetriever func(keyMetadata []byte) ([]byte, error)

type readerConfig struct {
	internalOpts []ireader.ReaderOption
	schemaObj    any
	hasSchema    bool
	batchSize    int
	batchSizeSet bool
	filter       Predicate
	hasFilter    bool
	optionErr    error
}

func buildReaderConfig(opts []ReaderOption) (*readerConfig, error) {
	cfg := &readerConfig{batchSize: defaultBatchSize}
	for _, opt := range opts {
		if opt != nil {
			opt.applyReader(cfg)
		}
	}
	if cfg.optionErr != nil {
		return nil, cfg.optionErr
	}
	if cfg.batchSizeSet && cfg.batchSize <= 0 {
		return nil, perr.Errorf(perr.ErrInvalidOption, "WithBatchSize: value must be positive, got %d", cfg.batchSize)
	}
	if cfg.hasFilter && cfg.filter != nil {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithFilter(cfg.filter.toFilterNode()))
	}
	return cfg, nil
}

// WithNP sets the number of goroutines used for parallel processing. Default is 4.
func WithNP(np int64) Option {
	return sharedOption{
		reader: func(cfg *readerConfig) {
			cfg.internalOpts = append(cfg.internalOpts, ireader.WithNP(np))
		},
		writer: func(cfg *writerConfig) {
			cfg.internalOpts = append(cfg.internalOpts, iwriter.WithNP(np))
		},
	}
}

// WithSchema overrides the schema used to read or write rows with a JSON schema string, *schema.SchemaHandler, or []*format.SchemaElement.
func WithSchema(schemaObj any) Option {
	return sharedOption{
		reader: func(cfg *readerConfig) {
			cfg.schemaObj = schemaObj
			cfg.hasSchema = true
		},
		writer: func(cfg *writerConfig) {
			cfg.schemaObj = schemaObj
			cfg.hasSchema = true
		},
	}
}

// WithBatchSize sets the internal row batch size used by Rows and filtered reads. Default is 256.
func WithBatchSize(n int) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.batchSize = n
		cfg.batchSizeSet = true
	})
}

// WithByteSlices returns byte-backed values as []byte in inferred rows, columns, and dictionaries. Map keys remain comparable.
func WithByteSlices(enabled bool) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithByteSlices(enabled))
	})
}

// WithCaseInsensitive enables case-insensitive schema matching.
func WithCaseInsensitive(enabled bool) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithCaseInsensitive(enabled))
	})
}

// WithCRCMode sets the CRC validation mode when reading pages.
func WithCRCMode(mode CRCMode) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithCRCMode(ireader.CRCMode(mode)))
	})
}

// WithFooterKey sets the AES key for decrypting/verifying encrypted footers (readers) or encrypting footers (writers), with optional key metadata for writers.
func WithFooterKey(key []byte, keyMetadata ...[]byte) Option {
	k := append([]byte(nil), key...)
	var meta [][]byte
	for _, m := range keyMetadata {
		meta = append(meta, append([]byte(nil), m...))
	}
	return sharedOption{
		reader: func(cfg *readerConfig) {
			if len(meta) > 1 {
				cfg.optionErr = perr.Errorf(perr.ErrInvalidOption, "WithFooterKey: at most one keyMetadata argument accepted, got %d", len(meta))
				return
			}
			cfg.internalOpts = append(cfg.internalOpts, ireader.WithFooterKey(k))
		},
		writer: func(cfg *writerConfig) {
			if len(meta) > 1 {
				cfg.optionErr = perr.Errorf(perr.ErrInvalidOption, "WithFooterKey: at most one keyMetadata argument accepted, got %d", len(meta))
				return
			}
			cfg.internalOpts = append(cfg.internalOpts, iwriter.WithFooterKey(k, meta...))
		},
	}
}

// WithKeyRetriever sets a callback for resolving encryption keys from Parquet key_metadata fields.
func WithKeyRetriever(retriever KeyRetriever) Option {
	return sharedOption{
		reader: func(cfg *readerConfig) {
			if retriever == nil {
				cfg.internalOpts = append(cfg.internalOpts, ireader.WithKeyRetriever(nil))
				return
			}
			cfg.internalOpts = append(cfg.internalOpts, ireader.WithKeyRetriever(ireader.KeyRetriever(retriever)))
		},
		writer: func(cfg *writerConfig) {
			if retriever == nil {
				cfg.internalOpts = append(cfg.internalOpts, iwriter.WithKeyRetriever(nil))
				return
			}
			cfg.internalOpts = append(cfg.internalOpts, iwriter.WithKeyRetriever(iwriter.KeyRetriever(retriever)))
		},
	}
}

// WithAADPrefix supplies the AAD prefix used for encrypted files.
func WithAADPrefix(prefix []byte) Option {
	p := append([]byte(nil), prefix...)
	return sharedOption{
		reader: func(cfg *readerConfig) {
			cfg.internalOpts = append(cfg.internalOpts, ireader.WithAADPrefix(p))
		},
		writer: func(cfg *writerConfig) {
			cfg.internalOpts = append(cfg.internalOpts, iwriter.WithAADPrefix(p))
		},
	}
}

// WithRequireEncryption rejects unencrypted files and unverified plaintext footers at open.
func WithRequireEncryption(enabled bool) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithRequireEncryption(enabled))
	})
}

// WithColumnKey sets the decryption key for a column identified by its rootless external path.
func WithColumnKey(path string, key []byte) ReaderOption {
	k := append([]byte(nil), key...)
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithColumnKey(path, k))
	})
}

// WithMaxPageSize limits each page's stored size; default 256 MB, -1 for none (unsafe for untrusted files).
func WithMaxPageSize(size int64) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxPageSize(size))
	})
}

// WithMaxDecompressedSize limits each page's decoded size; default 256 MB, -1 for none (unsafe for untrusted files).
func WithMaxDecompressedSize(size int64) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxDecompressedSize(size))
	})
}

// WithMaxDecodedBatchBytes limits DELTA byte-array bytes decoded per 1,024 values; default 256 MB, -1 for none.
func WithMaxDecodedBatchBytes(size int64) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxDecodedBatchBytes(size))
	})
}

// WithTailPrefetchSize sets how many trailing bytes are prefetched when opening a file; default 64 KiB, -1 disables.
func WithTailPrefetchSize(size int64) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithTailPrefetchSize(size))
	})
}

// WithReadCoalesceGap sets the maximum gap merged between coalesced column-chunk reads; default 64 KiB, -1 disables coalescing.
func WithReadCoalesceGap(gap int64) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithReadCoalesceGap(gap))
	})
}

// WithMaxReadSpan sets the maximum byte span of a single coalesced range read; default 8 MiB.
func WithMaxReadSpan(size int64) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxReadSpan(size))
	})
}

// WithReadMemoryLimit bounds cached prefetch bytes held across row groups; default 64 MiB, -1 for unlimited.
func WithReadMemoryLimit(size int64) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithReadMemoryLimit(size))
	})
}
