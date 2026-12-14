package parquet

import (
	"github.com/parquet-tools/parquet/format"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
	"github.com/parquet-tools/parquet/types"
)

const (
	// DefaultPageSize is the default target page size in bytes.
	DefaultPageSize = iwriter.DefaultPageSize
	// DefaultRowGroupSize is the default target row group size in bytes.
	DefaultRowGroupSize = iwriter.DefaultRowGroupSize
	// DefaultMaxDictionarySize is the default encoded dictionary value-byte limit.
	DefaultMaxDictionarySize = iwriter.DefaultMaxDictionarySize
)

// EncryptionAlgorithm selects the Parquet modular encryption algorithm.
type EncryptionAlgorithm int

const (
	// EncryptionAESGCMV1 uses AES-GCM for every encrypted module.
	EncryptionAESGCMV1 EncryptionAlgorithm = iota
	// EncryptionAESGCMCTRV1 uses AES-GCM for metadata and AES-CTR for data pages.
	EncryptionAESGCMCTRV1
)

// EncryptionColumnKey configures a column encryption key and optional key retrieval metadata.
// The zero value (both fields empty) signals ENCRYPTION_WITH_FOOTER_KEY for the column.
type EncryptionColumnKey struct {
	Key         []byte
	KeyMetadata []byte
}

// EncryptionConfig configures Parquet modular encryption for writer output.
type EncryptionConfig struct {
	Algorithm         EncryptionAlgorithm
	FooterKey         []byte
	FooterKeyMetadata []byte
	ColumnKeys        map[string]EncryptionColumnKey
	AADPrefix         []byte
	AADFileUnique     []byte
	SupplyAADPrefix   bool
	PlaintextFooter   bool
	KeyRetriever      KeyRetriever
}

// ColumnEncryptionOption selects how a column is encrypted by WithColumnEncrypted.
type ColumnEncryptionOption interface {
	toInternal() iwriter.ColumnEncryptionOption
}

type colEncOpt struct {
	inner iwriter.ColumnEncryptionOption
}

func (c colEncOpt) toInternal() iwriter.ColumnEncryptionOption { return c.inner }

// ColumnFooterKey selects ENCRYPTION_WITH_FOOTER_KEY for the column.
func ColumnFooterKey() ColumnEncryptionOption {
	return colEncOpt{inner: iwriter.ColumnFooterKey()}
}

// ColumnKey selects ENCRYPTION_WITH_COLUMN_KEY with the literal key and optional key metadata.
func ColumnKey(key []byte, keyMetadata ...[]byte) ColumnEncryptionOption {
	return colEncOpt{inner: iwriter.ColumnKey(key, keyMetadata...)}
}

// ColumnKeyByMetadata selects ENCRYPTION_WITH_COLUMN_KEY resolved via KeyRetriever from keyMetadata.
func ColumnKeyByMetadata(keyMetadata []byte) ColumnEncryptionOption {
	return colEncOpt{inner: iwriter.ColumnKeyByMetadata(keyMetadata)}
}

type writerOptionFunc func(*writerConfig)

func (fn writerOptionFunc) applyWriter(cfg *writerConfig) {
	fn(cfg)
}

type writerConfig struct {
	internalOpts []iwriter.WriterOption
	schemaObj    any
	hasSchema    bool
	optionErr    error
}

func buildWriterConfig(opts []WriterOption) (*writerConfig, error) {
	cfg := &writerConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt.applyWriter(cfg)
		}
	}
	if cfg.optionErr != nil {
		return nil, cfg.optionErr
	}
	return cfg, nil
}

// WithPageSize sets the target page size in bytes, at most math.MaxInt32. Default is 8KB.
func WithPageSize(size int64) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithPageSize(size))
	})
}

// WithRowGroupSize sets the target row group size in bytes. Default is 128MB.
func WithRowGroupSize(size int64) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithRowGroupSize(size))
	})
}

// WithWriteMemoryLimit bounds buffered column and page bytes before flushing.
func WithWriteMemoryLimit(size int64) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithWriteMemoryLimit(size))
	})
}

// WithMaxDictionarySize limits encoded dictionary value bytes per column and row group.
func WithMaxDictionarySize(size int64) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithMaxDictionarySize(size))
	})
}

// WithBinaryMinMaxTruncateLength sets the target byte limit for unannotated binary and UTF8 statistics bounds.
func WithBinaryMinMaxTruncateLength(length int) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithBinaryMinMaxTruncateLength(length))
	})
}

// WithCompressionCodec sets the default compression codec. Default is SNAPPY.
func WithCompressionCodec(ct format.CompressionCodec) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithCompressionCodec(ct))
	})
}

// WithCompressionLevel sets the compression level for a specific codec.
func WithCompressionLevel(codec format.CompressionCodec, level int) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithCompressionLevel(codec, level))
	})
}

// WithDataPageVersion sets the data page version (1 or 2). Default is 1.
func WithDataPageVersion(v int32) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithDataPageVersion(v))
	})
}

// WithWriteCRC enables or disables CRC32 page checksums. Default is false.
func WithWriteCRC(enabled bool) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithWriteCRC(enabled))
	})
}

// WithValueMode selects how JSONWriter and CSVWriter parse logical values.
func WithValueMode(m types.ValueMode) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithValueMode(m))
	})
}

// WithSortingColumns declares the ordering of rows within every row group.
func WithSortingColumns(columns ...*format.SortingColumn) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithSortingColumns(columns...))
	})
}

// WithEncryption enables Parquet modular encryption for writer output.
func WithEncryption(config EncryptionConfig) WriterOption {
	var retriever iwriter.KeyRetriever
	if config.KeyRetriever != nil {
		retriever = iwriter.KeyRetriever(config.KeyRetriever)
	}
	var colKeys map[string]iwriter.EncryptionColumnKey
	if len(config.ColumnKeys) > 0 {
		colKeys = make(map[string]iwriter.EncryptionColumnKey, len(config.ColumnKeys))
		for k, v := range config.ColumnKeys {
			colKeys[k] = iwriter.EncryptionColumnKey{Key: v.Key, KeyMetadata: v.KeyMetadata}
		}
	}
	icfg := iwriter.EncryptionConfig{
		Algorithm:         iwriter.EncryptionAlgorithm(config.Algorithm),
		FooterKey:         config.FooterKey,
		FooterKeyMetadata: config.FooterKeyMetadata,
		ColumnKeys:        colKeys,
		AADPrefix:         config.AADPrefix,
		AADFileUnique:     config.AADFileUnique,
		SupplyAADPrefix:   config.SupplyAADPrefix,
		PlaintextFooter:   config.PlaintextFooter,
		KeyRetriever:      retriever,
	}
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithEncryption(icfg))
	})
}

// WithFooterKeyMetadata sets footer key metadata resolved via WithKeyRetriever.
func WithFooterKeyMetadata(keyMetadata []byte) WriterOption {
	m := append([]byte(nil), keyMetadata...)
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithFooterKeyMetadata(m))
	})
}

// WithAADFileUnique sets the unique file identifier portion of AAD.
func WithAADFileUnique(fileUnique []byte) WriterOption {
	u := append([]byte(nil), fileUnique...)
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithAADFileUnique(u))
	})
}

// WithSupplyAADPrefix controls whether the AAD prefix is omitted from file metadata.
func WithSupplyAADPrefix(enabled bool) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithSupplyAADPrefix(enabled))
	})
}

// WithPlaintextFooter writes an encrypted file with plaintext footer metadata and an AES-GCM signature.
func WithPlaintextFooter(enabled bool) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithPlaintextFooter(enabled))
	})
}

// WithEncryptionAlgorithm sets the modular encryption algorithm.
func WithEncryptionAlgorithm(algorithm EncryptionAlgorithm) WriterOption {
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithEncryptionAlgorithm(iwriter.EncryptionAlgorithm(algorithm)))
	})
}

// WithColumnEncrypted enables per-column encryption for path (rootless external path).
func WithColumnEncrypted(path string, opts ...ColumnEncryptionOption) WriterOption {
	internalOpts := make([]iwriter.ColumnEncryptionOption, 0, len(opts))
	for _, opt := range opts {
		if opt != nil {
			internalOpts = append(internalOpts, opt.toInternal())
		}
	}
	return writerOptionFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithColumnEncrypted(path, internalOpts...))
	})
}
