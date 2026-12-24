package parquet

import (
	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/perr"
	ireader "github.com/parquet-tools/parquet/internal/reader"
	itypes "github.com/parquet-tools/parquet/internal/types"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
)

const defaultBatchSize = 256

// KeyRetriever resolves a Parquet encryption key from metadata using the current operation's context.
type KeyRetriever = iwriter.KeyRetriever

// ReaderOption configures a Reader or ColumnReader at construction time.
type ReaderOption interface {
	applyReader(*readerConfig)
}

// WriterOption configures a Writer, CSVWriter, or JSONWriter at construction time.
type WriterOption interface {
	applyWriter(*writerConfig)
}

// Option configures both readers and writers for shared settings.
type Option interface {
	ReaderOption
	WriterOption
}

// JSONConvertOption configures ConvertToJSONFriendly.
type JSONConvertOption interface {
	applyJSONConvert(*[]ireader.JSONConvertOption)
}

// ValueOption configures logical value conversion and parsing.
type ValueOption interface {
	applyValue(*[]itypes.ValueOption)
}

// ValueModeOption configures value mode for writers, ConvertValue, and ConvertToJSONFriendly.
type ValueModeOption interface {
	WriterOption
	ValueOption
	JSONConvertOption
}

// GeospatialConvertOption configures geospatial rendering for both ConvertToJSONFriendly and ConvertValue.
type GeospatialConvertOption interface {
	JSONConvertOption
	ValueOption
}

// UTF8Option configures UTF-8 enforcement for readers, writers, ConvertToJSONFriendly, and ConvertValue.
type UTF8Option interface {
	ReaderOption
	WriterOption
	JSONConvertOption
	ValueOption
}

type readerConfig struct {
	internalOpts []ireader.ReaderOption
	schemaObj    any
	hasSchema    bool
	batchSize    int
	batchSizeSet bool
}

type writerConfig struct {
	internalOpts []iwriter.WriterOption
	schemaObj    any
	hasSchema    bool
}

type readerOptFunc func(*readerConfig)

func (f readerOptFunc) applyReader(cfg *readerConfig) { f(cfg) }

type writerOptFunc func(*writerConfig)

func (f writerOptFunc) applyWriter(cfg *writerConfig) { f(cfg) }

type sharedOpt struct {
	reader func(*readerConfig)
	writer func(*writerConfig)
}

func (o sharedOpt) applyReader(cfg *readerConfig) { o.reader(cfg) }
func (o sharedOpt) applyWriter(cfg *writerConfig) { o.writer(cfg) }

type valueModeOpt struct {
	writer iwriter.WriterOption
	value  itypes.ValueOption
	json   ireader.JSONConvertOption
}

func (o valueModeOpt) applyWriter(cfg *writerConfig) {
	cfg.internalOpts = append(cfg.internalOpts, o.writer)
}
func (o valueModeOpt) applyValue(dst *[]itypes.ValueOption) { *dst = append(*dst, o.value) }
func (o valueModeOpt) applyJSONConvert(dst *[]ireader.JSONConvertOption) {
	*dst = append(*dst, o.json)
}

type geospatialOpt struct {
	json  ireader.JSONConvertOption
	value itypes.ValueOption
}

func (o geospatialOpt) applyJSONConvert(dst *[]ireader.JSONConvertOption) {
	*dst = append(*dst, o.json)
}
func (o geospatialOpt) applyValue(dst *[]itypes.ValueOption) { *dst = append(*dst, o.value) }

type utf8Opt struct {
	reader ireader.ReaderOption
	writer iwriter.WriterOption
	json   ireader.JSONConvertOption
	value  itypes.ValueOption
}

func (o utf8Opt) applyReader(cfg *readerConfig) {
	cfg.internalOpts = append(cfg.internalOpts, o.reader)
}

func (o utf8Opt) applyWriter(cfg *writerConfig) {
	cfg.internalOpts = append(cfg.internalOpts, o.writer)
}
func (o utf8Opt) applyJSONConvert(dst *[]ireader.JSONConvertOption) { *dst = append(*dst, o.json) }
func (o utf8Opt) applyValue(dst *[]itypes.ValueOption)              { *dst = append(*dst, o.value) }

func buildReaderConfig(opts []ReaderOption) (*readerConfig, error) {
	cfg := &readerConfig{batchSize: defaultBatchSize}
	for _, opt := range opts {
		if opt != nil {
			opt.applyReader(cfg)
		}
	}
	if cfg.batchSizeSet && cfg.batchSize <= 0 {
		return nil, perr.Errorf(perr.ErrInvalidOption, "WithBatchSize: value must be positive, got %d", cfg.batchSize)
	}
	return cfg, nil
}

func buildWriterConfig(opts []WriterOption) *writerConfig {
	cfg := &writerConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt.applyWriter(cfg)
		}
	}
	return cfg
}

func collectJSONConvertOpts(opts []JSONConvertOption) []ireader.JSONConvertOption {
	res := make([]ireader.JSONConvertOption, 0, len(opts))
	for _, opt := range opts {
		if opt != nil {
			opt.applyJSONConvert(&res)
		}
	}
	return res
}

func collectValueOpts(opts []ValueOption) []itypes.ValueOption {
	res := make([]itypes.ValueOption, 0, len(opts))
	for _, opt := range opts {
		if opt != nil {
			opt.applyValue(&res)
		}
	}
	return res
}

// WithNP sets the number of goroutines for parallel processing.
func WithNP(np int64) Option {
	return sharedOpt{
		reader: func(cfg *readerConfig) { cfg.internalOpts = append(cfg.internalOpts, ireader.WithNP(np)) },
		writer: func(cfg *writerConfig) { cfg.internalOpts = append(cfg.internalOpts, iwriter.WithNP(np)) },
	}
}

// WithSchema overrides the row schema with a JSON schema string, *SchemaHandler, []*format.SchemaElement, or pointer to a tagged struct.
func WithSchema(schemaObj any) Option {
	return sharedOpt{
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

// WithBatchSize sets the internal row batch size used by Reader.Rows. Default is 256.
func WithBatchSize(n int32) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.batchSize = int(n)
		cfg.batchSizeSet = true
	})
}

// WithAADPrefix sets the AAD prefix for encrypted Parquet files from a copy of prefix, taken at the call.
func WithAADPrefix(prefix []byte) Option {
	readerOpt, writerOpt := ireader.WithAADPrefix(prefix), iwriter.WithAADPrefix(prefix)
	return sharedOpt{
		reader: func(cfg *readerConfig) { cfg.internalOpts = append(cfg.internalOpts, readerOpt) },
		writer: func(cfg *writerConfig) { cfg.internalOpts = append(cfg.internalOpts, writerOpt) },
	}
}

// WithFooterKey sets the AES footer key, and optional key metadata for writers, from copies taken at the call.
func WithFooterKey(key []byte, keyMetadata ...[]byte) Option {
	readerOpt, writerOpt := ireader.WithFooterKey(key), iwriter.WithFooterKey(key, keyMetadata...)
	return sharedOpt{
		reader: func(cfg *readerConfig) { cfg.internalOpts = append(cfg.internalOpts, readerOpt) },
		writer: func(cfg *writerConfig) { cfg.internalOpts = append(cfg.internalOpts, writerOpt) },
	}
}

// WithKeyRetriever sets the callback for resolving Parquet encryption keys from metadata.
func WithKeyRetriever(retriever KeyRetriever) Option {
	var rRet ireader.KeyRetriever
	if retriever != nil {
		rRet = ireader.KeyRetriever(retriever)
	}
	return sharedOpt{
		reader: func(cfg *readerConfig) { cfg.internalOpts = append(cfg.internalOpts, ireader.WithKeyRetriever(rRet)) },
		writer: func(cfg *writerConfig) {
			cfg.internalOpts = append(cfg.internalOpts, iwriter.WithKeyRetriever(retriever))
		},
	}
}

// WithValueMode sets how logical values are parsed or rendered (interpreted vs raw).
func WithValueMode(m ValueMode) ValueModeOption {
	return valueModeOpt{writer: iwriter.WithValueMode(m), value: itypes.WithValueMode(m), json: ireader.WithValueMode(m)}
}

// WithGeospatialConfig sets the geospatial rendering and parsing configuration.
func WithGeospatialConfig(cfg *GeospatialConfig) GeospatialConvertOption {
	return geospatialOpt{json: ireader.WithGeospatialConfig(cfg), value: itypes.WithGeospatialConfig(cfg)}
}

// WithEnforceUTF8 validates UTF-8 on STRING/JSON/ENUM values.
func WithEnforceUTF8(enabled bool) UTF8Option {
	return utf8Opt{
		reader: ireader.WithReadUTF8(enabled),
		writer: iwriter.WithEnforceUTF8(enabled),
		json:   ireader.WithEnforceUTF8(enabled),
		value:  itypes.WithEnforceUTF8(enabled),
	}
}

// WithByteSlices also returns STRING, ENUM and JSON values as []byte in inferred rows, columns, dictionaries and statistics when enabled.
func WithByteSlices(enabled bool) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithByteSlices(enabled))
	})
}

// WithCRCMode sets the CRC validation mode when reading pages.
func WithCRCMode(mode CRCMode) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithCRCMode(mode))
	})
}

// WithCaseInsensitive enables case-insensitive schema matching.
func WithCaseInsensitive(enabled bool) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithCaseInsensitive(enabled))
	})
}

// WithColumnKey sets the decryption key for the column at path, copying path and key at the call.
func WithColumnKey(path ColumnPath, key []byte) ReaderOption {
	opt := ireader.WithColumnKey(path, key)
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, opt)
	})
}

// WithMaxDecodedBatchBytes limits DELTA byte-array bytes decoded per 1,024 values.
func WithMaxDecodedBatchBytes(size int64) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxDecodedBatchBytes(size))
	})
}

// WithTailPrefetchSize sets how many trailing bytes a reader fetches in one read when opening a file; default 64 KiB, -1 disables.
func WithTailPrefetchSize(size int64) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithTailPrefetchSize(size))
	})
}

// WithReadCoalesceGap sets the largest gap a reader merges between nearby column-chunk reads; default 64 KiB, -1 disables column-chunk prefetch.
func WithReadCoalesceGap(gap int64) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithReadCoalesceGap(gap))
	})
}

// WithMaxReadSpan sets the largest byte span of one coalesced read; default 8 MiB.
func WithMaxReadSpan(size int64) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxReadSpan(size))
	})
}

// WithReadMemoryLimit bounds the column-chunk bytes, merged gaps included, that one reader holds prefetched; default 64 MiB, -1 for unlimited.
func WithReadMemoryLimit(size int64) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithReadMemoryLimit(size))
	})
}

// WithMaxDecompressedSize limits each page's decoded size.
func WithMaxDecompressedSize(size int64) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxDecompressedSize(size))
	})
}

// WithMaxPageSize limits each page's stored size.
func WithMaxPageSize(size int64) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithMaxPageSize(size))
	})
}

// WithRequireEncryption rejects unencrypted files and unverified plaintext footers at open.
func WithRequireEncryption(enabled bool) ReaderOption {
	return readerOptFunc(func(cfg *readerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, ireader.WithRequireEncryption(enabled))
	})
}

// WithAADFileUnique sets the file-unique portion of the encryption AAD from a copy taken at the call.
func WithAADFileUnique(fileUnique []byte) WriterOption {
	opt := iwriter.WithAADFileUnique(fileUnique)
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, opt)
	})
}

// WithBinaryMinMaxTruncateLength sets the truncation length for binary column statistics.
func WithBinaryMinMaxTruncateLength(length int32) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithBinaryMinMaxTruncateLength(int(length)))
	})
}

// WithColumnEncrypted marks the column at path for encryption with the supplied column encryption options.
func WithColumnEncrypted(path ColumnPath, opts ...ColumnEncryptionOption) WriterOption {
	opt := iwriter.WithColumnEncrypted(path, opts...)
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, opt)
	})
}

// WithCompressionCodec sets the default compression codec for written pages.
func WithCompressionCodec(ct format.CompressionCodec) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithCompressionCodec(ct))
	})
}

// WithCompressionLevel sets the compression level for a specific codec.
func WithCompressionLevel(codec format.CompressionCodec, level int32) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithCompressionLevel(codec, int(level)))
	})
}

// WithCreatedBy sets the nonblank UTF-8 application identifier stored in the file footer.
func WithCreatedBy(createdBy string) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithCreatedBy(createdBy))
	})
}

// WithDataPageVersion sets the Parquet data page version (1 or 2).
func WithDataPageVersion(v int32) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithDataPageVersion(v))
	})
}

// WithEncryption configures encryption from a copy of config taken at the call, replacing earlier encryption options.
func WithEncryption(config EncryptionConfig) WriterOption {
	opt := iwriter.WithEncryption(config)
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, opt)
	})
}

// WithEncryptionAlgorithm selects the Parquet modular encryption algorithm.
func WithEncryptionAlgorithm(algorithm EncryptionAlgorithm) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithEncryptionAlgorithm(algorithm))
	})
}

// WithFooterKeyMetadata sets the key metadata stored alongside the footer encryption key, copying it at the call.
func WithFooterKeyMetadata(keyMetadata []byte) WriterOption {
	opt := iwriter.WithFooterKeyMetadata(keyMetadata)
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, opt)
	})
}

// WithMaxDictionarySize sets the maximum dictionary page size in bytes before falling back to plain encoding.
func WithMaxDictionarySize(size int64) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithMaxDictionarySize(size))
	})
}

// WithPageSize sets the target uncompressed page size in bytes.
func WithPageSize(size int64) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithPageSize(size))
	})
}

// WithPlaintextFooter writes encrypted files with a plaintext footer and HMAC signature.
func WithPlaintextFooter(enabled bool) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithPlaintextFooter(enabled))
	})
}

// WithRowGroupSize ends a row group once its encoded, compressed pages reach size bytes, checked after each batch of rows.
func WithRowGroupSize(size int64) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithRowGroupSize(size))
	})
}

// WithFlushThreshold encodes buffered rows once their estimated bytes reach size and ends a row group once its encoded pages do, each only where that is sooner than without it; it is a flush threshold, not a memory cap.
func WithFlushThreshold(size int64) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithFlushThreshold(size))
	})
}

// WithSortingColumns records sorting columns in row group metadata.
func WithSortingColumns(columns ...*format.SortingColumn) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithSortingColumns(columns...))
	})
}

// WithSupplyAADPrefix omits AADPrefix from the file so readers must supply it explicitly.
func WithSupplyAADPrefix(enabled bool) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithSupplyAADPrefix(enabled))
	})
}

// WithWriteCRC enables writing CRC32 checksums in page headers.
func WithWriteCRC(enabled bool) WriterOption {
	return writerOptFunc(func(cfg *writerConfig) {
		cfg.internalOpts = append(cfg.internalOpts, iwriter.WithWriteCRC(enabled))
	})
}
