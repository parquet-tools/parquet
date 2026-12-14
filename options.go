package parquet

import (
	"github.com/parquet-tools/parquet/format"
	ireader "github.com/parquet-tools/parquet/internal/reader"
	itypes "github.com/parquet-tools/parquet/internal/types"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
)

// KeyRetriever resolves a Parquet encryption key from key metadata.
type KeyRetriever = iwriter.KeyRetriever

// ReaderOption configures a ParquetReader at construction time.
type ReaderOption interface {
	applyReader(*[]ireader.ReaderOption)
}

// WriterOption configures a ParquetWriter, CSVWriter, or JSONWriter at construction time.
type WriterOption interface {
	applyWriter(*[]iwriter.WriterOption)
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

// ValueModeOption configures value mode for both writers and value converters.
type ValueModeOption interface {
	WriterOption
	ValueOption
}

// GeospatialConvertOption configures geospatial rendering for both ConvertToJSONFriendly and ConvertValue.
type GeospatialConvertOption interface {
	JSONConvertOption
	ValueOption
}

// UTF8Option configures UTF-8 enforcement for writers, ConvertToJSONFriendly, and ConvertValue.
type UTF8Option interface {
	WriterOption
	JSONConvertOption
	ValueOption
}

type readerOptFunc func(*[]ireader.ReaderOption)

func (f readerOptFunc) applyReader(dst *[]ireader.ReaderOption) { f(dst) }

type writerOptFunc func(*[]iwriter.WriterOption)

func (f writerOptFunc) applyWriter(dst *[]iwriter.WriterOption) { f(dst) }

type sharedOpt struct {
	reader ireader.ReaderOption
	writer iwriter.WriterOption
}

func (o sharedOpt) applyReader(dst *[]ireader.ReaderOption) { *dst = append(*dst, o.reader) }
func (o sharedOpt) applyWriter(dst *[]iwriter.WriterOption) { *dst = append(*dst, o.writer) }

type valueModeOpt struct {
	writer iwriter.WriterOption
	value  itypes.ValueOption
}

func (o valueModeOpt) applyWriter(dst *[]iwriter.WriterOption) { *dst = append(*dst, o.writer) }
func (o valueModeOpt) applyValue(dst *[]itypes.ValueOption)    { *dst = append(*dst, o.value) }

type geospatialOpt struct {
	json  ireader.JSONConvertOption
	value itypes.ValueOption
}

func (o geospatialOpt) applyJSONConvert(dst *[]ireader.JSONConvertOption) {
	*dst = append(*dst, o.json)
}
func (o geospatialOpt) applyValue(dst *[]itypes.ValueOption) { *dst = append(*dst, o.value) }

type utf8Opt struct {
	writer iwriter.WriterOption
	json   ireader.JSONConvertOption
	value  itypes.ValueOption
}

func (o utf8Opt) applyWriter(dst *[]iwriter.WriterOption)           { *dst = append(*dst, o.writer) }
func (o utf8Opt) applyJSONConvert(dst *[]ireader.JSONConvertOption) { *dst = append(*dst, o.json) }
func (o utf8Opt) applyValue(dst *[]itypes.ValueOption)              { *dst = append(*dst, o.value) }

func collectReaderOpts(opts []ReaderOption) []ireader.ReaderOption {
	res := make([]ireader.ReaderOption, 0, len(opts))
	for _, opt := range opts {
		if opt != nil {
			opt.applyReader(&res)
		}
	}
	return res
}

func collectWriterOpts(opts []WriterOption) []iwriter.WriterOption {
	res := make([]iwriter.WriterOption, 0, len(opts))
	for _, opt := range opts {
		if opt != nil {
			opt.applyWriter(&res)
		}
	}
	return res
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
	return sharedOpt{reader: ireader.WithNP(np), writer: iwriter.WithNP(np)}
}

// WithAADPrefix sets the AAD prefix for encrypted Parquet files.
func WithAADPrefix(prefix []byte) Option {
	return sharedOpt{reader: ireader.WithAADPrefix(prefix), writer: iwriter.WithAADPrefix(prefix)}
}

// WithFooterKey sets the AES footer key (and optional key metadata for writers).
func WithFooterKey(key []byte, keyMetadata ...[]byte) Option {
	return sharedOpt{
		reader: ireader.WithFooterKey(key),
		writer: iwriter.WithFooterKey(key, keyMetadata...),
	}
}

// WithKeyRetriever sets the callback for resolving Parquet encryption keys from metadata.
func WithKeyRetriever(retriever KeyRetriever) Option {
	var rRet ireader.KeyRetriever
	if retriever != nil {
		rRet = ireader.KeyRetriever(retriever)
	}
	return sharedOpt{
		reader: ireader.WithKeyRetriever(rRet),
		writer: iwriter.WithKeyRetriever(retriever),
	}
}

// WithValueMode sets how logical values are parsed or rendered (interpreted vs raw).
func WithValueMode(m ValueMode) ValueModeOption {
	return valueModeOpt{writer: iwriter.WithValueMode(m), value: itypes.WithValueMode(m)}
}

// WithGeospatialConfig sets the geospatial rendering and parsing configuration.
func WithGeospatialConfig(cfg *GeospatialConfig) GeospatialConvertOption {
	return geospatialOpt{json: ireader.WithGeospatialConfig(cfg), value: itypes.WithGeospatialConfig(cfg)}
}

// WithEnforceUTF8 validates UTF-8 on STRING/JSON/ENUM values.
func WithEnforceUTF8(enabled bool) UTF8Option {
	return utf8Opt{
		writer: iwriter.WithEnforceUTF8(enabled),
		json:   ireader.WithEnforceUTF8(enabled),
		value:  itypes.WithEnforceUTF8(enabled),
	}
}

// WithByteSlices returns byte-backed values as []byte in inferred rows, columns, and dictionaries.
func WithByteSlices(enabled bool) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithByteSlices(enabled)) })
}

// WithCRCMode sets the CRC validation mode when reading pages.
func WithCRCMode(mode CRCMode) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithCRCMode(mode)) })
}

// WithCaseInsensitive enables case-insensitive schema matching.
func WithCaseInsensitive(enabled bool) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithCaseInsensitive(enabled)) })
}

// WithColumnKey sets the decryption key for a column identified by its rootless external path.
func WithColumnKey(path string, key []byte) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithColumnKey(path, key)) })
}

// WithMaxDecodedBatchBytes limits DELTA byte-array bytes decoded per 1,024 values.
func WithMaxDecodedBatchBytes(size int64) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithMaxDecodedBatchBytes(size)) })
}

// WithMaxDecompressedSize limits each page's decoded size.
func WithMaxDecompressedSize(size int64) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithMaxDecompressedSize(size)) })
}

// WithMaxPageSize limits each page's stored size.
func WithMaxPageSize(size int64) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithMaxPageSize(size)) })
}

// WithRequireEncryption rejects unencrypted files and unverified plaintext footers at open.
func WithRequireEncryption(enabled bool) ReaderOption {
	return readerOptFunc(func(dst *[]ireader.ReaderOption) { *dst = append(*dst, ireader.WithRequireEncryption(enabled)) })
}

// WithAADFileUnique sets the file-unique portion of the encryption AAD.
func WithAADFileUnique(fileUnique []byte) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithAADFileUnique(fileUnique)) })
}

// WithBinaryMinMaxTruncateLength sets the truncation length for binary column statistics.
func WithBinaryMinMaxTruncateLength(length int) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) {
		*dst = append(*dst, iwriter.WithBinaryMinMaxTruncateLength(length))
	})
}

// WithColumnEncrypted marks a column for encryption with the supplied column encryption options.
func WithColumnEncrypted(path string, opts ...ColumnEncryptionOption) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) {
		*dst = append(*dst, iwriter.WithColumnEncrypted(path, opts...))
	})
}

// WithCompressionCodec sets the default compression codec for written pages.
func WithCompressionCodec(ct format.CompressionCodec) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithCompressionCodec(ct)) })
}

// WithCompressionLevel sets the compression level for a specific codec.
func WithCompressionLevel(codec format.CompressionCodec, level int) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) {
		*dst = append(*dst, iwriter.WithCompressionLevel(codec, level))
	})
}

// WithDataPageVersion sets the Parquet data page version (1 or 2).
func WithDataPageVersion(v int32) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithDataPageVersion(v)) })
}

// WithEncryption configures Parquet modular encryption from an EncryptionConfig.
func WithEncryption(config EncryptionConfig) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithEncryption(config)) })
}

// WithEncryptionAlgorithm selects the Parquet modular encryption algorithm.
func WithEncryptionAlgorithm(algorithm EncryptionAlgorithm) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) {
		*dst = append(*dst, iwriter.WithEncryptionAlgorithm(algorithm))
	})
}

// WithFooterKeyMetadata sets the key metadata stored alongside the footer encryption key.
func WithFooterKeyMetadata(keyMetadata []byte) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) {
		*dst = append(*dst, iwriter.WithFooterKeyMetadata(keyMetadata))
	})
}

// WithMaxDictionarySize sets the maximum dictionary page size in bytes before falling back to plain encoding.
func WithMaxDictionarySize(size int64) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithMaxDictionarySize(size)) })
}

// WithPageSize sets the target uncompressed page size in bytes.
func WithPageSize(size int64) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithPageSize(size)) })
}

// WithPlaintextFooter writes encrypted files with a plaintext footer and HMAC signature.
func WithPlaintextFooter(enabled bool) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithPlaintextFooter(enabled)) })
}

// WithRowCopy deep-copies each written row so callers may reuse mutable row buffers safely.
func WithRowCopy(enabled bool) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithRowCopy(enabled)) })
}

// WithRowGroupSize sets the target uncompressed row group size in bytes.
func WithRowGroupSize(size int64) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithRowGroupSize(size)) })
}

// WithSortingColumns records sorting columns in row group metadata.
func WithSortingColumns(columns ...*format.SortingColumn) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithSortingColumns(columns...)) })
}

// WithSupplyAADPrefix omits AADPrefix from the file so readers must supply it explicitly.
func WithSupplyAADPrefix(enabled bool) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithSupplyAADPrefix(enabled)) })
}

// WithWriteCRC enables writing CRC32 checksums in page headers.
func WithWriteCRC(enabled bool) WriterOption {
	return writerOptFunc(func(dst *[]iwriter.WriterOption) { *dst = append(*dst, iwriter.WithWriteCRC(enabled)) })
}
