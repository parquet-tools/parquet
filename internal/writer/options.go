package writer

import (
	"fmt"
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/types"
)

const (
	// DefaultPageSize is the default target page size in bytes.
	DefaultPageSize = common.DefaultPageSize
	// DefaultRowGroupSize is the default target row group size in bytes.
	DefaultRowGroupSize = common.DefaultRowGroupSize
	// DefaultMaxDictionarySize is the default encoded dictionary value-byte limit.
	DefaultMaxDictionarySize = 1024 * 1024
)

// WriterOption is an opaque option for writer constructors such as NewParquetWriter, not for
// changing a writer already created.
type WriterOption interface {
	apply(*ParquetWriter)
}

type writerOptionFunc func(*ParquetWriter)

func (fn writerOptionFunc) apply(pw *ParquetWriter) {
	fn(pw)
}

// WithNP sets the number of goroutines for parallel processing. Default is 4.
func WithNP(np int64) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.np = np })
}

// WithPageSize sets the page size in bytes, at most math.MaxInt32. Default is 8KB.
func WithPageSize(size int64) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.pageSize = size })
}

// WithRowGroupSize ends a row group once its encoded, compressed pages reach size bytes, checked after each batch of rows. Default is 128MB.
func WithRowGroupSize(size int64) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.rowGroupSize = size })
}

// WithFlushThreshold encodes buffered rows once their estimated bytes reach size and ends a row group once its encoded pages do, each only where that is sooner than without it; it sets when the writer flushes, not how much memory it uses.
func WithFlushThreshold(size int64) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		pw.flushThreshold = size
		pw.flushThresholdSet = true
	})
}

// WithMaxDictionarySize limits encoded dictionary value bytes per column and row group.
func WithMaxDictionarySize(size int64) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.maxDictionarySize = size })
}

// WithBinaryMinMaxTruncateLength truncates unannotated binary and STRING bounds to a target length,
// which a STRING bound exceeds when no shorter valid UTF-8 bound exists; default none.
func WithBinaryMinMaxTruncateLength(length int) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		pw.binaryMinMaxTruncateLength = length
		pw.binaryMinMaxTruncateLengthSet = true
	})
}

// WithCompressionCodec sets the compression codec. Default is SNAPPY.
func WithCompressionCodec(ct format.CompressionCodec) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.compressionType = ct })
}

// WithCompressionLevel sets a codec's compression level; the constructor reports codecs without
// levels and invalid levels.
func WithCompressionLevel(codec format.CompressionCodec, level int) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		if pw.compressionLevels == nil {
			pw.compressionLevels = make(map[format.CompressionCodec]int)
		}
		pw.compressionLevels[codec] = level
	})
}

// WithCreatedBy sets the application identifier stored in the file footer.
func WithCreatedBy(createdBy string) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.createdBy = createdBy })
}

// WithDataPageVersion sets the data page version (1 or 2). Default is 1.
func WithDataPageVersion(v int32) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.dataPageVersion = v })
}

// WithWriteCRC enables or disables CRC32 page checksums. Default is false.
func WithWriteCRC(enabled bool) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) { pw.writeCRC = enabled })
}

// WithValueMode selects whether JSONWriter and CSVWriter read canonical text, the default, or raw
// physical values; ParquetWriter takes typed values.
func WithValueMode(m types.ValueMode) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		if !m.IsValid() {
			pw.optionErrors = append(pw.optionErrors, fmt.Errorf("WithValueMode: %w %d", types.ErrUnsupportedValueMode, int(m)))
			return
		}
		pw.valueOptions = append(pw.valueOptions, types.WithValueMode(m))
	})
}

// WithEnforceUTF8 validates text columns in typed and CSV rows and the entire JSON input.
func WithEnforceUTF8(enabled bool) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		pw.valueOptions = append(pw.valueOptions, types.WithEnforceUTF8(enabled))
	})
}

func formatOptionErrors(errs []error) string {
	parts := make([]string, 0, len(errs))
	for _, err := range errs {
		if err != nil {
			parts = append(parts, err.Error())
		}
	}
	return strings.Join(parts, "; ")
}

// optionErrorList reports the option errors as one message, each still matchable.
type optionErrorList []error

func (e optionErrorList) Error() string { return formatOptionErrors(e) }

func (e optionErrorList) Unwrap() []error { return e }
