package writer

import (
	"context"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/marshal"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// columnCompressorKey uniquely identifies a (codec, level) combination for sharing compressor instances.
type columnCompressorKey struct {
	codec format.CompressionCodec
	level int
}

// initBase sets up the ParquetWriter with defaults and applies and validates
// constructor options. It performs no IO so constructors can finish schema and
// schema-dependent validation before writing the magic header.
func (pw *ParquetWriter) initBase(ctx context.Context, w io.Writer, opts ...WriterOption) error {
	if err := pw.setContext(ctx); err != nil {
		return err
	}
	if common.IsNil(w) {
		return perr.Errorf(perr.ErrInvalidOption, "writer is nil")
	}
	pw.np = 4                                    // default parallel number
	pw.pageSize = common.DefaultPageSize         // 8K
	pw.rowGroupSize = common.DefaultRowGroupSize // 128M
	pw.flushThreshold = 0
	pw.flushThresholdSet = false
	pw.maxDictionarySize = DefaultMaxDictionarySize
	pw.binaryMinMaxTruncateLength = 0
	pw.binaryMinMaxTruncateLengthSet = false
	pw.compressionType = format.CompressionCodec_SNAPPY
	pw.compressionLevels = nil
	pw.compressor = nil
	pw.dataPageVersion = 1 // default to DATA_PAGE (V1)
	pw.offset = 4
	pw.valueOptions = nil
	pw.encryptionConfig = nil
	pw.encryptionState = nil
	pw.optionErrors = nil
	pw.PFile = w
	pw.pagesMapBuf = make(map[string][]*layout.Page)
	// DictRecs sync.Map zero value is ready to use
	pw.Footer = &WriterFooter{Version: 1}
	pw.columnIndexes = make([]*format.ColumnIndex, 0)
	pw.offsetIndexes = make([]*format.OffsetIndex, 0)
	// Some readers ignore statistics when created_by is missing or empty (PARQUET-251).
	pw.createdBy = "github.com/parquet-tools/parquet"
	// stopped starts true so that a partially-constructed writer (e.g. after
	// schema failure) rejects Write calls rather than panicking.
	pw.stopped = true

	// Apply constructor options.
	for _, opt := range opts {
		opt.apply(pw)
	}

	// Surface any errors recorded by options before IO so partial output is
	// impossible. Option-time errors carry full path/argument context.
	if len(pw.optionErrors) > 0 {
		return perr.Errorf(perr.ErrInvalidOption, "invalid writer options: %w", optionErrorList(pw.optionErrors))
	}

	// Validate options before any IO to avoid partial writes on invalid input.
	if strings.TrimSpace(pw.createdBy) == "" || !utf8.ValidString(pw.createdBy) {
		return perr.Errorf(perr.ErrInvalidOption, "WithCreatedBy: expected a nonblank UTF-8 string")
	}
	if pw.np <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithNP: value must be positive, got %d", pw.np)
	}
	if pw.pageSize <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithPageSize: value must be positive, got %d", pw.pageSize)
	}
	// Pages are cut by an int32 size, matching the page header's size fields.
	if pw.pageSize > math.MaxInt32 {
		return perr.Errorf(perr.ErrInvalidOption, "WithPageSize: value must not exceed %d, got %d", math.MaxInt32, pw.pageSize)
	}
	if pw.rowGroupSize <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithRowGroupSize: value must be positive, got %d", pw.rowGroupSize)
	}
	if pw.flushThresholdSet && pw.flushThreshold <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithFlushThreshold: value must be positive, got %d", pw.flushThreshold)
	}
	if pw.maxDictionarySize <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithMaxDictionarySize: value must be positive, got %d", pw.maxDictionarySize)
	}
	if pw.binaryMinMaxTruncateLengthSet && pw.binaryMinMaxTruncateLength <= 0 {
		return perr.Errorf(perr.ErrInvalidOption, "WithBinaryMinMaxTruncateLength: value must be positive, got %d", pw.binaryMinMaxTruncateLength)
	}
	if pw.dataPageVersion != 1 && pw.dataPageVersion != 2 {
		return perr.Errorf(perr.ErrInvalidOption, "WithDataPageVersion: value must be 1 or 2, got %d", pw.dataPageVersion)
	}
	if len(pw.compressionLevels) > 0 {
		opts := make([]compress.CompressorOption, 0, len(pw.compressionLevels))
		for codec, level := range pw.compressionLevels {
			opts = append(opts, compress.WithCompressionLevel(codec, level))
		}
		c, err := compress.NewCompressor(opts...)
		if err != nil {
			return fmt.Errorf("WithCompressionLevel: %w", err)
		}
		pw.compressor = c
	}
	if pw.encryptionConfig != nil {
		state, err := newEncryptionState(ctx, *pw.encryptionConfig)
		if err != nil {
			return fmt.Errorf("init encryption state: %w", err)
		}
		pw.encryptionState = state
	}

	return nil
}

func (pw *ParquetWriter) writeMagicHeader() error {
	magic := common.MagicBytes
	if pw.encryptionState != nil && !pw.encryptionState.plaintextFooter {
		magic = common.MagicBytesEncrypted
	}
	_, err := pw.write([]byte(magic))
	return err
}

// buildColumnCompressors creates per-column compressors for columns that specify
// an explicit compression level in their tag (e.g. compression=ZSTD:3).
// Columns sharing the same (codec, level) pair reuse the same compressor instance.
func (pw *ParquetWriter) buildColumnCompressors() error {
	pw.columnCompressors = nil
	if pw.SchemaHandler == nil {
		return nil
	}

	shared := make(map[columnCompressorKey]*compress.Compressor)
	for name, idx := range pw.SchemaHandler.MapIndex {
		info := pw.SchemaHandler.Infos[idx]
		if info == nil || info.CompressionCodec == nil || info.CompressionLevel == nil {
			continue
		}
		k := columnCompressorKey{*info.CompressionCodec, *info.CompressionLevel}
		if _, exists := shared[k]; !exists {
			c, err := compress.NewCompressor(compress.WithCompressionLevel(k.codec, k.level))
			if err != nil {
				return fmt.Errorf("build column compressor for %s level %d: %w", k.codec, k.level, err)
			}
			shared[k] = c
		}
		if pw.columnCompressors == nil {
			pw.columnCompressors = make(map[string]*compress.Compressor)
		}
		k2 := columnCompressorKey{*info.CompressionCodec, *info.CompressionLevel}
		pw.columnCompressors[name] = shared[k2]
	}
	return nil
}

func (pw *ParquetWriter) compressorForColumn(name string) *compress.Compressor {
	if pw.columnCompressors != nil {
		if c, ok := pw.columnCompressors[name]; ok {
			return c
		}
	}
	return pw.compressor
}

// NewParquetWriter creates a parquet writer over w and uses ctx for initialization, including writing the magic header; the caller retains ownership of w.
func NewParquetWriter(ctx context.Context, w io.Writer, obj any, opts ...WriterOption) (*ParquetWriter, error) {
	res := new(ParquetWriter)
	if err := res.initBase(ctx, w, opts...); err != nil {
		return nil, fmt.Errorf("init writer base: %w", err)
	}

	var err error
	switch v := obj.(type) {
	case nil:
		// The caller can supply the schema later with SetSchemaHandlerFromJSON.
	case string:
		res.SchemaHandler, err = schema.NewSchemaHandlerFromJSON(v)
		if err != nil {
			return nil, fmt.Errorf("set schema from JSON: %w", err)
		}
	case *schema.SchemaHandler:
		res.SchemaHandler, err = schema.NewSchemaHandlerFromSchemaHandler(v)
	case []*format.SchemaElement:
		res.SchemaHandler, err = schema.NewSchemaHandlerFromSchemaList(v)
	default:
		res.SchemaHandler, err = schema.NewSchemaHandlerFromStruct(obj)
		if err == nil {
			if err = validateOptionalFields(reflect.TypeOf(obj), nil); err != nil {
				return nil, fmt.Errorf("validate schema: %w", err)
			}
		}
	}
	if err != nil {
		return nil, perr.Errorf(perr.ErrSchemaMismatch, "build schema handler: %w", err)
	}
	switch obj.(type) {
	case *schema.SchemaHandler, []*format.SchemaElement:
		res.SchemaHandler.PrepareForWrite()
	}
	if err = res.start(); err != nil {
		return nil, err
	}
	return res, nil
}

// start writes the header and enables writes after schema setup succeeds.
func (pw *ParquetWriter) start() error {
	if err := pw.initSchema(); err != nil {
		return err
	}
	if err := pw.writeMagicHeader(); err != nil {
		return fmt.Errorf("write magic header: %w", err)
	}
	pw.stopped = false
	return nil
}

// initSchema configures the footer and writer options that depend on the schema.
func (pw *ParquetWriter) initSchema() error {
	if pw.SchemaHandler != nil {
		// A fresh slice, so a caller holding the previous footer schema never sees a rejected one.
		pw.Footer.Schema = slices.Clone(pw.SchemaHandler.SchemaElements)
	}
	if err := pw.validateSchemaForWrite(); err != nil {
		return fmt.Errorf("validate schema: %w", err)
	}
	if err := pw.buildColumnCompressors(); err != nil {
		return fmt.Errorf("build column compressors: %w", err)
	}
	if err := pw.validateSortingColumns(); err != nil {
		return fmt.Errorf("validate sorting columns: %w", err)
	}
	if err := pw.initBloomFilters(); err != nil {
		return fmt.Errorf("init bloom filters: %w", err)
	}
	if err := pw.validateEncryptionColumnKeys(); err != nil {
		return fmt.Errorf("validate encryption column keys: %w", err)
	}
	if pw.SchemaHandler != nil {
		enc, err := marshal.NewRowEncoder(pw.SchemaHandler, pw.valueOptions...)
		if err != nil {
			return fmt.Errorf("compile row encoder: %w", err)
		}
		pw.rowEncoder = enc
	}
	pw.encodingsValidated = false
	return nil
}
