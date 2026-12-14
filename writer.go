package parquet

import (
	"context"
	"fmt"
	"io"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
	"github.com/parquet-tools/parquet/source"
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
type EncryptionAlgorithm = iwriter.EncryptionAlgorithm

const (
	// EncryptionAESGCMV1 uses AES-GCM for every encrypted module.
	EncryptionAESGCMV1 EncryptionAlgorithm = iwriter.EncryptionAESGCMV1
	// EncryptionAESGCMCTRV1 uses AES-GCM for metadata and AES-CTR for data pages.
	EncryptionAESGCMCTRV1 EncryptionAlgorithm = iwriter.EncryptionAESGCMCTRV1
)

// EncryptionColumnKey configures a column encryption key and optional key metadata.
type EncryptionColumnKey = iwriter.EncryptionColumnKey

// EncryptionConfig configures Parquet modular encryption for writer output.
type EncryptionConfig = iwriter.EncryptionConfig

// ColumnEncryptionOption configures encryption for a single column.
type ColumnEncryptionOption = iwriter.ColumnEncryptionOption

var (
	// ColumnFooterKey encrypts a column with the footer key.
	ColumnFooterKey = iwriter.ColumnFooterKey
	// ColumnKey encrypts a column with an explicit key and optional metadata.
	ColumnKey = iwriter.ColumnKey
	// ColumnKeyByMetadata resolves a column encryption key through KeyRetriever.
	ColumnKeyByMetadata = iwriter.ColumnKeyByMetadata
)

var (
	_ io.Closer = (*Writer[any])(nil)
	_ io.Closer = (*CSVWriter)(nil)
	_ io.Closer = (*JSONWriter)(nil)
)

// baseWriter holds shared metadata, flush, and close methods for Writer, CSVWriter, and JSONWriter.
type baseWriter struct {
	pw *iwriter.ParquetWriter
}

// Footer returns the Parquet FileMetaData being constructed by the writer.
func (b *baseWriter) Footer() *format.FileMetaData {
	return b.pw.Footer
}

// Schema returns the SchemaHandler describing the writer's Parquet schema.
func (b *baseWriter) Schema() *SchemaHandler {
	return b.pw.SchemaHandler
}

// Flush flushes all buffered rows as a new row group using ctx.
func (b *baseWriter) Flush(ctx context.Context) error {
	return b.pw.Flush(ctx, true)
}

// Close flushes pending rows and writes the Parquet footer; the caller still closes the underlying file.
func (b *baseWriter) Close() error {
	return b.pw.WriteStop(context.Background())
}

// CloseContext flushes pending rows and writes the Parquet footer, reporting ctx cancellation after finishing.
func (b *baseWriter) CloseContext(ctx context.Context) error {
	return b.pw.WriteStop(ctx)
}

// Writer writes typed Parquet rows of type T: a struct, pointer to struct, or any with WithSchema or SetSchemaFromJSON.
type Writer[T any] struct {
	baseWriter
}

// NewWriter creates a typed Writer[T] over pFile using ctx; the caller retains ownership of pFile.
func NewWriter[T any](ctx context.Context, pFile source.ParquetFileWriter, opts ...WriterOption) (*Writer[T], error) {
	cfg := buildWriterConfig(opts)
	schemaObj, err := resolveWriterType[T](cfg)
	if err != nil {
		return nil, err
	}
	pw, err := iwriter.NewParquetWriter(ctx, pFile, schemaObj, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &Writer[T]{baseWriter: baseWriter{pw: pw}}, nil
}

// NewWriterFromWriter creates a typed Writer[T] over w using ctx; the caller retains ownership of w.
func NewWriterFromWriter[T any](ctx context.Context, w io.Writer, opts ...WriterOption) (*Writer[T], error) {
	cfg := buildWriterConfig(opts)
	schemaObj, err := resolveWriterType[T](cfg)
	if err != nil {
		return nil, err
	}
	pw, err := iwriter.NewParquetWriterFromWriter(ctx, w, schemaObj, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &Writer[T]{baseWriter: baseWriter{pw: pw}}, nil
}

// Write buffers one row using ctx.
func (w *Writer[T]) Write(ctx context.Context, row T) error {
	return w.pw.Write(ctx, any(row))
}

// SetSchemaFromJSON sets or replaces the schema before any row is written; a rejected schema leaves the writer unchanged.
func (w *Writer[T]) SetSchemaFromJSON(jsonSchema string) error {
	return w.pw.SetSchemaHandlerFromJSON(jsonSchema)
}

func resolveWriterType[T any](cfg *writerConfig) (any, error) {
	t := reflect.TypeFor[T]()
	if t.Kind() == reflect.Interface && t.NumMethod() == 0 {
		if cfg.hasSchema {
			return cfg.schemaObj, nil
		}
		return nil, nil
	}
	elem := t
	if elem.Kind() == reflect.Pointer {
		elem = elem.Elem()
	}
	if elem.Kind() != reflect.Struct {
		return nil, fmt.Errorf("writer type %v must be a struct, pointer to struct, or any", t)
	}
	if cfg.hasSchema {
		return cfg.schemaObj, nil
	}
	return reflect.New(elem).Interface(), nil
}
