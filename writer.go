package parquet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
	"github.com/parquet-tools/parquet/internal/schema"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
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
	pw        *iwriter.ParquetWriter
	ownedFile io.Closer // opened by CreateFile, CreateCSVFile, or CreateJSONFile
}

// WriterFooter is a snapshot of writer metadata excluding created_by.
type WriterFooter = iwriter.WriterFooter

// Footer returns a deep copy of the current file metadata.
func (b *baseWriter) Footer() *WriterFooter {
	return common.CloneMetadata(b.pw.Footer)
}

// Schema returns an independent copy of the schema, or nil before a schema is set.
func (b *baseWriter) Schema() *SchemaHandler {
	return schema.Snapshot(b.pw.SchemaHandler)
}

// SetKeyValueMetadata replaces file-level metadata with a copy of entries, or clears it for nil or empty input.
func (b *baseWriter) SetKeyValueMetadata(entries []*format.KeyValue) error {
	if b.pw.Stopped() {
		return perr.ErrWriterClosed
	}
	return replaceKeyValueMetadata(&b.pw.Footer.KeyValueMetadata, entries)
}

// SetColumnKeyValueMetadata replaces metadata on one flushed chunk by zero-based row group and column chunk indexes.
func (b *baseWriter) SetColumnKeyValueMetadata(rowGroupIndex, columnChunkIndex int32, entries []*format.KeyValue) error {
	if b.pw.Stopped() {
		return perr.ErrWriterClosed
	}
	groups := b.pw.Footer.RowGroups
	if rowGroupIndex < 0 || int(rowGroupIndex) >= len(groups) {
		return perr.Errorf(perr.ErrInvalidOption, "row group index %d out of range for %d flushed row groups", rowGroupIndex, len(groups))
	}
	columns := groups[rowGroupIndex].Columns
	if columnChunkIndex < 0 || int(columnChunkIndex) >= len(columns) {
		return perr.Errorf(perr.ErrInvalidOption, "column index %d out of range for %d columns", columnChunkIndex, len(columns))
	}
	return replaceKeyValueMetadata(&columns[columnChunkIndex].MetaData.KeyValueMetadata, entries)
}

func replaceKeyValueMetadata(dst *[]*format.KeyValue, entries []*format.KeyValue) error {
	for i, entry := range entries {
		if entry == nil {
			return perr.Errorf(perr.ErrInvalidOption, "nil key-value metadata entry at index %d", i)
		}
	}
	if len(entries) == 0 {
		entries = nil
	}
	*dst = common.CloneMetadata(entries)
	return nil
}

// Flush flushes all buffered rows as a new row group using ctx.
func (b *baseWriter) Flush(ctx context.Context) error {
	return b.pw.Flush(ctx, true)
}

// SetDistinctCount sets the distinct count of the leaf column at index in Schema() for the open row group, until an automatic or explicit flush.
func (b *baseWriter) SetDistinctCount(index int32, count int64) error {
	return b.pw.SetDistinctCount(index, count)
}

// Close is CloseContext with context.Background().
func (b *baseWriter) Close() error {
	return b.CloseContext(context.Background())
}

// CloseContext flushes pending rows and writes the footer, reporting ctx cancellation after finishing; it closes only a file the writer created.
func (b *baseWriter) CloseContext(ctx context.Context) error {
	err := b.pw.WriteStop(ctx)
	// A deferred schema can still be supplied after a premature close.
	if b.ownedFile == nil || !b.pw.Stopped() {
		return err
	}
	f := b.ownedFile
	b.ownedFile = nil
	return errors.Join(err, pio.Close(context.WithoutCancel(ctx), f))
}

// createLocalFile creates or truncates the file at path for a writer that owns it.
func createLocalFile(ctx context.Context, path string) (*os.File, error) {
	if ctx == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create file %q: %w", path, err)
	}
	return f, nil
}

// Writer writes typed Parquet rows of type T: a struct, pointer to struct, or any with WithSchema or SetSchemaFromJSON.
type Writer[T any] struct {
	baseWriter
}

// NewWriter creates a typed Writer[T] over w using ctx; the caller retains ownership of w.
func NewWriter[T any](ctx context.Context, w io.Writer, opts ...WriterOption) (*Writer[T], error) {
	cfg := buildWriterConfig(opts)
	schemaObj, err := resolveWriterType[T](cfg)
	if err != nil {
		return nil, err
	}
	pw, err := iwriter.NewParquetWriter(ctx, w, schemaObj, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &Writer[T]{baseWriter: baseWriter{pw: pw}}, nil
}

// CreateFile creates or truncates the local file at path and returns a Writer[T] that closes it on Close.
func CreateFile[T any](ctx context.Context, path string, opts ...WriterOption) (*Writer[T], error) {
	// Resolving T first keeps a rejected type from truncating the file.
	if _, err := resolveWriterType[T](buildWriterConfig(opts)); err != nil {
		return nil, err
	}
	f, err := createLocalFile(ctx, path)
	if err != nil {
		return nil, err
	}
	w, err := NewWriter[T](ctx, f, opts...)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	w.ownedFile = f
	return w, nil
}

// Write accepts one row before any automatic flush.
func (w *Writer[T]) Write(ctx context.Context, row T) error {
	return w.pw.Write(ctx, any(row))
}

// SetSchemaFromJSON sets or replaces the schema before any row is written; a rejected schema leaves the writer unchanged, and an accepted one needs indexes looked up again.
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
		return nil, perr.Errorf(perr.ErrSchemaMismatch, "writer type %v must be a struct, pointer to struct, or any", t)
	}
	if cfg.hasSchema {
		return cfg.schemaObj, nil
	}
	return reflect.New(elem).Interface(), nil
}
