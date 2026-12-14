package parquet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
	"github.com/parquet-tools/parquet/schema"
)

type baseWriter struct {
	pw          *iwriter.ParquetWriter
	ownedCloser io.Closer
}

// Footer returns the Parquet FileMetaData being constructed by the writer.
func (b *baseWriter) Footer() *format.FileMetaData {
	return b.pw.Footer
}

// Schema returns the SchemaHandler describing the writer's Parquet schema.
func (b *baseWriter) Schema() *schema.SchemaHandler {
	return b.pw.SchemaHandler
}

// Flush flushes all buffered rows as a new row group using ctx.
func (b *baseWriter) Flush(ctx context.Context) error {
	return b.pw.Flush(ctx, true)
}

// SetDistinctCount sets a caller-supplied distinct count for column on the row group currently
// being buffered. Counts are cleared after each row group is flushed, override any
// dictionary-derived count, and are suppressed when the column sets omitstats=true.
func (b *baseWriter) SetDistinctCount(column string, count int64) error {
	return b.pw.SetDistinctCount(column, count)
}

// Close flushes pending rows, writes the Parquet footer, and closes any file owned by the writer.
func (b *baseWriter) Close(ctx context.Context) error {
	stopErr := b.pw.WriteStop(ctx)
	var closeErr error
	if b.ownedCloser != nil {
		closer := b.ownedCloser
		b.ownedCloser = nil
		closeCtx := context.Background()
		if ctx != nil {
			closeCtx = context.WithoutCancel(ctx)
		}
		closeErr = pio.Close(closeCtx, closer)
	}
	return errors.Join(stopErr, closeErr)
}

// Writer writes Parquet rows of type T. T may be a struct type, a pointer to a struct type,
// or any (using WithSchema or SetSchemaFromJSON for dynamic schemas).
//
// A Writer must not be used concurrently by multiple goroutines. Callers must serialize all
// operations; WithNP controls internal parallelism only.
type Writer[T any] struct {
	baseWriter
	isAny bool
}

// NewWriter creates a typed Parquet writer over w using ctx; the caller retains ownership of w.
func NewWriter[T any](ctx context.Context, w io.Writer, opts ...WriterOption) (*Writer[T], error) {
	cfg, err := buildWriterConfig(opts)
	if err != nil {
		return nil, err
	}
	schemaObj, isAny, err := resolveWriterType[T](cfg)
	if err != nil {
		return nil, err
	}
	pw, err := iwriter.NewParquetWriter(ctx, w, schemaObj, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &Writer[T]{
		baseWriter: baseWriter{pw: pw},
		isAny:      isAny,
	}, nil
}

// CreateFile creates the local file at path and returns a typed Writer that owns and closes it on Close.
func CreateFile[T any](ctx context.Context, path string, opts ...WriterOption) (*Writer[T], error) {
	f, err := createLocalFile(ctx, path)
	if err != nil {
		return nil, err
	}
	w, err := NewWriter[T](ctx, f, opts...)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	w.ownedCloser = f
	return w, nil
}

// Write converts and buffers one row using ctx. If row cannot be converted, Write returns a
// *RowError without altering the writer's buffered state so subsequent writes may continue.
func (w *Writer[T]) Write(ctx context.Context, row T) error {
	var err error
	if w.isAny {
		err = w.pw.Write(ctx, any(row))
	} else {
		err = w.pw.WriteValue(ctx, reflect.ValueOf(&row).Elem())
	}
	return wrapRowError(err)
}

// SetSchemaFromJSON sets or replaces the schema before any row is written; a rejected schema leaves the writer unchanged.
func (w *Writer[T]) SetSchemaFromJSON(jsonSchema string) error {
	return w.pw.SetSchemaHandlerFromJSON(jsonSchema)
}

func resolveWriterType[T any](cfg *writerConfig) (schemaObj any, isAny bool, err error) {
	t := reflect.TypeFor[T]()
	if t.Kind() == reflect.Interface && t.NumMethod() == 0 {
		if cfg.hasSchema {
			return cfg.schemaObj, true, nil
		}
		return nil, true, nil
	}
	elem := t
	if elem.Kind() == reflect.Pointer {
		elem = elem.Elem()
	}
	if elem.Kind() != reflect.Struct {
		return nil, false, perr.Errorf(perr.ErrSchemaMismatch, "Writer type parameter must be a struct, pointer to struct, or any, got %s", t)
	}
	if cfg.hasSchema {
		return cfg.schemaObj, false, nil
	}
	return reflect.New(elem).Interface(), false, nil
}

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
