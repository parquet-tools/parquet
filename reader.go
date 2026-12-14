package parquet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"reflect"

	ireader "github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/source"
)

var _ io.Closer = (*Reader[any])(nil)

// CRCMode controls page CRC validation when reading Parquet files.
type CRCMode = ireader.CRCMode

const (
	// CRCIgnore skips all CRC validation.
	CRCIgnore CRCMode = ireader.CRCIgnore
	// CRCAuto validates CRC when present in the page header.
	CRCAuto CRCMode = ireader.CRCAuto
	// CRCStrict requires a valid CRC on every page.
	CRCStrict CRCMode = ireader.CRCStrict
)

// ColumnBufferType reads and buffers values for a single Parquet column.
type ColumnBufferType = ireader.ColumnBufferType

// PageHeaderInfo describes a Parquet page header and its file offset.
type PageHeaderInfo = ireader.PageHeaderInfo

var (
	// ErrColumnKeyRequired reports a missing decryption key for an encrypted column.
	ErrColumnKeyRequired = ireader.ErrColumnKeyRequired
	// ErrResetRequired reports a read or skip blocked until Reset or SetSchemaFromJSON.
	ErrResetRequired = ireader.ErrResetRequired

	// NewColumnBuffer opens a single column buffer for low-level column reading.
	NewColumnBuffer = ireader.NewColumnBuffer
	// DecodeDictionaryPage decodes raw dictionary page values.
	DecodeDictionaryPage = ireader.DecodeDictionaryPage
	// FormatJSONMapKey formats a Parquet map key as a JSON object key string.
	FormatJSONMapKey = ireader.FormatJSONMapKey
	// ReadPageData reads raw page bytes from a seekable reader.
	ReadPageData = ireader.ReadPageData
	// ExtractPageHeaderInfo builds a PageHeaderInfo summary from a Thrift page header.
	ExtractPageHeaderInfo = ireader.ExtractPageHeaderInfo
)

// Reader reads typed Parquet rows of type T. T may be a struct, pointer to struct, or any.
type Reader[T any] struct {
	baseReader
	isAny     bool
	isPtr     bool
	elemType  reflect.Type
	batchSize int
	pending   []T
	eof       bool
}

// NewReader creates a row Reader[T] over pFile using ctx; the caller retains ownership of pFile.
func NewReader[T any](ctx context.Context, pFile source.ParquetFileReader, opts ...ReaderOption) (*Reader[T], error) {
	return newReader[T](opts, func(schemaObj any, internalOpts []ireader.ReaderOption) (*ireader.ParquetReader, error) {
		return ireader.NewParquetReader(ctx, pFile, schemaObj, internalOpts...)
	})
}

// OpenFile opens the local Parquet file at path and returns a Reader[T] that closes it on Close.
func OpenFile[T any](ctx context.Context, path string, opts ...ReaderOption) (*Reader[T], error) {
	return newReader[T](opts, func(schemaObj any, internalOpts []ireader.ReaderOption) (*ireader.ParquetReader, error) {
		return ireader.OpenFile(ctx, path, schemaObj, internalOpts...)
	})
}

// newReader resolves T and opts before open builds the internal reader, so a rejected T never opens a file.
func newReader[T any](opts []ReaderOption, open func(any, []ireader.ReaderOption) (*ireader.ParquetReader, error)) (*Reader[T], error) {
	cfg, schemaObj, isAny, isPtr, elemType, err := resolveReaderType[T](opts)
	if err != nil {
		return nil, err
	}
	pr, err := open(schemaObj, cfg.internalOpts)
	if err != nil {
		return nil, err
	}
	return &Reader[T]{
		baseReader: baseReader{pr: pr},
		isAny:      isAny,
		isPtr:      isPtr,
		elemType:   elemType,
		batchSize:  cfg.batchSize,
	}, nil
}

func resolveReaderType[T any](opts []ReaderOption) (*readerConfig, any, bool, bool, reflect.Type, error) {
	cfg, err := buildReaderConfig(opts)
	if err != nil {
		return nil, nil, false, false, nil, err
	}
	typ := reflect.TypeFor[T]()
	isAny := typ.Kind() == reflect.Interface && typ.NumMethod() == 0
	isPtr := !isAny && typ.Kind() == reflect.Pointer
	var elemType reflect.Type
	switch {
	case isAny:
		// Schema-less (nil) or runtime schema via WithSchema.
	case isPtr:
		if typ.Elem().Kind() != reflect.Struct {
			return nil, nil, false, false, nil, fmt.Errorf("reader type %v must be a struct, pointer to struct, or any", typ)
		}
		elemType = typ.Elem()
	case typ.Kind() == reflect.Struct:
		elemType = typ
	default:
		return nil, nil, false, false, nil, fmt.Errorf("reader type %v must be a struct, pointer to struct, or any", typ)
	}

	var schemaObj any
	if cfg.hasSchema {
		schemaObj = cfg.schemaObj
	} else if elemType != nil {
		schemaObj = reflect.New(elemType).Interface()
	}
	return cfg, schemaObj, isAny, isPtr, elemType, nil
}

// Read reads up to len(dst) rows into dst and returns the number of rows read.
// When fewer than len(dst) rows remain, Read returns (n, io.EOF).
func (r *Reader[T]) Read(ctx context.Context, dst []T) (int, error) {
	if err := r.checkOpen(ctx); err != nil {
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}

	written := 0
	if len(r.pending) > 0 {
		n := copy(dst, r.pending)
		r.pending = r.pending[n:]
		written += n
		if written == len(dst) {
			return written, nil
		}
	}
	if r.eof {
		return written, io.EOF
	}

	n, err := r.readRaw(ctx, dst[written:])
	written += n
	if err != nil {
		return written, err
	}
	if written < len(dst) {
		r.eof = true
		return written, io.EOF
	}
	return written, nil
}

func (r *Reader[T]) readRaw(ctx context.Context, dst []T) (int, error) {
	if r.isAny {
		rows, err := r.pr.ReadByNumber(ctx, len(dst))
		if err != nil {
			return 0, err
		}
		for i, row := range rows {
			dst[i] = any(row).(T)
		}
		return len(rows), nil
	}
	if r.isPtr {
		sliceVal := reflect.MakeSlice(reflect.SliceOf(r.elemType), len(dst), len(dst))
		ptrVal := reflect.New(sliceVal.Type())
		ptrVal.Elem().Set(sliceVal)
		if err := r.pr.Read(ctx, ptrVal.Interface()); err != nil {
			return 0, err
		}
		got := ptrVal.Elem()
		for i := range got.Len() {
			elem := reflect.New(r.elemType)
			elem.Elem().Set(got.Index(i))
			dst[i] = elem.Interface().(T)
		}
		return got.Len(), nil
	}

	slice := dst
	if err := r.pr.Read(ctx, &slice); err != nil {
		return 0, err
	}
	return len(slice), nil
}

// Rows yields rows one at a time from bounded batches; breaking out, cancelling ctx, or closing the reader stops it, and fetched rows stay buffered for the next read.
func (r *Reader[T]) Rows(ctx context.Context) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var zero T
		for {
			if err := r.checkOpen(ctx); err != nil {
				yield(zero, err)
				return
			}
			if len(r.pending) == 0 {
				if err := r.fillPending(ctx); err != nil {
					yield(zero, err)
					return
				}
				if len(r.pending) == 0 {
					return
				}
			}
			row := r.pending[0]
			r.pending = r.pending[1:]
			if !yield(row, nil) {
				return
			}
		}
	}
}

func (r *Reader[T]) fillPending(ctx context.Context) error {
	if r.eof {
		return nil
	}
	batch := make([]T, r.batchSize)
	n, err := r.Read(ctx, batch)
	if n > 0 {
		r.pending = batch[:n]
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// SkipRows advances the row cursor by num rows.
func (r *Reader[T]) SkipRows(ctx context.Context, num int64) error {
	if err := r.checkOpen(ctx); err != nil {
		return err
	}
	if num <= 0 {
		return nil
	}
	if len(r.pending) > 0 {
		if int64(len(r.pending)) >= num {
			r.pending = r.pending[num:]
			return nil
		}
		num -= int64(len(r.pending))
		r.pending = nil
	}
	if r.eof {
		return nil
	}
	return r.pr.SkipRows(ctx, num)
}

// Reset restarts the reader at row zero and clears ErrResetRequired.
func (r *Reader[T]) Reset(ctx context.Context) error {
	if err := r.checkOpen(ctx); err != nil {
		return err
	}
	if err := r.pr.Reset(ctx); err != nil {
		// A reset that fails after it starts loses the position, so later reads must reach the blocked reader.
		if errors.Is(err, ErrResetRequired) {
			r.pending = nil
			r.eof = false
		}
		return err
	}
	r.pending = nil
	r.eof = false
	return nil
}

// SetSchemaFromJSON installs a new JSON schema on the reader and restarts at row zero.
func (r *Reader[T]) SetSchemaFromJSON(jsonSchema string) error {
	if r.closed {
		return errReaderClosed
	}
	if err := r.pr.SetSchemaHandlerFromJSON(jsonSchema); err != nil {
		return err
	}
	r.pending = nil
	r.eof = false
	return nil
}

// Close is CloseContext with context.Background().
func (r *Reader[T]) Close() error {
	return r.CloseContext(context.Background())
}

// CloseContext drops the buffered rows, releases internal buffers and cloned column-file handles, and closes a file opened by OpenFile, then reports ctx cancellation; later reads, skips, and resets fail and later closes return nil.
func (r *Reader[T]) CloseContext(ctx context.Context) error {
	err := r.baseReader.CloseContext(ctx)
	if r.closed {
		r.pending = nil
	}
	return err
}

// ConvertToJSONFriendly recursively converts decoded Parquet rows into JSON-friendly values.
func ConvertToJSONFriendly(data any, schemaHandler *SchemaHandler, opts ...JSONConvertOption) (any, error) {
	return ireader.ConvertToJSONFriendly(data, schemaHandler, collectJSONConvertOpts(opts)...)
}
