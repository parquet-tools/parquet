package parquet

import (
	"context"
	"errors"
	"io"
	"iter"
	"reflect"

	"github.com/parquet-tools/parquet/internal/perr"
	ireader "github.com/parquet-tools/parquet/internal/reader"
)

var (
	_ io.Closer     = (*Reader[any])(nil)
	_ CloserContext = (*Reader[any])(nil)
)

// Reader reads typed Parquet rows of type T. Use Reader[any] for schema-less or runtime-schema reads.
type Reader[T any] struct {
	baseReader
	isAny     bool
	isPtr     bool
	elemType  reflect.Type
	batchSize int
	pending   []T
	eof       bool
}

// NewReader creates a row Reader[T] over r of byte length size using ctx; the caller retains ownership of r.
func NewReader[T any](ctx context.Context, r io.ReaderAt, size int64, opts ...ReaderOption) (*Reader[T], error) {
	cfg, schemaObj, isAny, isPtr, elemType, err := resolveReaderType[T](opts)
	if err != nil {
		return nil, err
	}
	pr, err := ireader.NewParquetReader(ctx, r, size, schemaObj, cfg.internalOpts...)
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

// OpenFile opens the local file at path and returns a Reader[T] that owns and closes it on Close.
func OpenFile[T any](ctx context.Context, path string, opts ...ReaderOption) (*Reader[T], error) {
	cfg, schemaObj, isAny, isPtr, elemType, err := resolveReaderType[T](opts)
	if err != nil {
		return nil, err
	}
	pr, err := ireader.OpenFile(ctx, path, schemaObj, cfg.internalOpts...)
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
			return nil, nil, false, false, nil, perr.Errorf(perr.ErrSchemaMismatch, "reader type %v must be a struct, pointer to struct, or any", typ)
		}
		elemType = typ.Elem()
	case typ.Kind() == reflect.Struct:
		elemType = typ
	default:
		return nil, nil, false, false, nil, perr.Errorf(perr.ErrSchemaMismatch, "reader type %v must be a struct, pointer to struct, or any", typ)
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
	if ctx == nil {
		return 0, perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if err := ctx.Err(); err != nil {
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

	if r.pr.HasFilter() {
		return r.readFiltered(ctx, dst, written)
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

func (r *Reader[T]) readFiltered(ctx context.Context, dst []T, written int) (int, error) {
	need := len(dst) - written
	gotVal, eof, err := r.pr.ReadFiltered(ctx, need, r.batchSize, r.elemType)
	if err != nil {
		return written, err
	}
	nGot := gotVal.Len()
	for i := range nGot {
		var row T
		switch {
		case r.isAny:
			row = any(gotVal.Index(i).Interface()).(T)
		case r.isPtr:
			elem := reflect.New(r.elemType)
			elem.Elem().Set(gotVal.Index(i))
			row = elem.Interface().(T)
		default:
			row = gotVal.Index(i).Interface().(T)
		}
		if written < len(dst) {
			dst[written] = row
			written++
		} else {
			r.pending = append(r.pending, row)
		}
	}
	if eof {
		r.eof = true
		if len(r.pending) == 0 && written < len(dst) {
			return written, io.EOF
		}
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

// Rows returns an iterator yielding rows one at a time in bounded batches.
// Breaking out of the range loop stops reading immediately; any already-fetched rows remain buffered for subsequent reads.
func (r *Reader[T]) Rows(ctx context.Context) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var zero T
		for {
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
		if len(r.pending) == 0 {
			r.pending = batch[:n]
		} else {
			combined := make([]T, 0, n+len(r.pending))
			combined = append(combined, batch[:n]...)
			combined = append(combined, r.pending...)
			r.pending = combined
		}
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// SkipRows advances the row cursor by num rows.
func (r *Reader[T]) SkipRows(ctx context.Context, num int64) error {
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if err := ctx.Err(); err != nil {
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
	if r.pr.HasFilter() {
		buf := make([]T, min(r.batchSize, int(min(num, int64(r.batchSize)))))
		for num > 0 {
			want := min(len(buf), int(min(num, int64(len(buf)))))
			n, err := r.Read(ctx, buf[:want])
			num -= int64(n)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
	return r.pr.SkipRows(ctx, num)
}

// Reset restarts the reader at row zero and clears ErrResetRequired.
func (r *Reader[T]) Reset(ctx context.Context) error {
	r.pending = nil
	r.eof = false
	return r.pr.Reset(ctx)
}
