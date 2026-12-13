// Package parquet provides core Apache Parquet I/O interfaces.
package parquet

import "context"

// ReaderAtContext is an optional extension of io.ReaderAt that propagates
// context cancellation and deadlines to positional reads.
//
// Implementations must be safe for concurrent calls from multiple goroutines.
// Readers built on an io.ReaderAt that does not implement ReaderAtContext check
// ctx before each read, but cannot interrupt an in-flight call.
type ReaderAtContext interface {
	ReadAtContext(ctx context.Context, p []byte, off int64) (int, error)
}

// WriterContext is an optional extension of io.Writer that propagates context
// cancellation and deadlines to writes.
//
// Writers built on an io.Writer that does not implement WriterContext check ctx
// before each write, but cannot interrupt an in-flight call.
type WriterContext interface {
	WriteContext(ctx context.Context, p []byte) (int, error)
}

// CloserContext is an optional extension of io.Closer that propagates context
// values to close operations.
//
// Callers detach cancellation when closing so cleanup still releases resources
// and flushes final state after an operation is canceled.
type CloserContext interface {
	CloseContext(ctx context.Context) error
}
