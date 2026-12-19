// Package parquet reads and writes Apache Parquet files.
package parquet

import "context"

// ReaderAtContext is an optional extension of io.ReaderAt that passes a context to reads, and must be
// safe for concurrent use. Without it, readers check ctx before each read but cannot interrupt one.
type ReaderAtContext interface {
	ReadAtContext(ctx context.Context, p []byte, off int64) (int, error)
}

// WriterContext is an optional extension of io.Writer that passes a context to writes. Without it,
// writers check ctx before each write but cannot interrupt one.
type WriterContext interface {
	WriteContext(ctx context.Context, p []byte) (int, error)
}

// CloserContext is an optional extension of io.Closer that passes a context to Close, with
// cancellation detached so cleanup still runs after an operation is canceled.
type CloserContext interface {
	CloseContext(ctx context.Context) error
}
