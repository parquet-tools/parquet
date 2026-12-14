package writer

import (
	"context"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// JSONWriter writes JSON-schema-defined data to parquet files.
//
// A JSONWriter must not be used by multiple goroutines concurrently. Callers
// must serialize all operations on an instance. WithNP controls internal
// parallelism and does not make concurrent method calls safe.
type JSONWriter struct {
	ParquetWriter
}

// NewJSONWriter creates a JSONWriter from a JSON schema string over w using ctx; the caller retains ownership of w.
func NewJSONWriter(ctx context.Context, jsonSchema string, w io.Writer, opts ...WriterOption) (*JSONWriter, error) {
	res := new(JSONWriter)
	if err := res.initBase(ctx, w, opts...); err != nil {
		return nil, fmt.Errorf("init JSON writer base: %w", err)
	}

	var err error
	res.SchemaHandler, err = schema.NewSchemaHandlerFromJSON(jsonSchema)
	if err != nil {
		return nil, fmt.Errorf("create schema from JSON: %w", err)
	}
	if err = res.start(); err != nil {
		return nil, err
	}
	return res, nil
}

// Write decodes and buffers one JSON row (string or []byte) using ctx.
func (w *JSONWriter) Write(ctx context.Context, src any) error {
	if err := w.setContext(ctx); err != nil {
		return err
	}
	if err := w.checkWritable(); err != nil {
		return err
	}
	if err := w.ensureEncodingsValidated(); err != nil {
		return err
	}
	if err := w.rowEncoder.AppendJSON(src, w.valueOptions...); err != nil {
		return &perr.RowError{Row: w.rowsAccepted, Err: err}
	}
	w.rowsAccepted++
	return w.maybeAutoFlush(ctx)
}
