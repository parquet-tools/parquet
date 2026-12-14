package parquet

import (
	"context"
	"io"

	iwriter "github.com/parquet-tools/parquet/internal/writer"
	"github.com/parquet-tools/parquet/source"
)

// JSONWriter writes JSON-encoded rows against a JSON Parquet schema.
type JSONWriter struct {
	baseWriter
	jw *iwriter.JSONWriter
}

// NewJSONWriter creates a JSONWriter over a ParquetFileWriter using ctx.
func NewJSONWriter(ctx context.Context, jsonSchema string, pfile source.ParquetFileWriter, opts ...WriterOption) (*JSONWriter, error) {
	jw, err := iwriter.NewJSONWriter(ctx, jsonSchema, pfile, buildWriterConfig(opts).internalOpts...)
	if err != nil {
		return nil, err
	}
	return &JSONWriter{baseWriter: baseWriter{pw: &jw.ParquetWriter}, jw: jw}, nil
}

// NewJSONWriterFromWriter creates a JSONWriter over an io.Writer using ctx.
func NewJSONWriterFromWriter(ctx context.Context, jsonSchema string, w io.Writer, opts ...WriterOption) (*JSONWriter, error) {
	jw, err := iwriter.NewJSONWriterFromWriter(ctx, jsonSchema, w, buildWriterConfig(opts).internalOpts...)
	if err != nil {
		return nil, err
	}
	return &JSONWriter{baseWriter: baseWriter{pw: &jw.ParquetWriter}, jw: jw}, nil
}

// Write decodes and buffers one JSON row (string or []byte) using ctx.
func (w *JSONWriter) Write(ctx context.Context, row any) error {
	return w.jw.Write(ctx, row)
}
