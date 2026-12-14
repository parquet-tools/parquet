package parquet

import (
	"context"
	"errors"
	"io"

	iwriter "github.com/parquet-tools/parquet/internal/writer"
)

// JSONWriter writes JSON-encoded rows against a JSON Parquet schema.
//
// A JSONWriter must not be used concurrently by multiple goroutines. Callers must serialize all
// operations; WithNP controls internal parallelism only.
type JSONWriter struct {
	baseWriter
	jw *iwriter.JSONWriter
}

// NewJSONWriter creates a JSONWriter from jsonSchema over w using ctx; the caller retains ownership of w.
func NewJSONWriter(ctx context.Context, jsonSchema string, w io.Writer, opts ...WriterOption) (*JSONWriter, error) {
	cfg, err := buildWriterConfig(opts)
	if err != nil {
		return nil, err
	}
	jw, err := iwriter.NewJSONWriter(ctx, jsonSchema, w, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &JSONWriter{
		baseWriter: baseWriter{pw: &jw.ParquetWriter},
		jw:         jw,
	}, nil
}

// CreateJSONFile creates the local file at path and returns a JSONWriter that owns and closes it on Close.
func CreateJSONFile(ctx context.Context, path, jsonSchema string, opts ...WriterOption) (*JSONWriter, error) {
	f, err := createLocalFile(ctx, path)
	if err != nil {
		return nil, err
	}
	jw, err := NewJSONWriter(ctx, jsonSchema, f, opts...)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	jw.ownedCloser = f
	return jw, nil
}

// Write decodes, validates, and buffers one JSON row (string or []byte) using ctx.
func (w *JSONWriter) Write(ctx context.Context, row any) error {
	return wrapRowError(w.jw.Write(ctx, row))
}
