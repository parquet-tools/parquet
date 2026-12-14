package parquet

import (
	"context"
	"errors"
	"io"

	iwriter "github.com/parquet-tools/parquet/internal/writer"
)

// CSVWriter writes CSV-style rows defined by metadata tags to Parquet output.
//
// A CSVWriter must not be used concurrently by multiple goroutines. Callers must serialize all
// operations; WithNP controls internal parallelism only.
type CSVWriter struct {
	baseWriter
	cw *iwriter.CSVWriter
}

// NewCSVWriter creates a CSVWriter from schema metadata tags over w using ctx; the caller retains ownership of w.
func NewCSVWriter(ctx context.Context, md []string, w io.Writer, opts ...WriterOption) (*CSVWriter, error) {
	cfg, err := buildWriterConfig(opts)
	if err != nil {
		return nil, err
	}
	cw, err := iwriter.NewCSVWriter(ctx, md, w, cfg.internalOpts...)
	if err != nil {
		return nil, err
	}
	return &CSVWriter{
		baseWriter: baseWriter{pw: &cw.ParquetWriter},
		cw:         cw,
	}, nil
}

// CreateCSVFile creates the local file at path and returns a CSVWriter that owns and closes it on Close.
func CreateCSVFile(ctx context.Context, path string, md []string, opts ...WriterOption) (*CSVWriter, error) {
	f, err := createLocalFile(ctx, path)
	if err != nil {
		return nil, err
	}
	cw, err := NewCSVWriter(ctx, md, f, opts...)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	cw.ownedCloser = f
	return cw, nil
}

// Write converts and buffers one typed row slice using ctx.
func (w *CSVWriter) Write(ctx context.Context, row []any) error {
	return wrapRowError(w.cw.Write(ctx, row))
}

// WriteString parses and buffers one string-pointer row slice using ctx.
func (w *CSVWriter) WriteString(ctx context.Context, row []*string) error {
	return wrapRowError(w.cw.WriteString(ctx, row))
}
