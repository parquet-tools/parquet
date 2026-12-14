package parquet

import (
	"context"
	"errors"
	"io"

	iwriter "github.com/parquet-tools/parquet/internal/writer"
)

// CSVWriter writes CSV-style rows defined by metadata tags to Parquet output.
type CSVWriter struct {
	baseWriter
	cw *iwriter.CSVWriter
}

// NewCSVWriter creates a CSVWriter over w using ctx; the caller retains ownership of w.
func NewCSVWriter(ctx context.Context, md []string, w io.Writer, opts ...WriterOption) (*CSVWriter, error) {
	cw, err := iwriter.NewCSVWriter(ctx, md, w, buildWriterConfig(opts).internalOpts...)
	if err != nil {
		return nil, err
	}
	return &CSVWriter{baseWriter: baseWriter{pw: &cw.ParquetWriter}, cw: cw}, nil
}

// CreateCSVFile creates or truncates the local file at path and returns a CSVWriter that closes it on Close.
func CreateCSVFile(ctx context.Context, path string, md []string, opts ...WriterOption) (*CSVWriter, error) {
	f, err := createLocalFile(ctx, path)
	if err != nil {
		return nil, err
	}
	w, err := NewCSVWriter(ctx, md, f, opts...)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	w.ownedFile = f
	return w, nil
}

// Write buffers one typed row slice using ctx.
func (w *CSVWriter) Write(ctx context.Context, row []any) error {
	return w.cw.Write(ctx, row)
}

// WriteString parses and buffers one string-pointer row slice using ctx.
func (w *CSVWriter) WriteString(ctx context.Context, row []*string) error {
	return w.cw.WriteString(ctx, row)
}
