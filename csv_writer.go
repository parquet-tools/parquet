package parquet

import (
	"context"
	"io"

	iwriter "github.com/parquet-tools/parquet/internal/writer"
	"github.com/parquet-tools/parquet/source"
)

// CSVWriter writes CSV-style rows defined by metadata tags to Parquet output.
type CSVWriter struct {
	baseWriter
	cw *iwriter.CSVWriter
}

// NewCSVWriter creates a CSVWriter over a ParquetFileWriter using ctx.
func NewCSVWriter(ctx context.Context, md []string, pfile source.ParquetFileWriter, opts ...WriterOption) (*CSVWriter, error) {
	cw, err := iwriter.NewCSVWriter(ctx, md, pfile, buildWriterConfig(opts).internalOpts...)
	if err != nil {
		return nil, err
	}
	return &CSVWriter{baseWriter: baseWriter{pw: &cw.ParquetWriter}, cw: cw}, nil
}

// NewCSVWriterFromWriter creates a CSVWriter over an io.Writer using ctx.
func NewCSVWriterFromWriter(ctx context.Context, md []string, w io.Writer, opts ...WriterOption) (*CSVWriter, error) {
	cw, err := iwriter.NewCSVWriterFromWriter(ctx, md, w, buildWriterConfig(opts).internalOpts...)
	if err != nil {
		return nil, err
	}
	return &CSVWriter{baseWriter: baseWriter{pw: &cw.ParquetWriter}, cw: cw}, nil
}

// Write buffers one typed row slice using ctx.
func (w *CSVWriter) Write(ctx context.Context, row []any) error {
	return w.cw.Write(ctx, row)
}

// WriteString parses and buffers one string-pointer row slice using ctx.
func (w *CSVWriter) WriteString(ctx context.Context, row []*string) error {
	return w.cw.WriteString(ctx, row)
}
