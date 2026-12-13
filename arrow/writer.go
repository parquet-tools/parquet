package arrow

import (
	"context"
	"fmt"
	"io"

	arrowgo "github.com/apache/arrow-go/v18/arrow"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/source"
	"github.com/parquet-tools/parquet/source/writerfile"
	"github.com/parquet-tools/parquet/writer"
)

// ArrowWriter writes Arrow record batches to parquet files.
//
// An ArrowWriter must not be used by multiple goroutines concurrently. Callers
// must serialize all operations on an instance. WithNP controls internal
// parallelism and does not make concurrent method calls safe.
type ArrowWriter struct {
	*writer.ParquetWriter
}

// NewArrowWriterFromWriter creates an ArrowWriter from an io.Writer using ctx.
func NewArrowWriterFromWriter(ctx context.Context, arrowSchema *arrowgo.Schema, w io.Writer, opts ...writer.WriterOption) (*ArrowWriter, error) {
	wf := writerfile.NewWriterFile(w)
	return NewArrowWriter(ctx, arrowSchema, wf, opts...)
}

// NewArrowWriter creates an ArrowWriter from an Arrow schema using ctx.
// The default compression for Arrow writers is GZIP (unlike SNAPPY for other writers).
// Use writer.WithCompressionCodec to override.
func NewArrowWriter(ctx context.Context, arrowSchema *arrowgo.Schema, pfile source.ParquetFileWriter, opts ...writer.WriterOption) (*ArrowWriter, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sh, err := NewSchemaHandlerFromArrow(arrowSchema)
	if err != nil {
		return nil, fmt.Errorf("create schema from arrow definition: %w", err)
	}
	// ArrowWriter defaults to GZIP and skips redundant row copies; user opts come after and can override.
	allOpts := append([]writer.WriterOption{
		writer.WithCompressionCodec(format.CompressionCodec_GZIP),
		writer.WithRowCopy(false),
	}, opts...)
	pw, err := writer.NewSliceWriter(ctx, sh, pfile, allOpts...)
	if err != nil {
		return nil, fmt.Errorf("init arrow writer base: %w", err)
	}
	return &ArrowWriter{ParquetWriter: pw}, nil
}

// WriteArrow writes an Arrow record batch using ctx.
func (w *ArrowWriter) WriteArrow(ctx context.Context, batch arrowgo.RecordBatch) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	table := make([][]any, 0)
	for i, column := range batch.Columns() {
		columnFromRecord, err := ArrowColToParquetCol(
			batch.Schema().Field(i), column,
		)
		if err != nil {
			return fmt.Errorf("arrow column conversion: %w", err)
		}

		if len(columnFromRecord) > 0 {
			table = append(table, columnFromRecord)
		}
	}
	transposedTable := TransposeTable(table)
	if batch.NumCols() == 0 {
		// Transposing no columns yields no rows, so the batch's row count is the only record of them
		transposedTable = make([][]any, batch.NumRows())
		for i := range transposedTable {
			transposedTable[i] = []any{}
		}
	}
	for _, row := range transposedTable {
		if err := w.Write(ctx, row); err != nil {
			return fmt.Errorf("write row: %w", err)
		}
	}
	return nil
}
