package writer

import (
	"context"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/marshal"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/source"
	"github.com/parquet-tools/parquet/source/writerfile"
)

// JSONWriter writes JSON-schema-defined data to parquet files.
//
// A JSONWriter must not be used by multiple goroutines concurrently. Callers
// must serialize all operations on an instance. WithNP controls internal
// parallelism and does not make concurrent method calls safe.
type JSONWriter struct {
	ParquetWriter
}

// NewJSONWriterFromWriter creates a JSONWriter from an io.Writer using ctx.
func NewJSONWriterFromWriter(ctx context.Context, jsonSchema string, w io.Writer, opts ...WriterOption) (*JSONWriter, error) {
	wf := writerfile.NewWriterFile(w)
	return NewJSONWriter(ctx, jsonSchema, wf, opts...)
}

// NewJSONWriter creates a JSONWriter from a JSON schema string using ctx.
func NewJSONWriter(ctx context.Context, jsonSchema string, pfile source.ParquetFileWriter, opts ...WriterOption) (*JSONWriter, error) {
	res := new(JSONWriter)
	if err := res.initBase(ctx, pfile, opts...); err != nil {
		return nil, fmt.Errorf("init JSON writer base: %w", err)
	}

	var err error
	res.SchemaHandler, err = schema.NewSchemaHandlerFromJSON(jsonSchema)
	if err != nil {
		return nil, fmt.Errorf("create schema from JSON: %w", err)
	}
	res.marshalFunc = func(src []any, sh *schema.SchemaHandler) (*map[string]*layout.Table, error) {
		return marshal.MarshalJSON(src, sh, res.valueOptions...)
	}
	if err = res.start(); err != nil {
		return nil, err
	}
	return res, nil
}
