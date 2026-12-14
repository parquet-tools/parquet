package parquet

import (
	"context"
	"io"

	iwriter "github.com/parquet-tools/parquet/internal/writer"
	"github.com/parquet-tools/parquet/source"
)

const (
	// DefaultPageSize is the default target page size in bytes.
	DefaultPageSize = iwriter.DefaultPageSize
	// DefaultRowGroupSize is the default target row group size in bytes.
	DefaultRowGroupSize = iwriter.DefaultRowGroupSize
	// DefaultMaxDictionarySize is the default encoded dictionary value-byte limit.
	DefaultMaxDictionarySize = iwriter.DefaultMaxDictionarySize
)

// EncryptionAlgorithm selects the Parquet modular encryption algorithm.
type EncryptionAlgorithm = iwriter.EncryptionAlgorithm

const (
	// EncryptionAESGCMV1 uses AES-GCM for every encrypted module.
	EncryptionAESGCMV1 EncryptionAlgorithm = iwriter.EncryptionAESGCMV1
	// EncryptionAESGCMCTRV1 uses AES-GCM for metadata and AES-CTR for data pages.
	EncryptionAESGCMCTRV1 EncryptionAlgorithm = iwriter.EncryptionAESGCMCTRV1
)

// ParquetWriter writes Apache Parquet files from Go structs or maps.
type ParquetWriter = iwriter.ParquetWriter

// CSVWriter writes Apache Parquet files from CSV rows.
type CSVWriter = iwriter.CSVWriter

// JSONWriter writes Apache Parquet files from JSON documents.
type JSONWriter = iwriter.JSONWriter

// EncryptionColumnKey configures a column encryption key and optional key metadata.
type EncryptionColumnKey = iwriter.EncryptionColumnKey

// EncryptionConfig configures Parquet modular encryption for writer output.
type EncryptionConfig = iwriter.EncryptionConfig

// ColumnEncryptionOption configures encryption for a single column.
type ColumnEncryptionOption = iwriter.ColumnEncryptionOption

var (
	// ColumnFooterKey encrypts a column with the footer key.
	ColumnFooterKey = iwriter.ColumnFooterKey
	// ColumnKey encrypts a column with an explicit key and optional metadata.
	ColumnKey = iwriter.ColumnKey
	// ColumnKeyByMetadata resolves a column encryption key through KeyRetriever.
	ColumnKeyByMetadata = iwriter.ColumnKeyByMetadata
)

// NewParquetWriter creates a ParquetWriter over a ParquetFileWriter using ctx.
func NewParquetWriter(ctx context.Context, pFile source.ParquetFileWriter, obj any, opts ...WriterOption) (*ParquetWriter, error) {
	return iwriter.NewParquetWriter(ctx, pFile, obj, buildWriterConfig(opts).internalOpts...)
}

// NewParquetWriterFromWriter creates a ParquetWriter over an io.Writer using ctx.
func NewParquetWriterFromWriter(ctx context.Context, w io.Writer, obj any, opts ...WriterOption) (*ParquetWriter, error) {
	return iwriter.NewParquetWriterFromWriter(ctx, w, obj, buildWriterConfig(opts).internalOpts...)
}

// NewCSVWriter creates a CSVWriter over a ParquetFileWriter using ctx.
func NewCSVWriter(ctx context.Context, md []string, pfile source.ParquetFileWriter, opts ...WriterOption) (*CSVWriter, error) {
	return iwriter.NewCSVWriter(ctx, md, pfile, buildWriterConfig(opts).internalOpts...)
}

// NewCSVWriterFromWriter creates a CSVWriter over an io.Writer using ctx.
func NewCSVWriterFromWriter(ctx context.Context, md []string, w io.Writer, opts ...WriterOption) (*CSVWriter, error) {
	return iwriter.NewCSVWriterFromWriter(ctx, md, w, buildWriterConfig(opts).internalOpts...)
}

// NewJSONWriter creates a JSONWriter over a ParquetFileWriter using ctx.
func NewJSONWriter(ctx context.Context, jsonSchema string, pfile source.ParquetFileWriter, opts ...WriterOption) (*JSONWriter, error) {
	return iwriter.NewJSONWriter(ctx, jsonSchema, pfile, buildWriterConfig(opts).internalOpts...)
}

// NewJSONWriterFromWriter creates a JSONWriter over an io.Writer using ctx.
func NewJSONWriterFromWriter(ctx context.Context, jsonSchema string, w io.Writer, opts ...WriterOption) (*JSONWriter, error) {
	return iwriter.NewJSONWriterFromWriter(ctx, jsonSchema, w, buildWriterConfig(opts).internalOpts...)
}
