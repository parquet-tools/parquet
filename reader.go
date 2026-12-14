package parquet

import (
	"context"

	ireader "github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/source"
)

// CRCMode controls page CRC validation when reading Parquet files.
type CRCMode = ireader.CRCMode

const (
	// CRCIgnore skips all CRC validation.
	CRCIgnore CRCMode = ireader.CRCIgnore
	// CRCAuto validates CRC when present in the page header.
	CRCAuto CRCMode = ireader.CRCAuto
	// CRCStrict requires a valid CRC on every page.
	CRCStrict CRCMode = ireader.CRCStrict
)

// ParquetReader reads Apache Parquet files.
type ParquetReader = ireader.ParquetReader

// ColumnBufferType reads and buffers values for a single Parquet column.
type ColumnBufferType = ireader.ColumnBufferType

// PageHeaderInfo describes a Parquet page header and its file offset.
type PageHeaderInfo = ireader.PageHeaderInfo

var (
	// ErrColumnKeyRequired reports a missing decryption key for an encrypted column.
	ErrColumnKeyRequired = ireader.ErrColumnKeyRequired
	// ErrResetRequired reports a read or skip blocked until Reset or SetSchemaHandlerFromJSON.
	ErrResetRequired = ireader.ErrResetRequired

	// NewColumnBuffer opens a single column buffer for low-level column reading.
	NewColumnBuffer = ireader.NewColumnBuffer
	// DecodeDictionaryPage decodes raw dictionary page values.
	DecodeDictionaryPage = ireader.DecodeDictionaryPage
	// FormatJSONMapKey formats a Parquet map key as a JSON object key string.
	FormatJSONMapKey = ireader.FormatJSONMapKey
	// ReadPageData reads raw page bytes from a seekable reader.
	ReadPageData = ireader.ReadPageData
	// ExtractPageHeaderInfo builds a PageHeaderInfo summary from a Thrift page header.
	ExtractPageHeaderInfo = ireader.ExtractPageHeaderInfo
)

// NewParquetReader creates a ParquetReader using ctx for footer, schema, and column-buffer initialization.
func NewParquetReader(ctx context.Context, pFile source.ParquetFileReader, obj any, opts ...ReaderOption) (*ParquetReader, error) {
	return ireader.NewParquetReader(ctx, pFile, obj, collectReaderOpts(opts)...)
}

// NewParquetColumnReader creates a column-oriented ParquetReader using ctx.
func NewParquetColumnReader(ctx context.Context, pFile source.ParquetFileReader, opts ...ReaderOption) (*ParquetReader, error) {
	return ireader.NewParquetColumnReader(ctx, pFile, collectReaderOpts(opts)...)
}

// ConvertToJSONFriendly recursively converts decoded Parquet rows into JSON-friendly values.
func ConvertToJSONFriendly(data any, schemaHandler *SchemaHandler, opts ...JSONConvertOption) (any, error) {
	return ireader.ConvertToJSONFriendly(data, schemaHandler, collectJSONConvertOpts(opts)...)
}
