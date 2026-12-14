package parquet

import (
	"context"

	"github.com/parquet-tools/parquet/format"
	ireader "github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/schema"
)

// PageHeaderInfo contains metadata about a page extracted from its header.
type PageHeaderInfo struct {
	Index            int
	Offset           int64
	PageType         format.PageType
	CompressedSize   int32
	UncompressedSize int32
	NumValues        int32
	Encoding         format.Encoding
	DefLevelEncoding format.Encoding
	RepLevelEncoding format.Encoding
	HasStatistics    bool
	Statistics       *format.Statistics
	HasCRC           bool
	CRC              int32
	// For dictionary pages
	IsSorted *bool
	// For data page v2
	NumNulls      int32
	NumRows       int32
	IsCompressed  *bool
	DefLevelBytes int32
	RepLevelBytes int32
}

// baseReader holds shared metadata, index, Bloom-filter, page-inspection, and close methods for Reader and ColumnReader.
type baseReader struct {
	pr *ireader.ParquetReader
}

// NumRows returns the total number of rows declared in the file footer.
func (b *baseReader) NumRows() int64 {
	return b.pr.GetNumRows()
}

// Footer returns the decoded Parquet FileMetaData.
func (b *baseReader) Footer() *format.FileMetaData {
	return b.pr.Footer
}

// Schema returns the SchemaHandler governing this reader.
func (b *baseReader) Schema() *schema.SchemaHandler {
	return b.pr.SchemaHandler
}

// RowGroupSortingColumns returns a copy of the sorting-column metadata for rowGroupIndex.
func (b *baseReader) RowGroupSortingColumns(rowGroupIndex int) ([]*format.SortingColumn, error) {
	return b.pr.RowGroupSortingColumns(rowGroupIndex)
}

// ReadColumnIndex reads the ColumnIndex for a row group and column, returning (nil, nil) if absent.
func (b *baseReader) ReadColumnIndex(ctx context.Context, rowGroupIndex, columnIndex int) (*format.ColumnIndex, error) {
	return b.pr.ReadColumnIndex(ctx, rowGroupIndex, columnIndex)
}

// ReadOffsetIndex reads the OffsetIndex for a row group and column, returning (nil, nil) if absent.
func (b *baseReader) ReadOffsetIndex(ctx context.Context, rowGroupIndex, columnIndex int) (*format.OffsetIndex, error) {
	return b.pr.ReadOffsetIndex(ctx, rowGroupIndex, columnIndex)
}

// BloomFilterCheck tests whether value might exist in columnPath's Bloom filter for rowGroupIndex.
func (b *baseReader) BloomFilterCheck(ctx context.Context, columnPath string, rowGroupIndex int, value any) (bool, error) {
	return b.pr.BloomFilterCheck(ctx, columnPath, rowGroupIndex, value)
}

// BloomFilterSize returns the Bloom filter bitset byte length for columnPath in rowGroupIndex.
func (b *baseReader) BloomFilterSize(ctx context.Context, columnPath string, rowGroupIndex int) (int32, error) {
	return b.pr.BloomFilterSize(ctx, columnPath, rowGroupIndex)
}

// GetAllPageHeaders returns all page headers in the specified column chunk.
func (b *baseReader) GetAllPageHeaders(ctx context.Context, rowGroupIndex, columnIndex int) ([]PageHeaderInfo, error) {
	infos, err := b.pr.GetAllPageHeaders(ctx, rowGroupIndex, columnIndex)
	if err != nil {
		return nil, err
	}
	out := make([]PageHeaderInfo, len(infos))
	for i, info := range infos {
		out[i] = PageHeaderInfo(info)
	}
	return out, nil
}

// GetFirstDataPageHeader returns the first data page header in the specified column chunk.
func (b *baseReader) GetFirstDataPageHeader(ctx context.Context, rowGroupIndex, columnIndex int) (*PageHeaderInfo, error) {
	info, err := b.pr.GetFirstDataPageHeader(ctx, rowGroupIndex, columnIndex)
	if err != nil || info == nil {
		return nil, err
	}
	out := PageHeaderInfo(*info)
	return &out, nil
}

// ReadDictionaryPageValues reads and decodes dictionary values for the specified column chunk, or (nil, nil) if none exist.
func (b *baseReader) ReadDictionaryPageValues(ctx context.Context, rowGroupIndex, columnIndex int) ([]any, error) {
	return b.pr.ReadDictionaryPageValuesInColumn(ctx, rowGroupIndex, columnIndex)
}

// Close releases internal reader buffers and closes any file opened by OpenFile or OpenColumnFile.
func (b *baseReader) Close() error {
	return b.pr.ReadStop(context.Background())
}

// CloseContext releases internal reader buffers and closes any owned file while honoring ctx.
func (b *baseReader) CloseContext(ctx context.Context) error {
	return b.pr.ReadStop(ctx)
}
