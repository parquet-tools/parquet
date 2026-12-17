package parquet

import (
	"context"
	"errors"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/perr"
	ireader "github.com/parquet-tools/parquet/internal/reader"
)

// errReaderClosed reports a read, skip, reset, or schema change on a closed reader.
var errReaderClosed = errors.New("reader closed")

// PageHeaderInfo describes a Parquet page header and its file offset.
type PageHeaderInfo struct {
	// Index is the page's 0-based position in its column chunk, counting a dictionary page.
	Index            int64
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
	// IsSorted is set for dictionary pages.
	IsSorted *bool
	// NumNulls, NumRows, IsCompressed, DefLevelBytes, and RepLevelBytes are set for DATA_PAGE_V2 pages.
	NumNulls      int32
	NumRows       int32
	IsCompressed  *bool
	DefLevelBytes int32
	RepLevelBytes int32
}

// baseReader holds shared metadata, index, Bloom-filter, page-inspection, and close methods for Reader and ColumnReader.
type baseReader struct {
	pr     *ireader.ParquetReader
	closed bool
}

// checkOpen rejects a nil ctx, a closed reader, and a done ctx, in that order.
func (b *baseReader) checkOpen(ctx context.Context) error {
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if b.closed {
		return errReaderClosed
	}
	return ctx.Err()
}

// NumRows returns the total number of rows declared in the file footer.
func (b *baseReader) NumRows() int64 {
	return b.pr.GetNumRows()
}

// Footer returns the decoded Parquet FileMetaData.
func (b *baseReader) Footer() *format.FileMetaData {
	return b.pr.Footer
}

// FileCryptoMetaData returns the decoded metadata for an encrypted footer, or nil for a plaintext footer.
func (b *baseReader) FileCryptoMetaData() *format.FileCryptoMetaData {
	return b.pr.FileCrypto
}

// InternalFooter returns a copy of FileMetaData with internal schema names populated.
func (b *baseReader) InternalFooter() (*format.FileMetaData, error) {
	return b.pr.InternalFooter()
}

// GetFooterSize returns the serialized footer size in bytes.
func (b *baseReader) GetFooterSize(ctx context.Context) (uint32, error) {
	return b.pr.GetFooterSize(ctx)
}

// Schema returns the SchemaHandler governing this reader.
func (b *baseReader) Schema() *SchemaHandler {
	return b.pr.SchemaHandler
}

// RowGroupSortingColumns returns a copy of the sorting-column metadata for rowGroupIndex.
func (b *baseReader) RowGroupSortingColumns(rowGroupIndex int32) ([]*format.SortingColumn, error) {
	return b.pr.RowGroupSortingColumns(int(rowGroupIndex))
}

// ReadColumnIndex skips absent or unusable indexes and reports malformed text bounds with WithEnforceUTF8(true).
func (b *baseReader) ReadColumnIndex(ctx context.Context, rowGroupIndex, columnIndex int32) (*format.ColumnIndex, error) {
	return b.pr.ReadColumnIndex(ctx, int(rowGroupIndex), int(columnIndex))
}

// ReadOffsetIndex reads the OffsetIndex for a row group and column, returning (nil, nil) if absent.
func (b *baseReader) ReadOffsetIndex(ctx context.Context, rowGroupIndex, columnIndex int32) (*format.OffsetIndex, error) {
	return b.pr.ReadOffsetIndex(ctx, int(rowGroupIndex), int(columnIndex))
}

// BloomFilterCheck tests whether value might exist in columnPath's Bloom filter for rowGroupIndex.
func (b *baseReader) BloomFilterCheck(ctx context.Context, columnPath string, rowGroupIndex int32, value any) (bool, error) {
	return b.pr.BloomFilterCheck(ctx, columnPath, int(rowGroupIndex), value)
}

// BloomFilterSize returns the Bloom filter bitset byte length for columnPath in rowGroupIndex.
func (b *baseReader) BloomFilterSize(ctx context.Context, columnPath string, rowGroupIndex int32) (int32, error) {
	return b.pr.BloomFilterSize(ctx, columnPath, int(rowGroupIndex))
}

// DecodeStatisticsMinMax decodes column statistics min/max values using the reader's byte-slice setting.
func (b *baseReader) DecodeStatisticsMinMax(se *format.SchemaElement, stats *format.Statistics) (minVal, maxVal any, err error) {
	return b.pr.DecodeStatisticsMinMax(se, stats)
}

// GetAllPageHeaders returns all page headers in the specified column chunk.
func (b *baseReader) GetAllPageHeaders(ctx context.Context, rowGroupIndex, columnIndex int32) ([]PageHeaderInfo, error) {
	infos, err := b.pr.GetAllPageHeaders(ctx, int(rowGroupIndex), int(columnIndex))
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
func (b *baseReader) GetFirstDataPageHeader(ctx context.Context, rowGroupIndex, columnIndex int32) (*PageHeaderInfo, error) {
	info, err := b.pr.GetFirstDataPageHeader(ctx, int(rowGroupIndex), int(columnIndex))
	if err != nil {
		return nil, err
	}
	out := PageHeaderInfo(*info)
	return &out, nil
}

// ReadDictionaryPageValues reads and decodes dictionary values for the specified column chunk, or (nil, nil) if none exist.
func (b *baseReader) ReadDictionaryPageValues(ctx context.Context, rowGroupIndex, columnIndex int32) ([]any, error) {
	return b.pr.ReadDictionaryPageValuesInColumn(ctx, int(rowGroupIndex), int(columnIndex))
}

// Close is CloseContext with context.Background().
func (b *baseReader) Close() error {
	return b.CloseContext(context.Background())
}

// CloseContext releases internal buffers and closes a file opened by OpenFile or OpenColumnFile, then reports ctx cancellation; later reads, skips, and resets fail and later closes return nil.
func (b *baseReader) CloseContext(ctx context.Context) error {
	if b.closed {
		return nil
	}
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	// ReadStop releases everything even when ctx is done, so the reader counts as closed whatever it reports.
	b.closed = true
	return b.pr.ReadStop(ctx)
}
