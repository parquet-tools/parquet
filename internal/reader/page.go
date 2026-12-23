package reader

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/layout"
)

// PageHeaderInfo contains metadata about a page extracted from its header
type PageHeaderInfo struct {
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
	// For dictionary pages
	IsSorted *bool
	// For data page v2
	NumNulls      int32
	NumRows       int32
	IsCompressed  *bool
	DefLevelBytes int32
	RepLevelBytes int32
}

// positionTracker wraps a reader and tracks read position for Thrift reading
type positionTracker struct {
	r   io.Reader
	pos int64
}

func (p *positionTracker) Read(buf []byte) (n int, err error) {
	n, err = p.r.Read(buf)
	p.pos += int64(n)
	return n, err
}

func (p *positionTracker) Write(buf []byte) (int, error) {
	return 0, fmt.Errorf("write not supported")
}

func (p *positionTracker) Close() error {
	if c, ok := p.r.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (p *positionTracker) Flush(ctx context.Context) error {
	return nil
}

func (p *positionTracker) RemainingBytes() uint64 {
	return ^uint64(0) // Unknown
}

func (p *positionTracker) IsOpen() bool {
	return true
}

func (p *positionTracker) Open() error {
	return nil
}

// readPageHeader reads a page header at offset, decrypting a length-prefixed module if decryptor is
// set, and returns its size on disk, including any 4-byte prefix.
func readPageHeader(ctx context.Context, pFile io.ReadSeeker, offset int64, decryptor *layout.PageDecryptor, maxPageSize int64) (*format.PageHeader, int64, error) {
	return readPageHeaderBounded(ctx, pFile, offset, -1, decryptor, maxPageSize)
}

// readPageHeaderBounded reads a page header at offset, capping reads to maxRead bytes when non-negative.
func readPageHeaderBounded(ctx context.Context, pFile io.ReadSeeker, offset, maxRead int64, decryptor *layout.PageDecryptor, maxPageSize int64) (*format.PageHeader, int64, error) {
	if _, err := pFile.Seek(offset, io.SeekStart); err != nil {
		return nil, 0, fmt.Errorf("seek to page: %w", err)
	}
	var r io.Reader = pFile
	if maxRead >= 0 {
		r = io.LimitReader(pFile, maxRead)
	}

	if decryptor == nil {
		trackingTransport := &positionTracker{r: r, pos: offset}
		proto := thrift.NewTCompactProtocolConf(trackingTransport, nil)

		pageHeader := format.NewPageHeader()
		if err := pageHeader.Read(ctx, proto); err != nil {
			return nil, 0, fmt.Errorf("decode page header: %w", err)
		}

		headerSize := trackingTransport.pos - offset
		if _, err := pFile.Seek(trackingTransport.pos, io.SeekStart); err != nil {
			return nil, 0, fmt.Errorf("seek after header: %w", err)
		}
		return pageHeader, headerSize, nil
	}

	moduleLimit := maxPageSize
	if maxRead >= 0 {
		if maxRead <= 4 {
			return nil, 0, fmt.Errorf("encrypted page header at offset %d extends past column chunk end", offset)
		}
		chunkBodyLimit := maxRead - 4
		if moduleLimit <= 0 || chunkBodyLimit < moduleLimit {
			moduleLimit = chunkBodyLimit
		}
	}
	module, err := encryption.ReadModule(r, moduleLimit)
	if err != nil {
		if sizeErr := (*encryption.ModuleSizeError)(nil); errors.As(err, &sizeErr) {
			if maxPageSize > 0 && sizeErr.Size > maxPageSize {
				return nil, 0, fmt.Errorf("read encrypted page header module: %w", layout.PageSizeError(sizeErr.Size, maxPageSize))
			}
			if maxRead >= 0 && sizeErr.Size > maxRead-4 {
				return nil, 0, fmt.Errorf("encrypted page header at offset %d extends past column chunk end", offset)
			}
			return nil, 0, fmt.Errorf("read encrypted page header module: %w", layout.PageSizeError(sizeErr.Size, sizeErr.Limit))
		}
		return nil, 0, fmt.Errorf("read encrypted page header module: %w", err)
	}
	pageHeader, err := layout.DecryptPageHeader(ctx, module, decryptor)
	if err != nil {
		return nil, 0, fmt.Errorf("decrypt page header: %w", err)
	}
	headerSize := int64(4 + len(module))
	return pageHeader, headerSize, nil
}

// checkCompressedPageSize rejects a plaintext page body that is negative or over maxPageSize.
func checkCompressedPageSize(pageHeader *format.PageHeader, maxPageSize int64) error {
	size := int64(pageHeader.CompressedPageSize)
	if size < 0 {
		return fmt.Errorf("negative compressed page size %d", size)
	}
	if size > maxPageSize {
		return layout.PageSizeError(size, maxPageSize)
	}
	return nil
}

// pageBodyDiskSize returns a page body's size on disk, the compressed size or an encrypted module
// with its 4-byte prefix, leaving the reader just past the body.
func pageBodyDiskSize(r io.Reader, pageHeader *format.PageHeader, decryptor *layout.PageDecryptor, maxPageSize int64) (int64, error) {
	if decryptor == nil {
		// The body is skipped, not read, so only a negative size matters here.
		if pageHeader.CompressedPageSize < 0 {
			return 0, fmt.Errorf("negative compressed page size %d", pageHeader.CompressedPageSize)
		}
		return int64(pageHeader.CompressedPageSize), nil
	}
	var lengthBuf [4]byte
	if _, err := io.ReadFull(r, lengthBuf[:]); err != nil {
		return 0, fmt.Errorf("read encrypted page body length: %w", err)
	}
	bodyLen := int64(binary.LittleEndian.Uint32(lengthBuf[:]))
	if bodyLen < 0 || bodyLen > maxPageSize {
		return 0, layout.PageSizeError(bodyLen, maxPageSize)
	}
	return 4 + bodyLen, nil
}

// ExtractPageHeaderInfo converts a parquet.PageHeader to PageHeaderInfo
func ExtractPageHeaderInfo(pageHeader *format.PageHeader, offset int64, index int) PageHeaderInfo {
	info := PageHeaderInfo{
		Index:            int64(index),
		Offset:           offset,
		PageType:         pageHeader.Type,
		CompressedSize:   pageHeader.CompressedPageSize,
		UncompressedSize: pageHeader.UncompressedPageSize,
		HasCRC:           pageHeader.IsSetCrc(),
	}

	if pageHeader.Crc != nil {
		info.CRC = *pageHeader.Crc
	}

	switch pageHeader.Type {
	case format.PageType_DATA_PAGE:
		if dph := pageHeader.DataPageHeader; dph != nil {
			info.NumValues = dph.NumValues
			info.Encoding = dph.Encoding
			info.DefLevelEncoding = dph.DefinitionLevelEncoding
			info.RepLevelEncoding = dph.RepetitionLevelEncoding
			info.HasStatistics = dph.IsSetStatistics()
			if info.HasStatistics {
				info.Statistics = dph.Statistics
			}
		}

	case format.PageType_DATA_PAGE_V2:
		if dph2 := pageHeader.DataPageHeaderV2; dph2 != nil {
			info.NumValues = dph2.NumValues
			info.NumNulls = dph2.NumNulls
			info.NumRows = dph2.NumRows
			info.Encoding = dph2.Encoding
			info.DefLevelBytes = dph2.DefinitionLevelsByteLength
			info.RepLevelBytes = dph2.RepetitionLevelsByteLength
			isCompressed := dph2.IsCompressed
			info.IsCompressed = &isCompressed
			info.HasStatistics = dph2.IsSetStatistics()
			if info.HasStatistics {
				info.Statistics = dph2.Statistics
			}
		}

	case format.PageType_DICTIONARY_PAGE:
		if dictHeader := pageHeader.DictionaryPageHeader; dictHeader != nil {
			info.NumValues = dictHeader.NumValues
			info.Encoding = dictHeader.Encoding
			info.IsSorted = dictHeader.IsSorted
		}

	case format.PageType_INDEX_PAGE:
		info.NumValues = 0 // Index pages don't have values
	}

	return info
}

// pageHeaderNumValues returns a data page's value count and rejects missing subheaders or negative counts.
func pageHeaderNumValues(pageHeader *format.PageHeader, offset int64) (int64, error) {
	switch pageHeader.Type {
	case format.PageType_DATA_PAGE:
		if pageHeader.DataPageHeader == nil {
			return 0, fmt.Errorf("data page at offset %d missing DataPageHeader", offset)
		}
		if n := pageHeader.DataPageHeader.NumValues; n < 0 {
			return 0, fmt.Errorf("negative page value count %d at offset %d", n, offset)
		}
		return int64(pageHeader.DataPageHeader.NumValues), nil
	case format.PageType_DATA_PAGE_V2:
		if pageHeader.DataPageHeaderV2 == nil {
			return 0, fmt.Errorf("data page v2 at offset %d missing DataPageHeaderV2", offset)
		}
		if n := pageHeader.DataPageHeaderV2.NumValues; n < 0 {
			return 0, fmt.Errorf("negative page value count %d at offset %d", n, offset)
		}
		return int64(pageHeader.DataPageHeaderV2.NumValues), nil
	case format.PageType_DICTIONARY_PAGE:
		if pageHeader.DictionaryPageHeader == nil {
			return 0, fmt.Errorf("dictionary page at offset %d missing DictionaryPageHeader", offset)
		}
		if n := pageHeader.DictionaryPageHeader.NumValues; n < 0 {
			return 0, fmt.Errorf("negative page value count %d at offset %d", n, offset)
		}
	}
	return 0, nil
}

// readChunkPageHeader reads and validates one page header and its on-disk span within [offset, chunkEnd).
func readChunkPageHeader(ctx context.Context, pFile io.ReadSeeker, offset, chunkEnd int64, decryptor *layout.PageDecryptor, maxPageSize int64) (*format.PageHeader, int64, int64, error) {
	remaining := chunkEnd - offset
	pageHeader, headerSize, err := readPageHeaderBounded(ctx, pFile, offset, remaining, decryptor, maxPageSize)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read page header at offset %d: %w", offset, err)
	}
	valuesInPage, err := pageHeaderNumValues(pageHeader, offset)
	if err != nil {
		return nil, 0, 0, err
	}
	bodyRemaining := remaining - headerSize
	bodySize, err := pageBodyDiskSize(io.LimitReader(pFile, bodyRemaining), pageHeader, decryptor, maxPageSize)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read page body size at offset %d: %w", offset, err)
	}
	// Compare by subtraction before adding so offsets near math.MaxInt64 cannot wrap.
	if bodySize > bodyRemaining {
		return nil, 0, 0, fmt.Errorf("page at offset %d extends past column chunk end %d", offset, chunkEnd)
	}
	// Each page must advance the read offset; a non-positive step indicates a
	// corrupt header and would otherwise loop forever re-reading the same bytes.
	if headerSize+bodySize <= 0 {
		return nil, 0, 0, fmt.Errorf("non-advancing page at offset %d (header=%d, body=%d)", offset, headerSize, bodySize)
	}
	return pageHeader, valuesInPage, offset + headerSize + bodySize, nil
}

// readAllPageHeaders reads a chunk's page headers, decrypting them with any decryptor, whose page
// ordinal advances per data page so each AAD matches.
func readAllPageHeaders(ctx context.Context, pFile io.ReadSeeker, columnChunk *format.ColumnChunk, decryptor *layout.PageDecryptor, maxPageSize int64) ([]PageHeaderInfo, error) {
	meta := columnChunk.MetaData
	if meta == nil {
		return nil, fmt.Errorf("column chunk metadata is nil")
	}
	if meta.NumValues < 0 {
		return nil, fmt.Errorf("negative column chunk value count %d", meta.NumValues)
	}
	if meta.NumValues == 0 {
		return nil, nil
	}

	startOffset, chunkEnd, err := indexedChunkRange(meta)
	if err != nil {
		return nil, err
	}

	var pages []PageHeaderInfo
	currentOffset := startOffset
	totalValuesRead := int64(0)
	pageIndex := 0

	// Read pages until we've read all values
	for totalValuesRead < meta.NumValues {
		if currentOffset >= chunkEnd {
			return nil, fmt.Errorf("page offset %d reaches end of column chunk %d", currentOffset, chunkEnd)
		}
		pageHeader, valuesInPage, nextOffset, err := readChunkPageHeader(ctx, pFile, currentOffset, chunkEnd, decryptor, maxPageSize)
		if err != nil {
			return nil, err
		}
		if valuesInPage > meta.NumValues-totalValuesRead {
			return nil, fmt.Errorf("page at offset %d exceeds column chunk value count %d", currentOffset, meta.NumValues)
		}

		pages = append(pages, ExtractPageHeaderInfo(pageHeader, currentOffset, pageIndex))
		totalValuesRead += valuesInPage
		currentOffset = nextOffset
		pageIndex++
		advancePageOrdinal(decryptor, pageHeader)
	}

	return pages, nil
}

// readFirstDataPageHeader reads headers up to the first data page, decrypting with any decryptor;
// the dictionary takes ordinal 0, so none advances before it.
func readFirstDataPageHeader(ctx context.Context, pFile io.ReadSeeker, columnChunk *format.ColumnChunk, decryptor *layout.PageDecryptor, maxPageSize int64) (*PageHeaderInfo, error) {
	meta := columnChunk.MetaData
	if meta == nil {
		return nil, fmt.Errorf("column chunk metadata is nil")
	}
	if meta.NumValues < 0 {
		return nil, fmt.Errorf("negative column chunk value count %d", meta.NumValues)
	}

	offset, chunkEnd, err := indexedChunkRange(meta)
	if err != nil {
		return nil, err
	}

	// Read page headers sequentially until we find the first data page; pageIndex counts the pages walked, as GetAllPageHeaders numbers them.
	for pageIndex := 0; ; pageIndex++ {
		if offset >= chunkEnd {
			return nil, fmt.Errorf("no data page found before column chunk end %d", chunkEnd)
		}
		pageHeader, valuesInPage, nextOffset, err := readChunkPageHeader(ctx, pFile, offset, chunkEnd, decryptor, maxPageSize)
		if err != nil {
			return nil, err
		}

		switch pageHeader.Type {
		case format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2:
			if valuesInPage > meta.NumValues {
				return nil, fmt.Errorf("page at offset %d exceeds column chunk value count %d", offset, meta.NumValues)
			}
			headerInfo := ExtractPageHeaderInfo(pageHeader, offset, pageIndex)
			return &headerInfo, nil
		}
		offset = nextOffset
	}
}

// advancePageOrdinal advances the decryptor's page ordinal after a data page, as the writer does
// for each AAD; other pages leave it.
func advancePageOrdinal(decryptor *layout.PageDecryptor, pageHeader *format.PageHeader) {
	if decryptor == nil {
		return
	}
	if pageHeader.GetType() == format.PageType_DATA_PAGE || pageHeader.GetType() == format.PageType_DATA_PAGE_V2 {
		decryptor.PageOrdinal++
	}
}
