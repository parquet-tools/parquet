package writer

import (
	"fmt"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/encoding"
	"github.com/parquet-tools/parquet/internal/layout"
)

type pageStats struct {
	minVal    []byte
	maxVal    []byte
	nullCount *int64
}

func extractPageStats(page *layout.Page) pageStats {
	// Use MinValue/MaxValue: always populated, whereas the deprecated Min/Max
	// are omitted for unsigned/unknown-ordered columns (PARQUET-251).
	if page.Header.DataPageHeader != nil && page.Header.DataPageHeader.Statistics != nil {
		s := page.Header.DataPageHeader.Statistics
		return pageStats{minVal: s.MinValue, maxVal: s.MaxValue, nullCount: s.NullCount}
	}
	if page.Header.DataPageHeaderV2 != nil && page.Header.DataPageHeaderV2.Statistics != nil {
		s := page.Header.DataPageHeaderV2.Statistics
		return pageStats{minVal: s.MinValue, maxVal: s.MaxValue, nullCount: s.NullCount}
	}
	return pageStats{}
}

// pageIsAllNull reports whether a page has no non-null values, by the top bucket of its definition
// level histogram, which works without min/max; required columns have no histogram.
func pageIsAllNull(page *layout.Page) bool {
	hist := page.DefinitionLevelHistogram
	if len(hist) == 0 {
		return false
	}
	return hist[len(hist)-1] == 0
}

type pageBounds struct {
	minVal any
	maxVal any
}

func columnIndexBoundaryOrder(schemaElement *format.SchemaElement, bounds []pageBounds) format.BoundaryOrder {
	if schemaElement == nil || schemaElement.Type == nil {
		return format.BoundaryOrder_UNORDERED
	}

	funcTable, err := common.FindFuncTable(schemaElement.Type, schemaElement.ConvertedType, schemaElement.LogicalType)
	if err != nil {
		return format.BoundaryOrder_UNORDERED
	}

	ascending, descending := true, true
	var previousMin, previousMax any
	seenNonNullPage := false
	for _, page := range bounds {
		if page.minVal == nil && page.maxVal == nil {
			continue
		}
		if page.minVal == nil || page.maxVal == nil {
			return format.BoundaryOrder_UNORDERED
		}
		if seenNonNullPage {
			ascending = ascending && !funcTable.LessThan(page.minVal, previousMin) && !funcTable.LessThan(page.maxVal, previousMax)
			descending = descending && !funcTable.LessThan(previousMin, page.minVal) && !funcTable.LessThan(previousMax, page.maxVal)
			if !ascending && !descending {
				return format.BoundaryOrder_UNORDERED
			}
		}
		previousMin, previousMax = page.minVal, page.maxVal
		seenNonNullPage = true
	}
	if ascending {
		return format.BoundaryOrder_ASCENDING
	}
	if descending {
		return format.BoundaryOrder_DESCENDING
	}
	return format.BoundaryOrder_UNORDERED
}

// recordDataPage adds a page to the column and offset indexes and returns its bounds for order
// detection. A non-null page without min/max invalidates the ColumnIndex, as the spec requires.
func (pw *ParquetWriter) recordDataPage(page *layout.Page, columnIndex *format.ColumnIndex, offsetIndex *format.OffsetIndex, dataPageIdx, dataPageCount int, firstRowIndex *int64) (bounds pageBounds, hasValidBounds bool, err error) {
	if page.Header.DataPageHeader == nil && page.Header.DataPageHeaderV2 == nil {
		return bounds, false, fmt.Errorf("unsupported data page: %s", page.Header.String())
	}

	stats := extractPageStats(page)
	hasValidBounds = true
	if pageIsAllNull(page) {
		// The spec allows empty min/max only with null_pages[i] set; otherwise a pushdown
		// engine would trust a bogus bound such as "".
		columnIndex.NullPages[dataPageIdx] = true
		columnIndex.MinValues[dataPageIdx] = []byte{}
		columnIndex.MaxValues[dataPageIdx] = []byte{}
	} else {
		// nil, unlike an empty slice such as an empty BYTE_ARRAY bound, means no statistic,
		// which invalidates the whole ColumnIndex.
		if stats.minVal == nil || stats.maxVal == nil {
			hasValidBounds = false
		}
		minValue, maxValue := layout.TruncateBinaryBounds(page.Schema, stats.minVal, stats.maxVal, pw.binaryMinMaxTruncateLength)
		if minValue == nil || maxValue == nil {
			hasValidBounds = false
		}
		columnIndex.MinValues[dataPageIdx] = minValue
		columnIndex.MaxValues[dataPageIdx] = maxValue
		bounds = pageBounds{minVal: page.MinVal, maxVal: page.MaxVal}
		if page.Schema != nil && page.Schema.Type != nil &&
			(*page.Schema.Type == format.Type_BYTE_ARRAY || *page.Schema.Type == format.Type_FIXED_LEN_BYTE_ARRAY) {
			// Binary bounds may be truncated, so compare the values actually
			// serialized into the ColumnIndex rather than the exact page extrema.
			bounds = pageBounds{minVal: string(minValue), maxVal: string(maxValue)}
		}
	}
	if stats.nullCount != nil {
		if columnIndex.NullCounts == nil {
			columnIndex.NullCounts = make([]int64, dataPageCount)
		}
		columnIndex.NullCounts[dataPageIdx] = *stats.nullCount
	}

	if page.DefinitionLevelHistogram != nil {
		columnIndex.DefinitionLevelHistograms = append(columnIndex.DefinitionLevelHistograms, page.DefinitionLevelHistogram...)
	}
	if page.RepetitionLevelHistogram != nil {
		columnIndex.RepetitionLevelHistograms = append(columnIndex.RepetitionLevelHistograms, page.RepetitionLevelHistogram...)
	}

	pageLocation := format.NewPageLocation()
	pageLocation.Offset = pw.offset
	// first_row_index is relative to the row group; pages are row-aligned, so
	// *firstRowIndex is this page's first row.
	pageLocation.FirstRowIndex = *firstRowIndex
	// The location spans the page header too, so it can overflow when the body alone fits.
	if pageLocation.CompressedPageSize, err = encoding.Int32Length(len(page.RawData), "offset index page size"); err != nil {
		return bounds, false, err
	}
	offsetIndex.PageLocations = append(offsetIndex.PageLocations, pageLocation)
	// One total per page, so a reader sizes a buffer for the page it is about to read.
	if page.UnencodedByteArrayDataBytes != nil {
		offsetIndex.UnencodedByteArrayDataBytes = append(offsetIndex.UnencodedByteArrayDataBytes, *page.UnencodedByteArrayDataBytes)
	}

	// first_row_index counts rows, which differ from NumValues under repeated
	// fields, so advance by NumRows.
	*firstRowIndex += page.NumRows
	return bounds, hasValidBounds, nil
}

// chunkOmitsStats reports whether the chunk's column is tagged to carry no statistics.
func chunkOmitsStats(pages []*layout.Page) bool {
	// Read from a data page: a dictionary chunk leads with a dictionary page the writer
	// builds itself, which carries a default tag rather than the column's.
	for _, page := range pages {
		if page == nil || page.Info == nil || page.Header == nil ||
			page.Header.Type == format.PageType_DICTIONARY_PAGE {
			continue
		}
		return page.Info.OmitStats
	}
	return false
}

func (pw *ParquetWriter) writeChunkPages(chunk *layout.Chunk, rowGroupOrdinal, columnOrdinal int16) error {
	chunk.ChunkHeader.MetaData.DataPageOffset = -1
	chunk.ChunkHeader.FileOffset = pw.offset
	// Chunks keep full internal paths until WriteStop renames them.
	inPath := common.PathToStr(chunk.ChunkHeader.MetaData.GetPathInSchema())
	classification := pw.classifyColumn(inPath)
	encryptPages := classification.Kind != columnEncryptionPlaintext
	if encryptPages {
		chunk.ChunkHeader.CryptoMetadata = pw.columnCryptoMetadata(inPath, classification)
	}

	pages := chunk.Pages
	dataPageCount := 0
	for _, p := range pages {
		if p.Header.Type != format.PageType_DICTIONARY_PAGE {
			dataPageCount++
		}
	}

	columnIndex := format.NewColumnIndex()
	columnIndex.NullPages = make([]bool, dataPageCount)
	columnIndex.MinValues = make([][]byte, dataPageCount)
	columnIndex.MaxValues = make([][]byte, dataPageCount)
	columnIndex.BoundaryOrder = format.BoundaryOrder_UNORDERED
	columnIndexSlot := len(pw.columnIndexes)
	pw.columnIndexes = append(pw.columnIndexes, columnIndex)

	offsetIndex := format.NewOffsetIndex()
	offsetIndex.PageLocations = make([]*format.PageLocation, 0)
	pw.offsetIndexes = append(pw.offsetIndexes, offsetIndex)

	firstRowIndex := int64(0)
	dataPageIdx := 0
	// An omitstats column gets no column index, even when all its pages are null,
	// which the spec counts as valid bounds.
	columnIndexValid := !chunkOmitsStats(pages)
	dataPageBounds := make([]pageBounds, 0, dataPageCount)
	var dataPageSchema *format.SchemaElement

	for _, page := range pages {
		pageOrdinal := int16(dataPageIdx)
		isDataPage := page.Header.Type != format.PageType_DICTIONARY_PAGE
		if page.Header.Type == format.PageType_DICTIONARY_PAGE {
			tmp := pw.offset
			chunk.ChunkHeader.MetaData.DictionaryPageOffset = &tmp
		} else if chunk.ChunkHeader.MetaData.DataPageOffset <= 0 {
			chunk.ChunkHeader.MetaData.DataPageOffset = pw.offset
		}

		plainRawLen := len(page.RawData)
		if encryptPages {
			if err := pw.encryptPage(page, classification.Key, rowGroupOrdinal, columnOrdinal, pageOrdinal); err != nil {
				return fmt.Errorf("encrypt page row group %d column %d page %d: %w", rowGroupOrdinal, columnOrdinal, pageOrdinal, err)
			}
			chunk.ChunkHeader.MetaData.TotalCompressedSize += int64(len(page.RawData) - plainRawLen)
		}
		if isDataPage {
			bounds, hasValidBounds, err := pw.recordDataPage(page, columnIndex, offsetIndex, dataPageIdx, dataPageCount, &firstRowIndex)
			if err != nil {
				return fmt.Errorf("record data page %d: %w", dataPageIdx, err)
			}
			if dataPageSchema == nil {
				dataPageSchema = page.Schema
			}
			dataPageBounds = append(dataPageBounds, bounds)
			if !hasValidBounds {
				columnIndexValid = false
			}
			dataPageIdx++
		}
		if _, err := pw.write(page.RawData); err != nil {
			return fmt.Errorf("write page data: %w", err)
		}
		pw.offset += int64(len(page.RawData))
	}

	// The field is per-page or absent, never partial.
	if len(offsetIndex.UnencodedByteArrayDataBytes) != dataPageCount {
		offsetIndex.UnencodedByteArrayDataBytes = nil
	}

	// Drop an invalid or omitstats ColumnIndex; the nil slot keeps chunks aligned and
	// leaves this chunk's ColumnIndexOffset unset, which is spec-valid.
	if !columnIndexValid {
		pw.columnIndexes[columnIndexSlot] = nil
	} else {
		columnIndex.BoundaryOrder = columnIndexBoundaryOrder(dataPageSchema, dataPageBounds)
	}
	return nil
}
