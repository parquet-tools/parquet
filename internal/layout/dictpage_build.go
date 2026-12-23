package layout

import (
	"fmt"
	"math/bits"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/encoding"
)

func tableToPlainFallback(table *Table, start int, opt PageWriteOption) ([]*Page, int64, error) {
	plainTable := *table
	plainTable.Values = table.Values[start:]
	plainTable.DefinitionLevels = table.DefinitionLevels[start:]
	plainTable.RepetitionLevels = table.RepetitionLevels[start:]
	plainInfo := *table.Info
	plainInfo.Encoding = format.Encoding_PLAIN
	plainTable.Info = &plainInfo
	return TableToDataPagesWithOption(&plainTable, opt)
}

// checkNilAtMaxDL returns an error if a nil value appears where definition levels indicate a present value.
func checkNilAtMaxDL(se *format.SchemaElement, table *Table, idx int) error {
	if table.DefinitionLevels[idx] != table.MaxDefinitionLevel {
		return nil
	}
	if se.GetRepetitionType() == format.FieldRepetitionType_REQUIRED {
		return fmt.Errorf("nil value encountered for REQUIRED field at index %d", idx)
	}
	return fmt.Errorf("nil value encountered at max definition level at index %d", idx)
}

// TableToDictDataPagesWithOption converts a table to dictionary-encoded data pages using the provided options.
func TableToDictDataPagesWithOption(dictRec *DictRecType, table *Table, opt PageWriteOption) ([]*Page, int64, error) {
	var totSize int64 = 0
	totalLn := len(table.Values)
	if totalLn == 0 {
		return []*Page{}, 0, nil
	}
	if dictRec.full {
		pages, size, err := tableToPlainFallback(table, 0, opt)
		if err != nil {
			return nil, 0, fmt.Errorf("build plain fallback pages: %w", err)
		}
		return pages, size, nil
	}
	res := make([]*Page, 0)
	i := 0

	pT, cT, logT, omitStats := table.Schema.Type, table.Schema.ConvertedType, table.Schema.LogicalType, table.Info.OmitStats

	for i < totalLn {
		funcTable, err := common.FindFuncTable(pT, cT, logT)
		if err != nil {
			return nil, 0, fmt.Errorf("find func table for given types [%v, %v, %v]: %w", pT, cT, logT, err)
		}

		dictLength, dictSize := len(dictRec.DictSlice), dictRec.size
		scan, err := scanDictPageValues(table, dictRec, i, opt.PageSize, omitStats, funcTable)
		if err != nil {
			return nil, 0, fmt.Errorf("scan dict page values at %d: %w", i, err)
		}
		if scan.dictionaryFull {
			dictRec.rollback(dictLength, dictSize)
			plainPages, plainSize, plainErr := tableToPlainFallback(table, i, opt)
			if plainErr != nil {
				return nil, 0, fmt.Errorf("build plain fallback pages at %d: %w", i, plainErr)
			}
			res = append(res, plainPages...)
			totSize += plainSize
			break
		}

		page := NewDataPage()
		page.PageSize = opt.PageSize
		page.Header.DataPageHeader.NumValues = scan.numValues
		page.Header.Type = format.PageType_DATA_PAGE

		page.DataTable = new(Table)
		page.DataTable.RepetitionType = table.RepetitionType
		page.DataTable.Path = table.Path
		page.DataTable.MaxDefinitionLevel = table.MaxDefinitionLevel
		page.DataTable.MaxRepetitionLevel = table.MaxRepetitionLevel
		page.DataTable.DefinitionLevels = table.DefinitionLevels[i:scan.endIdx]
		page.DataTable.RepetitionLevels = table.RepetitionLevels[i:scan.endIdx]

		// Values in DataTable of a DictPage is nil for optimization.
		// page.DataTable.Values = values

		// A dictionary page leaves DataTable.Values nil, so measure the table's values; one
		// function applies the plain page's rules, so statistics ignore the encoding.
		pageValues := table.Values[i:scan.endIdx]
		setPageStats(page, pageStats{
			values:      pageValues,
			defLevels:   table.DefinitionLevels[i:scan.endIdx],
			maxDefLevel: table.MaxDefinitionLevel,
			minVal:      scan.minVal,
			maxVal:      scan.maxVal,
			nullCount:   scan.nullCount,
		}, omitStats, table.Schema)
		page.Schema = table.Schema
		page.CompressType = opt.CompressType
		page.Path = table.Path
		page.Info = table.Info

		page.computeLevelHistograms(pageValues)

		bitWidth := int32(0)
		if len(dictRec.DictSlice) > 1 {
			bitWidth = int32(bits.Len(uint(len(dictRec.DictSlice) - 1)))
		}
		if err = compressAndSerializeDictDataPage(page, bitWidth, scan.values, opt); err != nil {
			return nil, 0, fmt.Errorf("compress and serialize dict data page: %w", err)
		}
		page.dictionaryIndices = append([]int32{}, scan.values...)

		totSize += int64(len(page.RawData))
		res = append(res, page)
		i = scan.endIdx
	}
	return res, totSize, nil
}

// FinalizeDictDataPagesWithOption rewrites buffered pages with bitWidth.
func FinalizeDictDataPagesWithOption(pages []*Page, bitWidth int32, opt PageWriteOption) error {
	for i, page := range pages {
		if page == nil || page.dictionaryIndices == nil {
			continue
		}
		if err := compressAndSerializeDictDataPage(page, bitWidth, page.dictionaryIndices, opt); err != nil {
			return fmt.Errorf("finalize dict data page %d: %w", i, err)
		}
		page.dictionaryIndices = nil
		page.DataTable = nil
	}
	return nil
}

func compressAndSerializeDictDataPage(page *Page, bitWidth int32, values []int32, opt PageWriteOption) error {
	if opt.DataPageVersion == 2 {
		repLevels, defLevels, compressedValues, err := page.dictDataPageV2Compress(opt.CompressType, bitWidth, values, opt.Compressor)
		if err != nil {
			return fmt.Errorf("compress dict data page v2: %w", err)
		}
		return serializePage(page, opt, repLevels, defLevels, compressedValues)
	}
	compressedData, err := page.dictDataPageCompress(opt.CompressType, bitWidth, values, opt.Compressor)
	if err != nil {
		return fmt.Errorf("compress dict data page: %w", err)
	}
	return serializePage(page, opt, compressedData)
}

func (page *Page) dictDataPageCompress(compressType format.CompressionCodec, bitWidth int32, values []int32, c *compress.Compressor) ([]byte, error) {
	valuesRawBuf := []byte{byte(bitWidth)}
	valuesRawBuf = append(valuesRawBuf, encoding.WriteRLEInt32(values, bitWidth)...)

	var definitionLevelBuf []byte
	var err error
	if page.DataTable.MaxDefinitionLevel > 0 {
		definitionLevelBuf, err = encoding.WriteRLEBitPackedHybridInt32(
			page.DataTable.DefinitionLevels,
			int32(bits.Len32(uint32(page.DataTable.MaxDefinitionLevel))),
		)
		if err != nil {
			return nil, fmt.Errorf("encode definition levels: %w", err)
		}
	}

	var repetitionLevelBuf []byte
	if page.DataTable.MaxRepetitionLevel > 0 {
		repetitionLevelBuf, err = encoding.WriteRLEBitPackedHybridInt32(
			page.DataTable.RepetitionLevels,
			int32(bits.Len32(uint32(page.DataTable.MaxRepetitionLevel))),
		)
		if err != nil {
			return nil, fmt.Errorf("encode repetition levels: %w", err)
		}
	}

	// dataBuf = repetitionBuf + definitionBuf + valuesRawBuf
	var dataBuf []byte
	dataBuf = append(dataBuf, repetitionLevelBuf...)
	dataBuf = append(dataBuf, definitionLevelBuf...)
	dataBuf = append(dataBuf, valuesRawBuf...)

	dataEncodeBuf, err := resolveCompressor(c).Compress(dataBuf, compressType)
	if err != nil {
		return nil, fmt.Errorf("compress dict data: %w", err)
	}

	var h headerInt32s
	page.Header = format.NewPageHeader()
	page.Header.Type = format.PageType_DATA_PAGE
	page.Header.CompressedPageSize = h.narrow(len(dataEncodeBuf), "compressed page size")
	page.Header.UncompressedPageSize = h.narrow(len(dataBuf), "uncompressed page size")
	page.Header.DataPageHeader = format.NewDataPageHeader()
	page.Header.DataPageHeader.NumValues = h.narrow(len(page.DataTable.DefinitionLevels), "value count")
	page.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_RLE
	page.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_RLE
	page.Header.DataPageHeader.Encoding = format.Encoding_RLE_DICTIONARY
	if h.err != nil {
		return nil, h.err
	}

	page.Header.DataPageHeader.Statistics = format.NewStatistics()
	if err := page.setPageStatistics(page.Header.DataPageHeader.Statistics); err != nil {
		return nil, fmt.Errorf("set dict page statistics: %w", err)
	}

	return dataEncodeBuf, nil
}

func (page *Page) dictDataPageV2Compress(compressType format.CompressionCodec, bitWidth int32, values []int32, c *compress.Compressor) ([]byte, []byte, []byte, error) {
	valuesRawBuf := append([]byte{byte(bitWidth)}, encoding.WriteRLEInt32(values, bitWidth)...)

	var definitionLevelBuf []byte
	if page.DataTable.MaxDefinitionLevel > 0 {
		definitionLevelBuf = encoding.WriteRLEInt32(
			page.DataTable.DefinitionLevels,
			int32(bits.Len32(uint32(page.DataTable.MaxDefinitionLevel))),
		)
	}

	var repetitionLevelBuf []byte
	var numRows int32
	if page.DataTable.MaxRepetitionLevel > 0 {
		repetitionLevelBuf = encoding.WriteRLEInt32(
			page.DataTable.RepetitionLevels,
			int32(bits.Len32(uint32(page.DataTable.MaxRepetitionLevel))),
		)
		for _, level := range page.DataTable.RepetitionLevels {
			if level == 0 {
				numRows++
			}
		}
	} else {
		numRows = int32(len(page.DataTable.DefinitionLevels))
	}

	compressedValues, err := resolveCompressor(c).Compress(valuesRawBuf, compressType)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("compress dict data: %w", err)
	}
	isCompressed := len(compressedValues) < len(valuesRawBuf)
	if !isCompressed {
		compressedValues = valuesRawBuf
	}

	// NumRows and NumNulls never exceed NumValues, so checking it covers them.
	var h headerInt32s
	page.Header = format.NewPageHeader()
	page.Header.Type = format.PageType_DATA_PAGE_V2
	page.Header.CompressedPageSize = h.narrow(len(repetitionLevelBuf)+len(definitionLevelBuf)+len(compressedValues), "compressed page size")
	page.Header.UncompressedPageSize = h.narrow(len(repetitionLevelBuf)+len(definitionLevelBuf)+len(valuesRawBuf), "uncompressed page size")
	page.Header.DataPageHeaderV2 = format.NewDataPageHeaderV2()
	page.Header.DataPageHeaderV2.NumValues = h.narrow(len(page.DataTable.DefinitionLevels), "value count")
	page.Header.DataPageHeaderV2.NumNulls = int32(len(page.DataTable.DefinitionLevels) - len(values))
	page.Header.DataPageHeaderV2.NumRows = numRows
	page.Header.DataPageHeaderV2.Encoding = format.Encoding_RLE_DICTIONARY
	page.Header.DataPageHeaderV2.DefinitionLevelsByteLength = h.narrow(len(definitionLevelBuf), "definition levels byte length")
	page.Header.DataPageHeaderV2.RepetitionLevelsByteLength = h.narrow(len(repetitionLevelBuf), "repetition levels byte length")
	page.Header.DataPageHeaderV2.IsCompressed = isCompressed
	if h.err != nil {
		return nil, nil, nil, h.err
	}
	page.Header.DataPageHeaderV2.Statistics = format.NewStatistics()
	if err := page.setPageStatistics(page.Header.DataPageHeaderV2.Statistics); err != nil {
		return nil, nil, nil, fmt.Errorf("set dict page statistics: %w", err)
	}

	return repetitionLevelBuf, definitionLevelBuf, compressedValues, nil
}
