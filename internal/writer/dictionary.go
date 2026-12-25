package writer

import (
	"fmt"
	"math/bits"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/layout"
)

func usesDictionaryEncoding(table *layout.Table) bool {
	return table.Info.Encoding == format.Encoding_PLAIN_DICTIONARY ||
		table.Info.Encoding == format.Encoding_RLE_DICTIONARY
}

func isDictionaryDataPage(page *layout.Page) bool {
	if page == nil || page.Header == nil {
		return false
	}
	if page.Header.DataPageHeader != nil {
		return page.Header.DataPageHeader.Encoding == format.Encoding_RLE_DICTIONARY
	}
	if page.Header.DataPageHeaderV2 != nil {
		return page.Header.DataPageHeaderV2.Encoding == format.Encoding_RLE_DICTIONARY
	}
	return false
}

// tableToDictPages encodes table against its column's recorder in dictRecs, which the caller has sized.
func (pw *ParquetWriter) tableToDictPages(leaf int, table *layout.Table, compressionType format.CompressionCodec, compressor *compress.Compressor) ([]*layout.Page, error) {
	// Each column has its own slot, so pages built in parallel never share one.
	dictRec := pw.dictRecs[leaf]
	if dictRec == nil {
		dictRec = layout.NewDictRecWithLimit(*table.Schema.Type, pw.maxDictionarySize)
		pw.dictRecs[leaf] = dictRec
	}

	pages, _, err := layout.TableToDictDataPagesWithOption(dictRec, table, layout.PageWriteOption{
		Context:         pw.context(),
		PageSize:        int32(pw.pageSize),
		CompressType:    compressionType,
		WriteCRC:        pw.writeCRC,
		Compressor:      compressor,
		DataPageVersion: pw.dataPageVersion,
	})
	if err != nil {
		return nil, fmt.Errorf("build dict pages for column [%s]: %w", columnpath.Format(table.Path), err)
	}
	return pages, nil
}

func hasDictionaryDataPage(pages []*layout.Page) bool {
	for _, page := range pages {
		if page == nil {
			continue
		}
		if isDictionaryDataPage(page) {
			return true
		}
		if page.Header == nil && page.Info != nil &&
			(page.Info.Encoding == format.Encoding_PLAIN_DICTIONARY ||
				page.Info.Encoding == format.Encoding_RLE_DICTIONARY) {
			return true
		}
	}
	return false
}

func (pw *ParquetWriter) buildDictionaryChunk(leaf int, pages []*layout.Page, compressionType format.CompressionCodec) (*layout.Chunk, error) {
	if leaf >= len(pw.dictRecs) || pw.dictRecs[leaf] == nil {
		return nil, fmt.Errorf("missing dictionary recorder for column %s", pw.leafName(leaf))
	}
	dictRec := pw.dictRecs[leaf]
	bitWidth := int32(0)
	if len(dictRec.DictSlice) > 1 {
		bitWidth = int32(bits.Len(uint(len(dictRec.DictSlice) - 1)))
	}
	if err := layout.FinalizeDictDataPagesWithOption(pages, bitWidth, layout.PageWriteOption{
		Context:         pw.context(),
		CompressType:    compressionType,
		DataPageVersion: pw.dataPageVersion,
		WriteCRC:        pw.writeCRC,
		Compressor:      pw.compressorForColumn(leaf),
	}); err != nil {
		return nil, fmt.Errorf("finalize dict data pages for column %s: %w", pw.leafName(leaf), err)
	}
	dictPage, _, err := layout.DictRecToDictPageWithOption(dictRec, layout.PageWriteOption{
		Context:      pw.context(),
		PageSize:     int32(pw.pageSize),
		CompressType: compressionType,
		WriteCRC:     pw.writeCRC,
		Compressor:   pw.compressorForColumn(leaf),
	})
	if err != nil {
		return nil, fmt.Errorf("convert dict rec to dict page for column %s: %w", pw.leafName(leaf), err)
	}
	chunk, err := layout.PagesToDictChunk(append([]*layout.Page{dictPage}, pages...))
	if err != nil {
		return nil, fmt.Errorf("convert pages to dict chunk for column %s: %w", pw.leafName(leaf), err)
	}
	return chunk, nil
}
