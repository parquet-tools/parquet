package reader

import (
	"context"
	"fmt"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/pio"
)

// GetAllPageHeaders returns metadata for all pages in a column chunk using ctx.
func (pr *ParquetReader) GetAllPageHeaders(ctx context.Context, rgIndex, colIndex int) ([]PageHeaderInfo, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	if rgIndex < 0 || rgIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rgIndex, len(pr.Footer.RowGroups)-1)
	}

	rg := pr.Footer.RowGroups[rgIndex]
	if colIndex < 0 || colIndex >= len(rg.Columns) {
		return nil, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", colIndex, len(rg.Columns)-1)
	}

	column := rg.Columns[colIndex]
	decryptor, err := pr.pageInspectionDecryptor(rg, column, int16(rgIndex), int16(colIndex))
	if err != nil {
		return nil, err
	}
	rs, err := pio.NewSectionReader(ctx, pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return nil, err
	}
	return readAllPageHeaders(ctx, rs, column, decryptor, pr.resolvedMaxPageSize())
}

// GetFirstDataPageHeader returns first-page metadata in a column chunk using ctx.
func (pr *ParquetReader) GetFirstDataPageHeader(ctx context.Context, rgIndex, colIndex int) (*PageHeaderInfo, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	if rgIndex < 0 || rgIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rgIndex, len(pr.Footer.RowGroups)-1)
	}

	rg := pr.Footer.RowGroups[rgIndex]
	if colIndex < 0 || colIndex >= len(rg.Columns) {
		return nil, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", colIndex, len(rg.Columns)-1)
	}

	column := rg.Columns[colIndex]
	decryptor, err := pr.pageInspectionDecryptor(rg, column, int16(rgIndex), int16(colIndex))
	if err != nil {
		return nil, err
	}
	rs, err := pio.NewSectionReader(ctx, pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return nil, err
	}
	return readFirstDataPageHeader(ctx, rs, column, decryptor, pr.resolvedMaxPageSize())
}

// ReadDictionaryPageValues reads dictionary-page values at offset using ctx.
func (pr *ParquetReader) ReadDictionaryPageValues(ctx context.Context, offset int64, codec format.CompressionCodec, physicalType format.Type) ([]interface{}, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	encrypted, err := pr.pageOffsetEncrypted(offset)
	if err != nil {
		return nil, err
	}
	if encrypted {
		return nil, fmt.Errorf("dictionary page inspection is not supported for encrypted columns at offset %d; use ReadDictionaryPageValuesInColumn", offset)
	}

	// Read page header at the offset
	contextFile, err := pio.NewSectionReader(ctx, pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return nil, err
	}
	pageHeader, _, err := readPageHeader(ctx, contextFile, offset, nil, pr.resolvedMaxPageSize())
	if err != nil {
		return nil, fmt.Errorf("read page header: %w", err)
	}

	// Verify it's a dictionary page
	if pageHeader.Type != format.PageType_DICTIONARY_PAGE {
		return nil, fmt.Errorf("expected dictionary page but got %v", pageHeader.Type)
	}

	// Read and decode the page data
	data, err := ReadPageData(contextFile, offset, pageHeader, codec, pr.pageReadOptions(ctx, nil))
	if err != nil {
		return nil, fmt.Errorf("read page data: %w", err)
	}

	values, err := DecodeDictionaryPage(data, pageHeader, physicalType)
	if err != nil {
		return nil, fmt.Errorf("decode dictionary page: %w", err)
	}

	return pr.inspectionValues(values, &format.SchemaElement{Type: &physicalType}), nil
}

// ReadDictionaryPageValuesInColumn reads column dictionary values using ctx.
func (pr *ParquetReader) ReadDictionaryPageValuesInColumn(ctx context.Context, rgIndex, colIndex int) ([]interface{}, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	if rgIndex < 0 || rgIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rgIndex, len(pr.Footer.RowGroups)-1)
	}
	rg := pr.Footer.RowGroups[rgIndex]
	if colIndex < 0 || colIndex >= len(rg.Columns) {
		return nil, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", colIndex, len(rg.Columns)-1)
	}

	column := rg.Columns[colIndex]
	if column == nil || column.MetaData == nil {
		return nil, fmt.Errorf("column %d metadata is nil", colIndex)
	}
	if !column.MetaData.IsSetDictionaryPageOffset() {
		return nil, fmt.Errorf("column %d does not have a dictionary page", colIndex)
	}

	decryptor, err := pr.pageInspectionDecryptor(rg, column, int16(rgIndex), int16(colIndex))
	if err != nil {
		return nil, err
	}

	offset := column.MetaData.GetDictionaryPageOffset()
	contextFile, err := pio.NewSectionReader(ctx, pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return nil, err
	}
	pageHeader, headerSize, err := readPageHeader(ctx, contextFile, offset, decryptor, pr.resolvedMaxPageSize())
	if err != nil {
		return nil, fmt.Errorf("read page header: %w", err)
	}
	if pageHeader.Type != format.PageType_DICTIONARY_PAGE {
		return nil, fmt.Errorf("expected dictionary page but got %v", pageHeader.Type)
	}

	data, err := readPageBody(contextFile, offset+headerSize, pageHeader, column.MetaData.GetCodec(), *pr.pageReadOptions(ctx, decryptor))
	if err != nil {
		return nil, fmt.Errorf("read page data: %w", err)
	}

	physicalType := column.MetaData.GetType()
	se := &format.SchemaElement{Type: &physicalType}
	if physicalType == format.Type_BYTE_ARRAY || physicalType == format.Type_FIXED_LEN_BYTE_ARRAY {
		if leaf := fileLeaf(pr.Footer, colIndex); leaf != nil {
			se = leaf
		}
	}
	var width int32
	if physicalType == format.Type_FIXED_LEN_BYTE_ARRAY {
		width = se.GetTypeLength()
	}
	values, err := decodeDictionaryPage(data, pageHeader, physicalType, width)
	if err != nil {
		return nil, fmt.Errorf("decode dictionary page: %w", err)
	}
	return pr.inspectionValues(values, se), nil
}

// pageInspectionDecryptor builds a PageDecryptor when the column is encrypted
// and returns nil for plaintext columns. Missing keys surface the standard
// "decryption key required for column" error. rowGroupOrdinal is the index
// fallback used when the row group does not carry an explicit ordinal.
func (pr *ParquetReader) pageInspectionDecryptor(rg *format.RowGroup, column *format.ColumnChunk, rowGroupOrdinal, columnOrdinal int16) (*layout.PageDecryptor, error) {
	if column == nil || column.GetCryptoMetadata() == nil {
		return nil, nil
	}
	algorithm := pr.encryptionAlgorithm()
	if algorithm == nil {
		return nil, fmt.Errorf("encrypted column missing file encryption algorithm")
	}
	aadPrefix, aadFileUnique, err := pr.footerAADParts(algorithm)
	if err != nil {
		return nil, fmt.Errorf("footer AAD: %w", err)
	}
	key, err := pr.resolveColumnKey(column)
	if err != nil {
		return nil, fmt.Errorf("resolve column key: %w", err)
	}
	pageAlgorithm := layout.PageEncryptionAESGCM
	if algorithm.IsSetAES_GCM_CTR_V1() {
		pageAlgorithm = layout.PageEncryptionAESGCMCTR
	}
	if rg != nil && rg.IsSetOrdinal() {
		rowGroupOrdinal = rg.GetOrdinal()
	}
	return &layout.PageDecryptor{
		Algorithm:       pageAlgorithm,
		Key:             key,
		AADPrefix:       aadPrefix,
		AADFileUnique:   aadFileUnique,
		RowGroupOrdinal: rowGroupOrdinal,
		ColumnOrdinal:   columnOrdinal,
	}, nil
}

// pageOffsetEncrypted reports whether offset lies in an encrypted column's
// payload region (data, dictionary, index, or bloom-filter page). It returns an
// error if the footer carries an encrypted column whose metadata is missing
// entirely, which indicates a corrupted file.
func (pr *ParquetReader) pageOffsetEncrypted(offset int64) (bool, error) {
	if pr == nil || pr.Footer == nil {
		return false, nil
	}
	pr.encryptedPageOffsetOnce.Do(pr.buildEncryptedPageOffsets)
	if pr.encryptedPageOffsetsErr != nil {
		return false, pr.encryptedPageOffsetsErr
	}
	_, ok := pr.encryptedPageOffsets[offset]
	return ok, nil
}

// buildEncryptedPageOffsets populates encryptedPageOffsets with every per-column
// offset that belongs to an encrypted column. CryptoMetadata is the only signal
// used to decide that a column is encrypted, because ReadFooter has already
// decrypted any EncryptedColumnMetadata for which a key was available. Columns
// whose metadata was deferred (EncryptedColumnMetadata set but MetaData not yet
// populated) are skipped: their offsets are unknown, and the caller cannot read
// those pages without a key anyway. A column with CryptoMetadata but no
// MetaData and no EncryptedColumnMetadata is treated as a corrupted file and
// recorded as encryptedPageOffsetsErr.
func (pr *ParquetReader) buildEncryptedPageOffsets() {
	offsets := make(map[int64]struct{})
	for rowGroupIndex, rowGroup := range pr.Footer.GetRowGroups() {
		if rowGroup == nil {
			continue
		}
		for columnIndex, column := range rowGroup.GetColumns() {
			if column == nil || column.GetCryptoMetadata() == nil {
				continue
			}
			if column.MetaData == nil {
				if column.IsSetEncryptedColumnMetadata() {
					continue
				}
				pr.encryptedPageOffsetsErr = fmt.Errorf("row group %d column %d: encrypted column is missing metadata", rowGroupIndex, columnIndex)
				pr.encryptedPageOffsets = nil
				return
			}
			meta := column.MetaData
			offsets[meta.GetDataPageOffset()] = struct{}{}
			if meta.IsSetDictionaryPageOffset() {
				offsets[meta.GetDictionaryPageOffset()] = struct{}{}
			}
			if meta.IsSetIndexPageOffset() {
				offsets[meta.GetIndexPageOffset()] = struct{}{}
			}
			if meta.IsSetBloomFilterOffset() {
				offsets[meta.GetBloomFilterOffset()] = struct{}{}
			}
		}
	}
	pr.encryptedPageOffsets = offsets
}
