package reader

import (
	"context"
	"errors"
	"fmt"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/bloomfilter"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
)

// BloomFilterCheck checks if a value might exist in the given column of the given row group using ctx.
func (pr *ParquetReader) BloomFilterCheck(ctx context.Context, columnPath string, rowGroupIndex int, value any) (bool, error) {
	if err := pr.setContext(ctx); err != nil {
		return false, err
	}
	rg, columnChunk, columnOrdinal, err := pr.locateColumnChunk(columnPath, rowGroupIndex)
	if err != nil {
		return false, err
	}
	// checked before the filter is looked for, so the answer does not depend on whether one was written
	if err := pr.checkFixedWidth(columnPath, columnOrdinal, columnChunk.MetaData.GetType(), value); err != nil {
		return false, err
	}
	if !columnChunk.MetaData.IsSetBloomFilterOffset() {
		// No bloom filter for this column; conservatively return true
		return true, nil
	}

	filter, err := pr.readBloomFilterForColumn(rowGroupIndex, columnOrdinal, rg, columnChunk)
	if err != nil {
		return false, fmt.Errorf("read bloom filter: %w", err)
	}

	hash, err := bloomfilter.HashValue(value, columnChunk.MetaData.GetType())
	if err != nil {
		return false, fmt.Errorf("hash value: %w", err)
	}

	return filter.Check(hash), nil
}

// BloomFilterSize returns one row group's bloom filter bitset size in bytes, 0 when it has none.
func (pr *ParquetReader) BloomFilterSize(ctx context.Context, columnPath string, rowGroupIndex int) (int32, error) {
	// columnPath follows the same rules as BloomFilterCheck
	if err := pr.setContext(ctx); err != nil {
		return 0, err
	}
	rg, columnChunk, columnOrdinal, err := pr.locateColumnChunk(columnPath, rowGroupIndex)
	if err != nil {
		return 0, err
	}
	if !columnChunk.MetaData.IsSetBloomFilterOffset() {
		return 0, nil
	}

	// Only the header is fetched: a bitset reaches 128MB, and an inventory walks every row group.
	size, err := pr.readBloomFilterSizeForColumn(rowGroupIndex, columnOrdinal, rg, columnChunk)
	if err != nil {
		return 0, fmt.Errorf("read bloom filter: %w", err)
	}
	return size, nil
}

// locateColumnChunk resolves a rootless column path to its chunk in one row group.
func (pr *ParquetReader) locateColumnChunk(columnPath string, rowGroupIndex int) (*format.RowGroup, *format.ColumnChunk, int, error) {
	if rowGroupIndex < 0 || rowGroupIndex >= len(pr.Footer.RowGroups) {
		return nil, nil, 0, fmt.Errorf("row group index %d out of range [0, %d)", rowGroupIndex, len(pr.Footer.RowGroups))
	}
	rg := pr.Footer.RowGroups[rowGroupIndex]

	// Prefer the file spelling. Generated names use the internal root.
	rootPath := common.PathToStr([]string{pr.SchemaHandler.GetRootExName(), columnPath})
	inPath, err := pr.SchemaHandler.ConvertToInPathStr(rootPath)
	if errors.Is(err, perr.ErrSchemaMismatch) {
		return nil, nil, 0, err
	}
	if err != nil && pr.SchemaHandler == pr.fileSchemaHandler() {
		inPath, err = pr.SchemaHandler.ConvertToInPathStr(common.PathToStr([]string{pr.SchemaHandler.GetRootInName(), columnPath}))
	}
	if err != nil {
		return nil, nil, 0, fmt.Errorf("column %s not found in row group %d", columnpath.Format(common.StrToPath(columnPath)), rowGroupIndex)
	}

	leaf := pr.columnSchema.leafOrdinal(pr.SchemaHandler, pr.fileSchemaHandler, inPath, pr.caseInsensitive)
	i, err := locateChunk(rg.Columns, int64(rowGroupIndex), pr.fileSchemaHandler(), leaf, func(path []string) bool {
		return columnPathToInPath(pr.SchemaHandler, pr.fileSchemaHandler, path, pr.caseInsensitive) == inPath
	})
	if err != nil {
		return nil, nil, 0, err
	}
	if i < 0 {
		return nil, nil, 0, fmt.Errorf("column %s not found in row group %d", columnpath.Format(common.StrToPath(columnPath)), rowGroupIndex)
	}
	if hiddenChunk(rg.Columns[i]) {
		return nil, nil, 0, pr.hiddenChunkError(rg.Columns[i])
	}
	return rg, rg.Columns[i], i, nil
}

// checkFixedWidth rejects a byte value that is not as wide as its FIXED_LEN_BYTE_ARRAY or INT96 column.
func (pr *ParquetReader) checkFixedWidth(columnPath string, columnOrdinal int, pT format.Type, value any) error {
	var width int
	switch pT {
	case format.Type_INT96:
		width = 12
	case format.Type_FIXED_LEN_BYTE_ARRAY:
		// The chunk ordinal identifies the leaf even when the reader reorders columns.
		leaf := fileLeaf(pr.Footer, columnOrdinal)
		if leaf == nil || leaf.GetType() != pT {
			return fmt.Errorf("column [%s]: chunk %d has no FIXED_LEN_BYTE_ARRAY leaf in the file schema", columnpath.Format(common.StrToPath(columnPath)), columnOrdinal)
		}
		width = int(leaf.GetTypeLength())
	default:
		return nil
	}
	var n int
	switch v := value.(type) {
	case string:
		n = len(v)
	case []byte:
		n = len(v)
	default:
		// left to the hash, which reports a value that is not bytes at all
		return nil
	}
	if width > 0 && n != width {
		return fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", columnpath.Format(common.StrToPath(columnPath)), pT, n, width)
	}
	return nil
}

// fileLeaf returns the footer schema's leaf for a column chunk ordinal, nil when there is none.
func fileLeaf(footer *format.FileMetaData, columnOrdinal int) *format.SchemaElement {
	// chunks follow the file schema's leaves in order, whatever names the reader renamed them to
	leaf := 0
	for i, element := range footer.GetSchema() {
		if i == 0 || element == nil || element.GetNumChildren() > 0 {
			continue
		}
		if leaf == columnOrdinal {
			return element
		}
		leaf++
	}
	return nil
}

func (pr *ParquetReader) readBloomFilterForColumn(rowGroupIndex, columnOrdinal int, rowGroup *format.RowGroup, columnChunk *format.ColumnChunk) (*bloomfilter.Filter, error) {
	offset, opt, err := pr.bloomFilterLocation(rowGroupIndex, columnOrdinal, rowGroup, columnChunk)
	if err != nil {
		return nil, err
	}
	rs, err := pio.NewSectionReader(pr.context(), pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return nil, err
	}
	if opt == nil {
		return bloomfilter.ReadBloomFilter(pr.context(), rs, offset)
	}
	return bloomfilter.ReadEncryptedBloomFilter(rs, offset, *opt)
}

func (pr *ParquetReader) readBloomFilterSizeForColumn(rowGroupIndex, columnOrdinal int, rowGroup *format.RowGroup, columnChunk *format.ColumnChunk) (int32, error) {
	offset, opt, err := pr.bloomFilterLocation(rowGroupIndex, columnOrdinal, rowGroup, columnChunk)
	if err != nil {
		return 0, err
	}
	rs, err := pio.NewSectionReader(pr.context(), pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return 0, err
	}
	if opt == nil {
		return bloomfilter.ReadBloomFilterSize(pr.context(), rs, offset)
	}
	return bloomfilter.ReadEncryptedBloomFilterSize(rs, offset, *opt)
}

// bloomFilterLocation returns a column's bloom filter offset, and its decryption options when encrypted.
func (pr *ParquetReader) bloomFilterLocation(rowGroupIndex, columnOrdinal int, rowGroup *format.RowGroup, columnChunk *format.ColumnChunk) (int64, *bloomfilter.ReadOptions, error) {
	if columnChunk == nil || columnChunk.MetaData == nil {
		return 0, nil, fmt.Errorf("column metadata is nil")
	}
	offset := columnChunk.MetaData.GetBloomFilterOffset()
	if columnChunk.GetCryptoMetadata() == nil {
		return offset, nil, nil
	}

	algorithm := pr.encryptionAlgorithm()
	if algorithm == nil {
		return 0, nil, fmt.Errorf("encrypted bloom filter missing file encryption algorithm")
	}
	aadPrefix, aadFileUnique, err := pr.footerAADParts(algorithm)
	if err != nil {
		return 0, nil, fmt.Errorf("footer AAD: %w", err)
	}
	key, err := pr.resolveColumnKey(columnChunk)
	if err != nil {
		return 0, nil, fmt.Errorf("resolve column key: %w", err)
	}
	rowGroupOrdinal := int16(rowGroupIndex)
	if rowGroup != nil && rowGroup.IsSetOrdinal() {
		rowGroupOrdinal = rowGroup.GetOrdinal()
	}
	// The stored length covers both modules, so it bounds the header module exactly;
	// writers may omit it, in which case the decoder falls back to its own limit.
	return offset, &bloomfilter.ReadOptions{
		Context:             pr.context(),
		Key:                 key,
		AADPrefix:           aadPrefix,
		AADFileUnique:       aadFileUnique,
		RowGroupOrdinal:     rowGroupOrdinal,
		ColumnOrdinal:       int16(columnOrdinal), // the AAD format holds the ordinal in 16 bits
		MaxHeaderModuleSize: int64(columnChunk.MetaData.GetBloomFilterLength()),
	}, nil
}
