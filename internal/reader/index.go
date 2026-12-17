package reader

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
	"github.com/parquet-tools/parquet/internal/schema"
)

// ReadColumnIndex skips unusable indexes and reports malformed text bounds when UTF-8 enforcement is enabled.
func (pr *ParquetReader) ReadColumnIndex(ctx context.Context, rowGroupIndex, columnIndex int) (*format.ColumnIndex, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	column, rowGroupOrdinal, columnOrdinal, err := pr.indexColumn(rowGroupIndex, columnIndex)
	if err != nil {
		return nil, fmt.Errorf("locate column for column index: %w", err)
	}
	if !column.IsSetColumnIndexOffset() || !column.IsSetColumnIndexLength() {
		return nil, nil
	}

	// A physical fallback cannot recover the ordering the writer used.
	leaf := fileLeaf(pr.Footer, columnIndex)
	if leaf != nil && schema.ValidateAnnotation(leaf) != nil {
		return nil, nil
	}

	buf, err := pr.readIndexModule(ctx, column, rowGroupOrdinal, columnOrdinal, column.GetColumnIndexOffset(), column.GetColumnIndexLength(), encryption.ModuleColumnIndex)
	if err != nil {
		return nil, fmt.Errorf("read column index module: %w", err)
	}
	index := format.NewColumnIndex()
	if err := readCompactThrift(ctx, buf, index); err != nil {
		return nil, fmt.Errorf("read column index: %w", err)
	}
	if leaf != nil {
		if ok, err := pr.validColumnIndexBounds(leaf, index); !ok {
			return nil, err
		}
	}
	return index, nil
}

func (pr *ParquetReader) validColumnIndexBounds(schemaElement *format.SchemaElement, index *format.ColumnIndex) (bool, error) {
	if index == nil || len(index.NullPages) != len(index.MinValues) || len(index.NullPages) != len(index.MaxValues) {
		return false, nil
	}
	valid := true
	stats := format.Statistics{}
	for i, nullPage := range index.NullPages {
		if nullPage {
			continue
		}
		stats.MinValue = index.MinValues[i]
		stats.MaxValue = index.MaxValues[i]
		if err := pr.validateBoundsUTF8(schemaElement, &stats); err != nil {
			return false, fmt.Errorf("column index page %d: %w", i, err)
		}
		if valid {
			min, max, err := schema.DecodeStatisticsMinMax(schemaElement, &stats)
			valid = err == nil && min != nil && max != nil
			if !valid && !pr.enforceUTF8 {
				break
			}
		}
	}
	return valid, nil
}

// ReadOffsetIndex reads an offset index using ctx.
func (pr *ParquetReader) ReadOffsetIndex(ctx context.Context, rowGroupIndex, columnIndex int) (*format.OffsetIndex, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	return pr.readOffsetIndexWithContext(ctx, rowGroupIndex, columnIndex)
}

// readOffsetIndexWithContext avoids mutating reader-wide context while column
// buffers perform the same SkipRows operation in parallel.
func (pr *ParquetReader) readOffsetIndexWithContext(ctx context.Context, rowGroupIndex, columnIndex int) (*format.OffsetIndex, error) {
	if ctx == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	column, rowGroupOrdinal, columnOrdinal, err := pr.indexColumn(rowGroupIndex, columnIndex)
	if err != nil {
		return nil, fmt.Errorf("locate column for offset index: %w", err)
	}
	if !column.IsSetOffsetIndexOffset() || !column.IsSetOffsetIndexLength() {
		return nil, nil
	}

	buf, err := pr.readIndexModule(ctx, column, rowGroupOrdinal, columnOrdinal, column.GetOffsetIndexOffset(), column.GetOffsetIndexLength(), encryption.ModuleOffsetIndex)
	if err != nil {
		return nil, fmt.Errorf("read offset index module: %w", err)
	}
	index := format.NewOffsetIndex()
	if err := readCompactThrift(ctx, buf, index); err != nil {
		return nil, fmt.Errorf("read offset index: %w", err)
	}
	return index, nil
}

func (pr *ParquetReader) indexColumn(rowGroupIndex, columnIndex int) (*format.ColumnChunk, int16, int16, error) {
	if pr == nil || pr.Footer == nil {
		return nil, 0, 0, fmt.Errorf("reader footer is nil")
	}
	if rowGroupIndex < 0 || rowGroupIndex >= len(pr.Footer.RowGroups) {
		return nil, 0, 0, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rowGroupIndex, len(pr.Footer.RowGroups)-1)
	}
	rowGroup := pr.Footer.RowGroups[rowGroupIndex]
	if rowGroup == nil {
		return nil, 0, 0, fmt.Errorf("row group %d is nil", rowGroupIndex)
	}
	if columnIndex < 0 || columnIndex >= len(rowGroup.Columns) {
		return nil, 0, 0, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", columnIndex, len(rowGroup.Columns)-1)
	}

	rowGroupOrdinal := int16(rowGroupIndex)
	if rowGroup.IsSetOrdinal() {
		rowGroupOrdinal = rowGroup.GetOrdinal()
	}
	return rowGroup.Columns[columnIndex], rowGroupOrdinal, int16(columnIndex), nil
}

func (pr *ParquetReader) readIndexModule(ctx context.Context, column *format.ColumnChunk, rowGroupOrdinal, columnOrdinal int16, offset int64, length int32, moduleType encryption.ModuleType) ([]byte, error) {
	r := pr.readerAt()
	if r == nil {
		return nil, fmt.Errorf("file reader is nil")
	}

	if column.GetCryptoMetadata() == nil {
		return readIndexRange(ctx, r, pr.fileSize, offset, length)
	}

	algorithm := pr.encryptionAlgorithm()
	if algorithm == nil {
		return nil, fmt.Errorf("encrypted index missing file encryption algorithm")
	}
	aadPrefix, aadFileUnique, err := pr.footerAADParts(algorithm)
	if err != nil {
		return nil, fmt.Errorf("footer AAD: %w", err)
	}
	key, err := pr.resolveColumnKey(column)
	if err != nil {
		return nil, fmt.Errorf("resolve column key: %w", err)
	}
	// Read the declared range so the module's length prefix can't run past it.
	buf, err := readIndexRange(ctx, r, pr.fileSize, offset, length)
	if err != nil {
		return nil, err
	}
	module, err := encryption.DecodeModule(buf)
	if err != nil {
		return nil, fmt.Errorf("read encrypted index module: %w", err)
	}
	aad := encryption.AAD(aadPrefix, aadFileUnique, moduleType, rowGroupOrdinal, columnOrdinal, 0)
	plain, err := encryption.DecryptGCM(key, aad, module)
	if err != nil {
		return nil, fmt.Errorf("decrypt index module: %w", err)
	}
	return plain, nil
}

// readIndexRange reads length bytes at offset after checking the range fits in the file.
func readIndexRange(ctx context.Context, r io.ReaderAt, size, offset int64, length int32) ([]byte, error) {
	if length < 0 {
		return nil, fmt.Errorf("negative index length: %d", length)
	}
	if offset < 0 || (size > 0 && (offset > size || int64(length) > size-offset)) {
		return nil, fmt.Errorf("index at offset %d with length %d exceeds file size %d", offset, length, size)
	}
	buf := make([]byte, length)
	if _, err := pio.ReadFullAt(ctx, r, buf, offset); err != nil {
		return nil, fmt.Errorf("read index module: %w", err)
	}
	return buf, nil
}

type thriftReadable interface {
	Read(context.Context, thrift.TProtocol) error
}

func readCompactThrift(ctx context.Context, buf []byte, v thriftReadable) error {
	protocol := thrift.NewTCompactProtocolConf(thrift.NewStreamTransportR(bytes.NewReader(buf)), &thrift.TConfiguration{})
	return v.Read(ctx, protocol)
}
