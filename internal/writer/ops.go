package writer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// fileMetadata adds the writer-owned application identifier for serialization.
func (pw *ParquetWriter) fileMetadata() *format.FileMetaData {
	f := pw.Footer
	return &format.FileMetaData{
		Version:                  f.Version,
		Schema:                   f.Schema,
		NumRows:                  f.NumRows,
		RowGroups:                f.RowGroups,
		KeyValueMetadata:         f.KeyValueMetadata,
		CreatedBy:                &pw.createdBy,
		ColumnOrders:             f.ColumnOrders,
		EncryptionAlgorithm:      f.EncryptionAlgorithm,
		FooterSigningKeyMetadata: f.FooterSigningKeyMetadata,
	}
}

// Stopped reports whether finalization has begun.
func (pw *ParquetWriter) Stopped() bool { return pw.stopped }

// WriteStop flushes pending rows and writes the footer using ctx.
func (pw *ParquetWriter) WriteStop(ctx context.Context) (retErr error) {
	if pw.stopped {
		return pw.stopErr
	}
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if pw.fileErr != nil {
		pw.stopped = true
		return pw.finishWriteStop(ctx, pw.fileErr)
	}
	defer func() {
		retErr = pw.finishWriteStop(ctx, retErr)
	}()
	finalizeCtx := context.WithoutCancel(ctx)
	if err := pw.setContext(finalizeCtx); err != nil {
		return err
	}
	if pw.SchemaHandler == nil {
		return perr.Errorf(perr.ErrInvalidFile, "writer schema is not initialized")
	}
	pw.stopped = true
	// Until the tail magic is written, a panic the caller recovers from leaves this for the next WriteStop.
	pw.stopErr = errStopInterrupted

	var err error
	if err = pw.flush(true); err != nil {
		return fmt.Errorf("flush before stop: %w", err)
	}
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	pw.RenameSchema()

	if err = pw.writeColumnIndexes(ts); err != nil {
		return fmt.Errorf("write column indexes: %w", err)
	}

	if err = pw.writeOffsetIndexes(ts); err != nil {
		return fmt.Errorf("write offset indexes: %w", err)
	}

	if err = pw.writeBloomFilters(); err != nil {
		return fmt.Errorf("write bloom filters: %w", err)
	}

	pw.setColumnOrders()

	if pw.encryptionState != nil {
		if pw.encryptionState.plaintextFooter {
			pw.Footer.EncryptionAlgorithm = pw.encryptionState.parquetAlgorithm()
			pw.Footer.FooterSigningKeyMetadata = append([]byte(nil), pw.encryptionState.footerKeyMetadata...)
		}
		for rowGroupIndex, rowGroup := range pw.Footer.RowGroups {
			rowGroupOrdinal := int16(rowGroupIndex)
			if rowGroup.IsSetOrdinal() {
				rowGroupOrdinal = rowGroup.GetOrdinal()
			}
			for columnOrdinal, column := range rowGroup.Columns {
				if err := pw.encryptColumnMetadata(rowGroupOrdinal, int16(columnOrdinal), column); err != nil {
					return fmt.Errorf("encrypt column metadata row group %d column %d: %w", rowGroupOrdinal, columnOrdinal, err)
				}
			}
		}
	}

	footerBuf, err := ts.Write(finalizeCtx, pw.fileMetadata())
	if err != nil {
		return fmt.Errorf("serialize footer: %w", err)
	}
	footerBuf, tailMagic, err := pw.encryptFooter(footerBuf)
	if err != nil {
		return fmt.Errorf("encrypt footer: %w", err)
	}

	if _, err = pw.write(footerBuf); err != nil {
		return fmt.Errorf("write footer: %w", err)
	}
	footerSizeBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(footerSizeBuf, uint32(len(footerBuf)))

	if _, err = pw.write(footerSizeBuf); err != nil {
		return fmt.Errorf("write footer size: %w", err)
	}
	if _, err = pw.write([]byte(tailMagic)); err != nil {
		return fmt.Errorf("write magic tail: %w", err)
	}
	pw.stopErr = nil
	return nil
}

func (pw *ParquetWriter) setColumnOrders() {
	// Set ColumnOrders so readers can correctly interpret min/max statistics.
	// One TYPE_ORDER entry per leaf column, per the Parquet spec.
	numCols := pw.SchemaHandler.GetColumnNum()
	pw.Footer.ColumnOrders = make([]*format.ColumnOrder, numCols)
	for i := range numCols {
		pw.Footer.ColumnOrders[i] = &format.ColumnOrder{
			TYPE_ORDER: format.NewTypeDefinedOrder(),
		}
	}
}

func (pw *ParquetWriter) finishWriteStop(ctx context.Context, err error) error {
	if pw.stopped && err != nil {
		if !errors.Is(err, perr.ErrIncompleteFile) {
			err = perr.Wrap(perr.ErrIncompleteFile, err)
		}
		pw.stopErr = perr.Errorf(perr.ErrIncompleteFile, "previous WriteStop failed; file is incomplete: %w", err)
	}
	return errors.Join(ctx.Err(), err)
}

func (pw *ParquetWriter) ensureEncodingsValidated() error {
	if pw.encodingsValidated {
		return nil
	}
	if err := pw.SchemaHandler.ValidateEncodingsForDataPageVersion(pw.dataPageVersion); err != nil {
		return fmt.Errorf("encoding validation: %w", err)
	}
	pw.encodingsValidated = true
	return nil
}

func (pw *ParquetWriter) maybeAutoFlush() error {
	// Without columns the threshold would be zero and every row would flush.
	criSize := pw.np * pw.pageSize * max(pw.SchemaHandler.GetColumnNum(), 1)
	if pw.flushThreshold > 0 && criSize > pw.flushThreshold {
		criSize = pw.flushThreshold
	}
	// Pages split only between rows. This batch can add at most one page per row to each column.
	if pw.rowEncoder.BufferedBytes() >= criSize || pw.rowEncoder.NumRows() >= int64(pw.remainingEncryptedDataPages()) {
		if err := pw.flush(false); err != nil {
			return fmt.Errorf("write: %w", err)
		}
	}
	return nil
}

// Write converts and buffers one object using ctx. If src cannot be converted, the row is rejected
// with a *perr.RowError and the writer remains usable for subsequent rows.
func (pw *ParquetWriter) Write(ctx context.Context, src any) error {
	return pw.WriteValue(ctx, reflect.ValueOf(src))
}

// WriteValue converts and buffers one reflected Go value using ctx.
func (pw *ParquetWriter) WriteValue(ctx context.Context, val reflect.Value) error {
	if err := pw.setContext(ctx); err != nil {
		return err
	}
	if err := pw.checkWritable(); err != nil {
		return err
	}
	if err := pw.ensureEncodingsValidated(); err != nil {
		return err
	}
	if err := pw.rowEncoder.AppendValue(val); err != nil {
		return &perr.RowError{Row: pw.rowsAccepted, Err: err}
	}
	pw.rowsAccepted++
	return pw.maybeAutoFlush()
}

// buildChunks turns the buffered pages into column chunks, by leaf.
func (pw *ParquetWriter) buildChunks() ([]*layout.Chunk, error) {
	leaves := schema.Leaves(pw.SchemaHandler)
	// Writing pages, bloom filters and encryption take chunk k of a row group as leaf k.
	if len(pw.pagesBuf) != len(leaves) {
		return nil, fmt.Errorf("buffered pages for %d columns, but the schema has %d", len(pw.pagesBuf), len(leaves))
	}
	chunks := make([]*layout.Chunk, len(pw.pagesBuf))
	for leaf, pages := range pw.pagesBuf {
		compressionType := pw.compressionType
		if info := pw.SchemaHandler.Infos[leaves[leaf]]; info != nil && info.CompressionCodec != nil {
			compressionType = *info.CompressionCodec
		}

		var chunk *layout.Chunk
		var err error
		if hasDictionaryDataPage(pages) {
			if chunk, err = pw.buildDictionaryChunk(leaf, pages, compressionType); err != nil {
				return nil, err
			}
		} else if chunk, err = layout.PagesToChunk(pages); err != nil {
			return nil, fmt.Errorf("convert pages to chunk for column %s: %w", pw.leafName(leaf), err)
		}
		chunks[leaf] = chunk
		if chunk != nil && len(chunk.Pages) > 0 {
			layout.TruncateBinaryStatistics(chunk.ChunkHeader.MetaData.Statistics, chunk.Pages[len(chunk.Pages)-1].Schema, pw.binaryMinMaxTruncateLength)
		}
		if err := pw.applyDistinctCount(leaf, chunk); err != nil {
			return nil, err
		}
	}
	return chunks, nil
}

// leafName formats the file path of the column at leaf for a message.
func (pw *ParquetWriter) leafName(leaf int) string {
	return columnpath.Format(pw.fileColumnPath(leaf))
}

func (pw *ParquetWriter) buildRowGroup(chunks []*layout.Chunk) *layout.RowGroup {
	rowGroup := layout.NewRowGroup()
	rowGroup.RowGroupHeader.Columns = make([]*format.ColumnChunk, 0)

	for _, chunk := range chunks {
		rowGroup.Chunks = append(rowGroup.Chunks, chunk)
		rowGroup.RowGroupHeader.TotalByteSize += chunk.ChunkHeader.MetaData.TotalUncompressedSize
		rowGroup.RowGroupHeader.Columns = append(rowGroup.RowGroupHeader.Columns, chunk.ChunkHeader)
	}
	rowGroup.RowGroupHeader.NumRows = pw.numRows
	rowGroup.RowGroupHeader.SortingColumns = cloneSortingColumns(pw.sortingColumns)
	pw.numRows = 0
	return rowGroup
}

// Flush flushes buffered rows using ctx. When flag is true, a new row group is finalized and written.
func (pw *ParquetWriter) Flush(ctx context.Context, flag bool) error {
	if err := pw.setContext(ctx); err != nil {
		return err
	}
	if pw.fileErr != nil {
		return pw.fileErr
	}
	if pw.stopped {
		return perr.Errorf(perr.ErrWriterClosed, "writer stopped")
	}
	return pw.flush(flag)
}

// errStopInterrupted and errFlushInterrupted mark a call that panicked, possibly between writes to the destination.
var (
	errStopInterrupted  = perr.Errorf(perr.ErrIncompleteFile, "previous WriteStop was interrupted by a panic; file is incomplete")
	errFlushInterrupted = perr.Errorf(perr.ErrIncompleteFile, "flush was interrupted by a panic")
)

// flush runs flushBuffered so that a panic the caller recovers from leaves the file marked incomplete.
func (pw *ParquetWriter) flush(flag bool) error {
	pw.fileErr = errFlushInterrupted
	err := pw.flushBuffered(flag)
	if pw.fileErr == errFlushInterrupted {
		pw.fileErr = nil
	}
	return err
}

// flushBuffered converts buffered rows to pages and, with flag or a full row group, writes the row group.
func (pw *ParquetWriter) flushBuffered(flag bool) error {
	if pw.SchemaHandler == nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "schema handler not initialized")
	}
	if err := pw.flushTables(); err != nil {
		return fmt.Errorf("flush objects during flush: %w", err)
	}

	noColumns := pw.SchemaHandler.GetColumnNum() == 0
	hasRows := len(pw.pagesBuf) > 0 || (noColumns && pw.numRows > 0)
	rgLimit := pw.rowGroupSize
	if pw.flushThreshold > 0 && pw.flushThreshold < rgLimit {
		rgLimit = pw.flushThreshold
	}
	flushGroup := hasRows && (flag || pw.size >= rgLimit || pw.remainingEncryptedDataPages() <= 0)
	if flushGroup {
		if pw.encryptionState != nil {
			if err := pw.validateEncryptionOrdinals(); err != nil {
				return err
			}
		}
		chunks, err := pw.buildChunks()
		if err != nil {
			return fmt.Errorf("build chunks: %w", err)
		}
		clear(pw.dictRecs)

		rowGroup := pw.buildRowGroup(chunks)

		rowGroupOrdinal := int16(len(pw.Footer.RowGroups))
		if pw.encryptionState != nil {
			rowGroup.RowGroupHeader.Ordinal = &rowGroupOrdinal
		}
		for k := range len(rowGroup.Chunks) {
			if err := pw.writeChunkPages(rowGroup.Chunks[k], rowGroupOrdinal, int16(k)); err != nil {
				pw.fileErr = perr.Errorf(perr.ErrIncompleteFile, "write chunk pages row group %d column %d: %w", rowGroupOrdinal, k, err)
				return pw.fileErr
			}
		}

		pw.Footer.RowGroups = append(pw.Footer.RowGroups, rowGroup.RowGroupHeader)

		if err := pw.serializeBloomFilters(); err != nil {
			pw.fileErr = perr.Errorf(perr.ErrIncompleteFile, "serialize bloom filters: %w", err)
			return pw.fileErr
		}

		pw.maxEncryptedPagesBuffered = 0
		pw.size = 0
		pw.pagesBuf = nil
		pw.distinctCounts = nil
	}
	return nil
}
