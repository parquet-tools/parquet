package reader

import (
	"errors"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
)

type columnBufferReader struct {
	buffer    *ColumnBufferType
	offset    int64
	remaining int64
	endsChunk bool // the read runs to the end of the column chunk
}

func (r *columnBufferReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	if r.buffer.Reader != nil {
		end, ok, err := r.buffer.Reader.cachedEnd(r.buffer.context(), r.buffer, r.offset, r.offset+int64(len(p)))
		if err != nil {
			return 0, err
		}
		// Stopping at the end of the cached bytes lets the next read move the window instead of missing the cache.
		if ok {
			p = p[:end-r.offset]
		}
	}
	n, err := pio.ReadAt(r.buffer.context(), r.buffer.r, p, r.offset)
	r.offset += int64(n)
	r.remaining -= int64(n)
	if r.remaining == 0 && r.endsChunk && r.buffer.Reader != nil {
		r.buffer.Reader.finishChunk(r.buffer, r.buffer.RowGroupIndex-1)
	}
	if errors.Is(err, io.EOF) {
		if n == len(p) {
			return n, nil
		}
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

// appendNullChunk appends an empty chunk's rows as nulls, advancing counts as a page merge would,
// with bounded allocation; a column missing from the schema map is rejected.
func (cbt *ColumnBufferType) appendNullChunk() error {
	if cbt.SchemaHandler == nil {
		return fmt.Errorf("read page: schema handler is nil")
	}
	index, exists := cbt.SchemaHandler.MapIndex[cbt.PathStr]
	if !exists || index < 0 || int(index) >= len(cbt.SchemaHandler.SchemaElements) {
		return fmt.Errorf("read page: no schema element for column %s", columnDisplayName(cbt.SchemaHandler, cbt.PathStr))
	}

	// One null per row group row, as NumValues counts leaf values, which can exceed rows
	// in a repeated column; the declared values still count as consumed.
	numRows := cbt.currentRowGroupNumRows()
	if numRows < 0 {
		return fmt.Errorf("read page: column chunk row count is negative: %d", numRows)
	}
	// num_rows comes from the footer, so NoSizeLimit keeps the default cap rather than lifting it.
	maxAllocation := cbt.PageReadOptions.MaxPageSize
	if maxAllocation <= 0 {
		maxAllocation = layout.DefaultMaxPageSize
	}
	// Each row grows one interface and two int32 slices; bound that directly, as
	// row count need not relate to file size.
	const syntheticNullRowBytes int64 = 24
	if numRows > maxAllocation/syntheticNullRowBytes {
		return fmt.Errorf("read page: synthetic null row count %d exceeds allocation limit %d",
			numRows, maxAllocation)
	}
	if cbt.DataTable == nil {
		cbt.DataTable = layout.NewEmptyTable()
		cbt.DataTable.Schema = cbt.SchemaHandler.SchemaElements[index]
		cbt.DataTable.Path = common.StrToPath(cbt.PathStr)
	}

	for range numRows {
		cbt.DataTable.Values = append(cbt.DataTable.Values, nil)
		cbt.DataTable.RepetitionLevels = append(cbt.DataTable.RepetitionLevels, int32(0))
		cbt.DataTable.DefinitionLevels = append(cbt.DataTable.DefinitionLevels, int32(0))
	}
	cbt.DataTableNumRows += numRows
	cbt.ChunkReadValues += cbt.ChunkHeader.MetaData.GetNumValues()
	return nil
}

// currentRowGroupNumRows returns the loaded chunk's row group row count, or the chunk's value
// count, right for flat columns, when the row group cannot be found.
func (cbt *ColumnBufferType) currentRowGroupNumRows() int64 {
	if cbt.Footer != nil {
		rowGroups := cbt.Footer.GetRowGroups()
		if idx := cbt.RowGroupIndex - 1; idx >= 0 && idx < int64(len(rowGroups)) && rowGroups[idx] != nil {
			return rowGroups[idx].GetNumRows()
		}
	}
	return cbt.ChunkHeader.MetaData.GetNumValues()
}

// errColumnExhausted signals that no more row groups remain for the column.
var errColumnExhausted = errors.New("column exhausted")

// pageError preserves decoder diagnostics when an expected part of a page is missing.
func pageError(err error) error {
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return perr.Wrap(perr.ErrInvalidFile, err)
	}
	if errors.Is(err, io.EOF) {
		return perr.Errorf(perr.ErrInvalidFile, "%v: %w", err, io.ErrUnexpectedEOF)
	}
	return err
}

// emptyChunkAtCursor peeks one byte to report whether the cursor is at EOF, a normal end, unlike
// an EOF after a page header, which is truncation and must not become nulls.
func (cbt *ColumnBufferType) emptyChunkAtCursor() bool {
	if cbt.ThriftReader == nil {
		return false
	}
	_, err := cbt.ThriftReader.Peek(1)
	return errors.Is(err, io.EOF)
}

// chunkReadStarted reports whether any page from the current chunk has been read.
// Dictionary pages do not advance ChunkReadValues, so DictPage must be checked too.
func (cbt *ColumnBufferType) chunkReadStarted() bool {
	return cbt.ChunkReadValues > 0 || cbt.DictPage != nil
}

func (cbt *ColumnBufferType) ReadPage() error {
	if err := cbt.context().Err(); err != nil {
		return err
	}
	for cbt.ChunkHeader == nil || cbt.ChunkHeader.MetaData == nil || cbt.ChunkReadValues >= cbt.ChunkHeader.MetaData.NumValues {
		// Current chunk is exhausted; advance to the next row group and retry.
		if err := cbt.NextRowGroup(); err != nil {
			if err == io.EOF {
				return errColumnExhausted
			}
			return fmt.Errorf("move to next row group: %w", err)
		}
	}

	if cbt.Reader != nil {
		if err := cbt.Reader.requirePageDecryptor(cbt); err != nil {
			return fmt.Errorf("require page decryptor: %w", err)
		}
		if !cbt.chunkReadStarted() && cbt.pendingPage == nil && !cbt.hasIndexedPageCursor() {
			if err := cbt.Reader.prefetchChunk(cbt.context(), cbt); err != nil {
				return fmt.Errorf("prefetch row group %d: %w", cbt.RowGroupIndex-1, err)
			}
		}
	}

	// With no page bytes left, an untouched chunk is empty and reads as nulls, leaving NextRowGroup
	// to normalize the count; a chunk short of its value count is truncated and fails.
	if cbt.pendingPage == nil && cbt.emptyChunkAtCursor() {
		if cbt.chunkReadStarted() {
			return perr.Errorf(perr.ErrInvalidFile, "read page: truncated column chunk: %w", io.ErrUnexpectedEOF)
		}
		if err := cbt.appendNullChunk(); err != nil {
			return err
		}
		return nil
	}

	page := cbt.pendingPage
	var numValues, numRows int64
	var err error
	if page != nil {
		numValues, numRows, err = page.ReadBatch(true)
	} else {
		page, numValues, numRows, err = layout.ReadPage(cbt.ThriftReader, cbt.SchemaHandler, cbt.readMetaData(), &cbt.PageReadOptions)
	}
	if err != nil {
		return fmt.Errorf("read page: %w", pageError(err))
	}

	if page.Header.GetType() == format.PageType_DICTIONARY_PAGE {
		cbt.DictPage = page
		return nil
	}

	cbt.dropSkippedContinuation(page)

	if err := cbt.ensureIndexedDictionary(); err != nil {
		return fmt.Errorf("load indexed dictionary: %w", err)
	}
	if err := page.Decode(cbt.DictPage); err != nil {
		return fmt.Errorf("decode dictionary indices: %w", pageError(err))
	}
	if cbt.DataTable == nil {
		cbt.DataTable = layout.NewTableFromTable(page.DataTable)
	}

	cbt.DataTable.Merge(page.DataTable)
	cbt.ChunkReadValues += numValues
	cbt.DataTableNumRows += numRows
	cbt.retainPage(page)
	return nil
}

// ReadRows reads up to num rows into a table. The column's end returns nil, and other failures,
// such as io.EOF from a truncated page, are returned.
func (cbt *ColumnBufferType) ReadRows(num int64) (*layout.Table, int64, error) {
	if num <= 0 || cbt.Footer.NumRows == 0 {
		return &layout.Table{}, 0, nil
	}

	var err error

	for cbt.DataTableNumRows < num && err == nil {
		err = cbt.ReadPage()
	}

	// errColumnExhausted is normal completion; everything else (e.g. a truncated chunk)
	// is a real error that must be reported.
	realErr := err != nil && !errors.Is(err, errColumnExhausted)

	// Normalize the one-less count once, as completion would, so every buffered row
	// is returned with the error.
	if realErr && !cbt.dataTableNumRowsNormalized && cbt.DataTableNumRows >= 0 {
		cbt.DataTableNumRows++
		cbt.dataTableNumRowsNormalized = true
	}

	if cbt.DataTableNumRows < 0 {
		cbt.DataTableNumRows = 0
		cbt.DataTable = layout.NewEmptyTable()
	}

	if num > cbt.DataTableNumRows {
		num = cbt.DataTableNumRows
	}

	res := cbt.DataTable.Pop(num)
	cbt.DataTableNumRows -= num

	if cbt.DataTableNumRows <= 0 { // release previous slice memory
		tmp := cbt.DataTable
		cbt.DataTable = layout.NewTableFromTable(tmp)
		cbt.DataTable.Merge(tmp)
	}
	if realErr {
		return res, num, fmt.Errorf("read rows: %w", err)
	}
	return res, num, nil
}

// unreadRows restores a fetched batch ahead of this column's remaining buffered rows.
func (cbt *ColumnBufferType) unreadRows(batch *layout.Table) {
	for _, level := range batch.RepetitionLevels {
		if level == 0 {
			cbt.DataTableNumRows++
		}
	}
	batch.Merge(cbt.DataTable)
	cbt.DataTable = batch
}
