package reader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

type ColumnBufferType struct {
	r            io.ReaderAt
	fileSize     int64
	ThriftReader *thrift.TBufferedTransport

	Footer        *format.FileMetaData
	SchemaHandler *schema.SchemaHandler

	PathStr       string
	RowGroupIndex int64
	ColumnOrdinal int16
	ChunkHeader   *format.ColumnChunk

	ChunkReadValues int64

	DictPage               *layout.Page
	pendingPage            *layout.Page
	discardRowContinuation bool

	DataTable        *layout.Table
	DataTableNumRows int64

	PageReadOptions layout.PageReadOptions
	Reader          *ParquetReader

	caseInsensitive   bool
	chunkReadMetaData *format.ColumnMetaData
	fileSchema        func() *schema.SchemaHandler // footer schema lookup
	leafOrdinal       int                          // position of the file leaf read, and of its chunk in each row group

	// dataTableNumRowsNormalized records that DataTableNumRows got its one-time increment to the
	// real count, so calls past the end or a skip then read cannot add phantom rows.
	dataTableNumRowsNormalized bool
	// indexedPagesRemaining counts the pages left on an offset-index cursor, zero for none;
	// reaching zero marks the chunk consumed despite skipped pages.
	indexedPagesRemaining    int
	indexedDictionaryPending bool
	// cursorInvalid marks a cursor that a failed column read or skip left at an unknown row.
	cursorInvalid bool
	// prefetchRowGroup is the row group Reader's prefetch sees the column in, guarded by Reader.prefetchMu.
	prefetchRowGroup int64
}

// NewColumnBuffer opens the column at pathStr, built with schema.PathToStr, over r of byte length size.
func NewColumnBuffer(r io.ReaderAt, size int64, footer *format.FileMetaData, schemaHandler *schema.SchemaHandler, pathStr string, opts *layout.PageReadOptions) (*ColumnBufferType, error) {
	fileSchema := sync.OnceValue(func() *schema.SchemaHandler {
		// A missing file schema leaves column lookup to the supplied handler.
		sh, _ := newFileSchemaHandler(footer)
		return sh
	})
	return newColumnBuffer(r, size, footer, schemaHandler, fileSchema, nil, pathStr, opts, false)
}

func newColumnBuffer(r io.ReaderAt, size int64, footer *format.FileMetaData, schemaHandler *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, mapping *columnSchemaMapping, pathStr string, opts *layout.PageReadOptions, caseInsensitive bool) (*ColumnBufferType, error) {
	if common.IsNil(r) {
		return nil, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if size < 0 {
		return nil, perr.Errorf(perr.ErrInvalidOption, "negative file size %d", size)
	}
	if footer == nil {
		return nil, fmt.Errorf("footer is nil")
	}
	if schemaHandler == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "schema handler is nil")
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	// Validate the type of a path in the schema map to catch bad schemas early; some
	// callers locate columns by footer path only.
	if schemaHandler.MapIndex != nil {
		if _, exists := schemaHandler.MapIndex[pathStr]; exists {
			if _, err := schemaHandler.GetType(pathStr); err != nil {
				return nil, fmt.Errorf("get type for %s: %w", columnDisplayName(schemaHandler, pathStr), err)
			}
		}
	}
	var opt layout.PageReadOptions
	if opts != nil {
		opt = *opts
	}
	res := &ColumnBufferType{
		r:                r,
		fileSize:         size,
		Footer:           footer,
		SchemaHandler:    schemaHandler,
		PathStr:          pathStr,
		DataTableNumRows: -1,
		PageReadOptions:  opt,
		caseInsensitive:  caseInsensitive,
		fileSchema:       fileSchema,
	}

	standalone := mapping == nil
	if standalone {
		mapping = &columnSchemaMapping{internalFirst: true}
	}
	res.leafOrdinal = mapping.leafOrdinal(schemaHandler, fileSchema, pathStr, caseInsensitive)
	var schemaErr error
	if standalone {
		schemaErr = res.validateStandaloneColumn()
	} else if len(footer.GetRowGroups()) > 0 {
		// As in the standalone check, a file without row groups has no data to misread.
		schemaErr = mapping.validate(schemaHandler, fileSchema, pathStr, caseInsensitive)
	}
	if schemaErr != nil {
		return nil, schemaErr
	}
	if err := res.context().Err(); err != nil {
		return nil, fmt.Errorf("column %s: %w", columnDisplayName(schemaHandler, pathStr), err)
	}
	// A hidden column opens, as in Arrow and parquet-java, and fails when it is read.
	var hidden *deferredChunkError
	if err := res.advanceRowGroup(); err != nil && err != io.EOF && !errors.As(err, &hidden) {
		closeColumnBuffer(res)
		return nil, fmt.Errorf("column %s: advance to first row group: %w", columnDisplayName(schemaHandler, pathStr), err)
	}
	return res, nil
}

// deferredChunkError marks a hidden chunk, which a buffer can open but not read.
type deferredChunkError struct{ err error }

func (e *deferredChunkError) Error() string { return e.err.Error() }
func (e *deferredChunkError) Unwrap() error { return e.err }

func (cbt *ColumnBufferType) NextRowGroup() error {
	return cbt.advanceRowGroup()
}

// chunkIndex returns the position of the column's chunk in row group rowGroup, or -1 when it has none.
func (cbt *ColumnBufferType) chunkIndex(rowGroup int64) (int, error) {
	var file *schema.SchemaHandler
	if cbt.fileSchema != nil {
		file = cbt.fileSchema()
	}
	return locateChunk(cbt.Footer.RowGroups[rowGroup].GetColumns(), rowGroup, file, cbt.leafOrdinal, func(path []string) bool {
		return columnPathToInPath(cbt.SchemaHandler, cbt.fileSchema, path, cbt.caseInsensitive) == cbt.PathStr
	})
}

func (cbt *ColumnBufferType) advanceRowGroup() error {
	if cbt.Footer == nil {
		return io.EOF
	}

	rowGroups := cbt.Footer.GetRowGroups()
	ln := int64(len(rowGroups))
	if cbt.RowGroupIndex >= ln {
		// Raise the one-less DataTableNumRows once while rows are buffered, but always set the flag,
		// or a later read could raise a count ReadRows reset to 0 into a phantom row.
		if ln > 0 {
			if !cbt.dataTableNumRowsNormalized && cbt.DataTableNumRows >= 0 {
				cbt.DataTableNumRows++
			}
			cbt.dataTableNumRowsNormalized = true
		}
		return io.EOF
	}

	// A hidden chunk fails before the cursor moves, so every later read stops on it, never past it.
	i, err := cbt.chunkIndex(cbt.RowGroupIndex)
	if err == nil && i >= 0 && hiddenChunk(rowGroups[cbt.RowGroupIndex].GetColumns()[i]) {
		return &deferredChunkError{err: cbt.Reader.hiddenChunkError(rowGroups[cbt.RowGroupIndex].GetColumns()[i])}
	}
	cbt.RowGroupIndex++
	cbt.chunkReadMetaData = nil
	if cbt.Reader != nil {
		cbt.Reader.moveChunk(cbt, cbt.RowGroupIndex-2, cbt.RowGroupIndex-1)
	}

	if err != nil {
		return fmt.Errorf("[NextRowGroup] %w", err)
	}
	if i < 0 {
		return perr.Errorf(perr.ErrSchemaMismatch, "[NextRowGroup] Column not found: %v", columnDisplayName(cbt.SchemaHandler, cbt.PathStr))
	}

	columnChunks := rowGroups[cbt.RowGroupIndex-1].GetColumns()
	cbt.ChunkHeader = columnChunks[i]
	cbt.chunkReadMetaData = columnMetaDataForRead(cbt.ChunkHeader.MetaData, cbt.PathStr)
	cbt.ColumnOrdinal = int16(i)
	if cbt.Reader != nil {
		if err := cbt.Reader.configureOptionalPageDecryptor(cbt, rowGroups[cbt.RowGroupIndex-1], int16(i)); err != nil {
			return fmt.Errorf("configure page decryptor: %w", err)
		}
	}
	if columnChunks[i].FilePath != nil && *columnChunks[i].FilePath != "" {
		return perr.Errorf(perr.ErrUnsupported, "external column chunk %q is not supported", *columnChunks[i].FilePath)
	}

	offset := columnChunks[i].MetaData.DataPageOffset
	if columnChunks[i].MetaData.DictionaryPageOffset != nil {
		offset = *columnChunks[i].MetaData.DictionaryPageOffset
	}
	if offset < 0 {
		return perr.Errorf(perr.ErrInvalidFile, "negative column chunk offset %d", offset)
	}

	if cbt.ThriftReader != nil {
		_ = cbt.ThriftReader.Close()
	}

	meta := cbt.readMetaData()
	chunkSize := meta.GetTotalCompressedSize()
	if chunkSize == 0 && meta.GetNumValues() > 0 && meta.GetTotalUncompressedSize() != 0 {
		return perr.Errorf(perr.ErrInvalidFile, "truncated column chunk: zero compressed bytes for uncompressed size %d: %w", meta.GetTotalUncompressedSize(), io.ErrUnexpectedEOF)
	}
	if chunkSize < 0 {
		return perr.Errorf(perr.ErrInvalidFile, "column chunk compressed size is negative: %d", chunkSize)
	}
	thriftTransport := thrift.NewStreamTransportR(&columnBufferReader{buffer: cbt, offset: offset, remaining: chunkSize, endsChunk: true})
	thriftReader := thrift.NewTBufferedTransport(thriftTransport, 4096)
	cbt.ThriftReader = thriftReader
	cbt.ChunkReadValues = 0
	cbt.DictPage = nil
	cbt.pendingPage = nil
	cbt.discardRowContinuation = false
	cbt.indexedPagesRemaining = 0
	cbt.indexedDictionaryPending = false
	return nil
}

func (cbt *ColumnBufferType) context() context.Context {
	if cbt.PageReadOptions.Context == nil {
		return context.Background()
	}
	return cbt.PageReadOptions.Context
}

func (cbt *ColumnBufferType) readMetaData() *format.ColumnMetaData {
	if cbt.chunkReadMetaData != nil {
		return cbt.chunkReadMetaData
	}
	if cbt.ChunkHeader == nil {
		return nil
	}
	return columnMetaDataForRead(cbt.ChunkHeader.MetaData, cbt.PathStr)
}

func columnDisplayName(sh *schema.SchemaHandler, path string) string {
	if sh == nil {
		return columnpath.Format(common.StrToPath(path))
	}
	return columnpath.FromInternal(sh.InPathToExPath, path)
}
