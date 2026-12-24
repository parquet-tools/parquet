package writer

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/bloomfilter"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/marshal"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

// WriterFooter contains the file metadata available while writing.
type WriterFooter struct {
	Version                  int32
	Schema                   []*format.SchemaElement
	NumRows                  int64
	RowGroups                []*format.RowGroup
	KeyValueMetadata         []*format.KeyValue
	ColumnOrders             []*format.ColumnOrder
	EncryptionAlgorithm      *format.EncryptionAlgorithm
	FooterSigningKeyMetadata []byte
}

// ParquetWriter writes parquet files. It is not safe for concurrent use, including Write,
// Flush and WriteStop; WithNP sets internal parallelism only.
type ParquetWriter struct {
	SchemaHandler *schema.SchemaHandler
	Footer        *WriterFooter
	createdBy     string
	PFile         io.Writer

	np                            int64 // parallel number
	pageSize                      int64
	rowGroupSize                  int64
	flushThreshold                int64
	flushThresholdSet             bool
	maxDictionarySize             int64
	binaryMinMaxTruncateLength    int
	binaryMinMaxTruncateLengthSet bool
	compressionType               format.CompressionCodec
	compressionLevels             map[format.CompressionCodec]int
	compressor                    *compress.Compressor
	columnCompressors             map[string]*compress.Compressor
	dataPageVersion               int32 // 1 for DATA_PAGE (default), 2 for DATA_PAGE_V2
	writeCRC                      bool  // compute and write CRC32 checksums on pages (default false)
	valueOptions                  []types.ValueOption
	sortingColumns                []*format.SortingColumn
	encryptionConfig              *EncryptionConfig
	columnKeyIndex                map[string]int // positions in encryptionConfig.ColumnKeys by columnpath.Key, built on first use
	encryptionState               *encryptionState
	optionErrors                  []error
	offset                        int64

	rowEncoder   *marshal.RowEncoder
	rowsAccepted int64

	pagesMapBuf               map[string][]*layout.Page
	maxEncryptedPagesBuffered int // largest data page count among encrypted columns in this row group
	size                      int64
	numRows                   int64

	// DictRecs stores dictionary recorders per column path
	// key: path string, value: *layout.DictRecType
	DictRecs sync.Map

	columnIndexes []*format.ColumnIndex
	offsetIndexes []*format.OffsetIndex

	distinctCounts map[string]int64

	// bloomFilters holds the active bloom filters being built for the current row group.
	// Key is the column path string (e.g. common.ParGoRootInName + "\x01Name").
	bloomFilters map[string]*bloomfilter.Filter
	// bloomFilterData holds serialized (header+bitset) per column chunk, parallel to ColumnIndexes/OffsetIndexes.
	bloomFilterData [][]byte

	stopped            bool
	stopErr            error
	fileErr            error
	encodingsValidated bool // tracks if encoding/version validation has been done
	ctx                context.Context
}

func (pw *ParquetWriter) context() context.Context {
	if pw.ctx == nil {
		return context.Background()
	}
	return pw.ctx
}

func (pw *ParquetWriter) setContext(ctx context.Context) error {
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pw.ctx = ctx
	return nil
}

func (pw *ParquetWriter) write(p []byte) (int, error) {
	return pio.Write(pw.context(), pw.PFile, p)
}

func (pw *ParquetWriter) checkWritable() error {
	if pw.fileErr != nil {
		return pw.fileErr
	}
	if pw.stopped {
		return perr.Errorf(perr.ErrWriterClosed, "writer stopped")
	}
	if pw.SchemaHandler == nil || pw.rowEncoder == nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "schema handler not initialized")
	}
	return nil
}

// SetSchemaHandlerFromJSON replaces the schema before any row is written; a rejected schema leaves the writer unchanged.
func (pw *ParquetWriter) SetSchemaHandlerFromJSON(jsonSchema string) error {
	if pw.stopped {
		return perr.ErrWriterClosed
	}
	// Row groups and buffered pages were laid out for the current schema, so the footer could not describe them.
	if pw.rowsAccepted > 0 || (pw.rowEncoder != nil && pw.rowEncoder.NumRows() > 0) ||
		len(pw.pagesMapBuf) > 0 || pw.numRows > 0 || (pw.Footer != nil && len(pw.Footer.RowGroups) > 0) {
		return fmt.Errorf("set schema: cannot change the schema after rows were written")
	}
	sh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	if err != nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "parse JSON schema: %w", err)
	}
	handler, encoder, compressors, filters, validated := pw.SchemaHandler, pw.rowEncoder, pw.columnCompressors, pw.bloomFilters, pw.encodingsValidated
	footerSchema := pw.Footer.Schema
	var columnKeys map[string]EncryptionColumnKey
	if pw.encryptionState != nil {
		columnKeys = pw.encryptionState.columnKeys
	}
	pw.SchemaHandler = sh
	if err := pw.initSchema(); err != nil {
		pw.SchemaHandler, pw.rowEncoder, pw.columnCompressors, pw.bloomFilters, pw.encodingsValidated = handler, encoder, compressors, filters, validated
		pw.Footer.Schema = footerSchema
		if pw.encryptionState != nil {
			pw.encryptionState.columnKeys = columnKeys
		}
		return err
	}
	pw.distinctCounts = nil
	return nil
}

// Rename schema name to exname in tags
func (pw *ParquetWriter) RenameSchema() {
	for i := range len(pw.Footer.Schema) {
		pw.Footer.Schema[i].Name = pw.SchemaHandler.Infos[i].ExName
	}
	for _, rowGroup := range pw.Footer.RowGroups {
		for _, chunk := range rowGroup.Columns {
			// Each component is one element's file name, which may itself contain the path delimiter.
			if index, ok := pw.SchemaHandler.MapIndex[common.PathToStr(chunk.MetaData.PathInSchema)]; ok {
				chunk.MetaData.PathInSchema = schema.ColumnPath(pw.SchemaHandler, index)
			}
		}
	}
}
