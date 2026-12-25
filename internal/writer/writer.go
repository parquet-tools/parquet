package writer

import (
	"context"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/bloomfilter"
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
	columnCompressors             map[int]*compress.Compressor // by leaf, for columns tagged with a level
	dataPageVersion               int32                        // 1 for DATA_PAGE (default), 2 for DATA_PAGE_V2
	writeCRC                      bool                         // compute and write CRC32 checksums on pages (default false)
	valueOptions                  []types.ValueOption
	sortingColumns                []*format.SortingColumn
	encryptionConfig              *EncryptionConfig
	columnKeyIndex                map[string]int // positions in encryptionConfig.ColumnKeys by columnpath.Key, built on first use
	encryptionState               *encryptionState
	optionErrors                  []error
	offset                        int64

	rowEncoder   *marshal.RowEncoder
	rowsAccepted int64

	pagesBuf                  [][]*layout.Page // by leaf, nil until a batch is flushed into the row group
	maxEncryptedPagesBuffered int              // largest data page count among encrypted columns in this row group
	size                      int64
	numRows                   int64

	dictRecs []*layout.DictRecType // dictionary recorders of the open row group by leaf

	columnIndexes []*format.ColumnIndex
	offsetIndexes []*format.OffsetIndex

	distinctCounts map[int]int64 // by leaf, for the open row group

	// bloomFilters holds the bloom filters being built for the open row group, by leaf.
	bloomFilters map[int]*bloomfilter.Filter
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
		len(pw.pagesBuf) > 0 || pw.numRows > 0 || (pw.Footer != nil && len(pw.Footer.RowGroups) > 0) {
		return fmt.Errorf("set schema: cannot change the schema after rows were written")
	}
	sh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	if err != nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "parse JSON schema: %w", err)
	}
	handler, encoder, compressors, filters, validated := pw.SchemaHandler, pw.rowEncoder, pw.columnCompressors, pw.bloomFilters, pw.encodingsValidated
	footerSchema := pw.Footer.Schema
	var columnKeys map[int]EncryptionColumnKey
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

// RenameSchema gives the footer's schema elements their file names.
func (pw *ParquetWriter) RenameSchema() {
	for i := range len(pw.Footer.Schema) {
		pw.Footer.Schema[i].Name = pw.SchemaHandler.Infos[i].ExName
	}
}
