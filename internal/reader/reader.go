package reader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"sync"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
	"github.com/parquet-tools/parquet/internal/schema"
)

// ParquetReader reads parquet files.
//
// A ParquetReader must not be used by multiple goroutines concurrently.
// Callers must serialize all operations on an instance, including row reads,
// column reads, skips, inspection methods, Reset, ReadStop, and their
// context-aware variants. WithNP controls internal parallelism and does not
// make concurrent method calls safe.
type ParquetReader struct {
	byteSlices    bool
	enforceUTF8   bool
	SchemaHandler *schema.SchemaHandler
	// Footer is loaded once by ReadFooter and then treated as immutable for the
	// reader lifetime. Direct mutation or reassignment by callers is unsupported.
	Footer      *format.FileMetaData
	r           io.ReaderAt
	fileSize    int64
	coalesced   *pio.CoalescedReader
	ownedCloser io.Closer
	FileCrypto  *format.FileCryptoMetaData

	ColumnBuffers map[string]*ColumnBufferType

	// ObjType is the row type used by ReadByNumber and is cleared when SetSchemaHandlerFromJSON installs a schema.
	ObjType reflect.Type

	// Reader options.
	np                  int64   // parallel number
	caseInsensitive     bool    // case-insensitive schema matching
	crcMode             CRCMode // CRC validation when reading pages
	tailPrefetchSize    int64
	tailPrefetchSizeSet bool
	coalesceGap         int64
	coalesceGapSet      bool
	maxReadSpan         int64
	maxReadSpanSet      bool
	readMemoryLimit     int64
	readMemoryLimitSet  bool

	// Page size limits; -1 means unlimited.
	maxPageSize          int64
	maxDecompressedSize  int64
	maxDecodedBatchBytes int64
	compressor           *compress.Compressor // nil uses the default decompressed-size limit

	// Row-group prefetch coordination.
	prefetchMu   sync.Mutex
	prefetchedRG map[int64]*rgPrefetchState

	// Encryption options.
	footerKey         []byte
	resolvedFooterKey []byte
	aadPrefix         []byte
	keyRetriever      KeyRetriever
	columnKeys        map[string][]byte
	requireEncryption bool

	// Lazy runtime state.
	columnKeysFullPath bool
	keyCache           sync.Map
	footerMu           sync.Mutex
	footerLoaded       bool
	ctx                context.Context
	resetRequired      bool
	rowResetRequired   bool  // a failed column operation left the columns at different rows
	noColumnRowsRead   int64 // row cursor for a schema without columns
	columnSchema       columnSchemaMapping
	fileSchemaOnce     sync.Once
	fileSchema         *schema.SchemaHandler // validated footer schema

	// encryptedPageOffsets is populated once from the immutable footer and then
	// treated as read-only. It tracks every per-column offset that belongs to an
	// encrypted column: data, dictionary, index, and bloom-filter pages. The set
	// is keyed on CryptoMetadata, which is the authoritative signal that a
	// column's payloads are encrypted. If the footer carries an encrypted column
	// whose MetaData cannot be recovered (no plaintext and no
	// EncryptedColumnMetadata), the build records encryptedPageOffsetsErr and
	// every lookup surfaces that error.
	encryptedPageOffsetOnce sync.Once
	encryptedPageOffsets    map[int64]struct{}
	encryptedPageOffsetsErr error
}

// OpenFile opens the local file at path and returns a ParquetReader that owns and closes it on ReadStop.
func OpenFile(ctx context.Context, path string, obj any, opts ...ReaderOption) (*ParquetReader, error) {
	f, size, err := openLocalFile(ctx, path)
	if err != nil {
		return nil, err
	}
	pr, err := NewParquetReader(ctx, f, size, obj, opts...)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	pr.ownedCloser = f
	return pr, nil
}

// OpenColumnFile opens the local file at path and returns a column ParquetReader that owns and closes it on ReadStop.
func OpenColumnFile(ctx context.Context, path string, opts ...ReaderOption) (*ParquetReader, error) {
	f, size, err := openLocalFile(ctx, path)
	if err != nil {
		return nil, err
	}
	pr, err := NewParquetColumnReader(ctx, f, size, opts...)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	pr.ownedCloser = f
	return pr, nil
}

func openLocalFile(ctx context.Context, path string) (*os.File, int64, error) {
	if ctx == nil {
		return nil, 0, perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, fmt.Errorf("open file %q: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		return nil, 0, errors.Join(fmt.Errorf("stat file %q: %w", path, err), f.Close())
	}
	return f, info.Size(), nil
}

// NewParquetReader creates a parquet reader over r of byte length size using ctx; the caller retains ownership of r.
func NewParquetReader(ctx context.Context, r io.ReaderAt, size int64, obj any, opts ...ReaderOption) (*ParquetReader, error) {
	if ctx == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if common.IsNil(r) {
		return nil, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if size < 0 {
		return nil, perr.Errorf(perr.ErrInvalidOption, "negative file size %d", size)
	}
	res := new(ParquetReader)
	res.r = r
	res.fileSize = size
	res.ctx = ctx

	if err := applyReaderDefaults(res, opts); err != nil {
		return nil, fmt.Errorf("apply reader options: %w", err)
	}
	if err := res.initCoalescedReader(); err != nil {
		return nil, fmt.Errorf("init coalesced reader: %w", err)
	}
	if err := res.ReadFooter(ctx); err != nil {
		return nil, fmt.Errorf("read footer: %w", err)
	}
	res.ColumnBuffers = make(map[string]*ColumnBufferType)

	if err := res.initSchema(obj); err != nil {
		return res, err
	}
	return res, nil
}

func (pr *ParquetReader) initCoalescedReader() error {
	cr, err := pio.NewCoalescedReader(pr.r, pr.fileSize, pio.CoalesceOptions{
		TailPrefetchSize: pr.tailPrefetchSize,
		CoalesceGap:      pr.coalesceGap,
		MaxReadSpan:      pr.maxReadSpan,
		MemoryLimit:      pr.readMemoryLimit,
		Parallelism:      int(pr.np),
	})
	if err != nil {
		return err
	}
	pr.coalesced = cr
	pr.prefetchedRG = make(map[int64]*rgPrefetchState)
	return nil
}

func (pr *ParquetReader) readerAt() io.ReaderAt {
	if pr.coalesced != nil {
		return pr.coalesced
	}
	return pr.r
}

// initSchema builds the reader schema from obj and opens a column buffer for each of its leaves.
func (pr *ParquetReader) initSchema(obj any) error {
	var sh *schema.SchemaHandler
	var objType reflect.Type
	var err error
	if obj != nil {
		if sa, ok := obj.(string); ok {
			err = pr.setSchemaHandlerFromJSON(pr.context(), sa)
			if err != nil {
				return fmt.Errorf("set schema from JSON: %w", err)
			}
			return nil
		} else if sa, ok := obj.([]*format.SchemaElement); ok {
			if sh, err = schema.NewSchemaHandlerFromSchemaList(sa); err != nil {
				return perr.Errorf(perr.ErrSchemaMismatch, "build schema handler: %w", err)
			}
		} else if sa, ok := obj.(*schema.SchemaHandler); ok {
			if sh, err = schema.NewSchemaHandlerFromSchemaHandler(sa); err != nil {
				return perr.Errorf(perr.ErrSchemaMismatch, "build schema handler: %w", err)
			}
		} else {
			if sh, err = schema.NewSchemaHandlerFromStruct(obj); err != nil {
				return perr.Errorf(perr.ErrSchemaMismatch, "build schema handler: %w", err)
			}

			objType = reflect.TypeOf(obj).Elem()
		}
	} else {
		sh = pr.fileSchemaHandler()
	}
	if obj != nil && objType == nil {
		for _, se := range sh.SchemaElements {
			if err := schema.ValidateAnnotation(se); err != nil {
				return perr.Errorf(perr.ErrSchemaMismatch, "field [%s]: %w", se.Name, err)
			}
		}
	}
	return pr.useSchema(pr.context(), sh, objType)
}

// SetSchemaHandlerFromJSON installs the reader schema using the latest operation's context values, restarts at row zero, and clears ObjType and [ErrResetRequired]. A rejected schema leaves the reader unchanged.
func (pr *ParquetReader) SetSchemaHandlerFromJSON(jsonSchema string) error {
	return pr.setSchemaHandlerFromJSON(context.WithoutCancel(pr.context()), jsonSchema)
}

func (pr *ParquetReader) setSchemaHandlerFromJSON(ctx context.Context, jsonSchema string) error {
	sh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	if err != nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "parse JSON schema: %w", err)
	}
	return pr.useSchema(ctx, sh, nil)
}

// useSchema installs sh and a buffer for each of its leaves only when every buffer opens.
func (pr *ParquetReader) useSchema(ctx context.Context, sh *schema.SchemaHandler, objType reflect.Type) error {
	prevSchema, prevKeys, prevKeysFullPath := pr.SchemaHandler, pr.columnKeys, pr.columnKeysFullPath
	prevCtx := pr.ctx
	pr.ctx = ctx
	pr.SchemaHandler = sh
	buffers, err := pr.openColumnBuffers()
	if err != nil {
		pr.ctx = prevCtx
		pr.SchemaHandler, pr.columnKeys, pr.columnKeysFullPath = prevSchema, prevKeys, prevKeysFullPath
		return err
	}
	replaced := pr.ColumnBuffers
	pr.ColumnBuffers = buffers
	pr.releaseAllPrefetchedGroups()
	pr.resetRequired, pr.rowResetRequired = false, false
	pr.noColumnRowsRead = 0
	pr.ObjType = objType
	closeColumnBuffers(replaced)
	return nil
}

// openColumnBuffers opens a buffer for each leaf of the current schema, closing them all if one fails.
func (pr *ParquetReader) openColumnBuffers() (map[string]*ColumnBufferType, error) {
	if err := pr.validateColumnKeyPaths(); err != nil {
		return nil, err
	}
	buffers := make(map[string]*ColumnBufferType, len(pr.SchemaHandler.ValueColumns))
	for _, pathStr := range pr.SchemaHandler.ValueColumns {
		cb, err := pr.newColumnBuffer(pathStr)
		if err != nil {
			closeColumnBuffers(buffers)
			return nil, err
		}
		buffers[pathStr] = cb
	}
	return buffers, nil
}

func (pr *ParquetReader) newColumnBuffer(pathStr string) (*ColumnBufferType, error) {
	cb, err := newColumnBuffer(pr.readerAt(), pr.fileSize, pr.Footer, pr.SchemaHandler, pr.fileSchemaHandler, &pr.columnSchema, pathStr, pr.pageReadOptions(pr.context(), nil), pr.caseInsensitive)
	if err != nil {
		return nil, err
	}
	cb.Reader = pr
	if err := pr.reconfigureOptionalDecryptorForBuffer(cb); err != nil {
		closeColumnBuffer(cb)
		return nil, fmt.Errorf("configure decryptor for %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
	}
	return cb, nil
}

// fileSchemaHandler returns a schema handler for the footer's own schema, building it once.
func (pr *ParquetReader) fileSchemaHandler() *schema.SchemaHandler {
	if pr.Footer == nil {
		return nil
	}
	pr.fileSchemaOnce.Do(func() {
		// Normal readers validate during footer loading; manually assembled readers
		// retain the nil fallback when their footer schema is malformed.
		pr.fileSchema, _ = newFileSchemaHandler(pr.Footer)
	})
	return pr.fileSchema
}

// newFileSchemaHandler builds a validated handler over a copy of the footer schema.
func newFileSchemaHandler(footer *format.FileMetaData) (*schema.SchemaHandler, error) {
	// The copy keeps RenameSchema, which rewrites Footer names in place, from changing it.
	elements := make([]*format.SchemaElement, len(footer.GetSchema()))
	for i, element := range footer.GetSchema() {
		if element == nil {
			return nil, fmt.Errorf("malformed schema: element %d is nil", i)
		}
		clone := *element
		// An unsupported logical type also shadows any legacy annotation.
		if schema.ValidateAnnotation(element) != nil {
			clone.LogicalType = nil
			clone.ConvertedType = nil
		}
		elements[i] = &clone
	}
	return schema.NewSchemaHandlerFromSchemaList(elements)
}

// pageReadOptions returns the page options built from the reader's configuration.
func (pr *ParquetReader) pageReadOptions(ctx context.Context, decryptor *layout.PageDecryptor) *layout.PageReadOptions {
	return &layout.PageReadOptions{
		Context:              ctx,
		CRCMode:              common.CRCMode(pr.crcMode),
		Compressor:           pr.compressor,
		MaxPageSize:          pr.maxPageSize,
		MaxDecodedBatchBytes: pr.maxDecodedBatchBytes,
		Decryptor:            decryptor,
	}
}

// resolvedMaxPageSize returns the effective page size limit, with no limit as math.MaxInt64.
func (pr *ParquetReader) resolvedMaxPageSize() int64 {
	return layout.ResolveSizeLimit(pr.maxPageSize, layout.DefaultMaxPageSize)
}
