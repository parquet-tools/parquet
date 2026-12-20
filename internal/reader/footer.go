package reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
)

// RowGroupSortingColumns returns a copy of the sorting-column metadata for a
// row group. ColumnIdx is the zero-based leaf-column ordinal in that row group.
func (pr *ParquetReader) RowGroupSortingColumns(rowGroupIndex int) ([]*format.SortingColumn, error) {
	if pr == nil || pr.Footer == nil {
		return nil, fmt.Errorf("reader footer is unavailable")
	}
	if rowGroupIndex < 0 || rowGroupIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("row group index %d out of range [0, %d)", rowGroupIndex, len(pr.Footer.RowGroups))
	}
	rowGroup := pr.Footer.RowGroups[rowGroupIndex]
	if rowGroup == nil {
		return nil, fmt.Errorf("row group %d is nil", rowGroupIndex)
	}
	if rowGroup.SortingColumns == nil {
		return nil, nil
	}
	columns := make([]*format.SortingColumn, len(rowGroup.SortingColumns))
	for i, column := range rowGroup.SortingColumns {
		if column == nil {
			continue
		}
		clonedColumn := *column
		columns[i] = &clonedColumn
	}
	return columns, nil
}

// GetFooterSize returns the footer size using ctx.
func (pr *ParquetReader) GetFooterSize(ctx context.Context) (uint32, error) {
	if err := pr.setContext(ctx); err != nil {
		return 0, err
	}
	if pr.readerAt() == nil {
		return 0, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if pr.fileSize < 8 {
		return 0, perr.Errorf(perr.ErrInvalidFile, "file too short for a footer: %d bytes", pr.fileSize)
	}

	buf := make([]byte, 4)
	if _, err := pio.ReadFullAt(pr.context(), pr.readerAt(), buf, pr.fileSize-8); err != nil {
		return 0, fmt.Errorf("read footer size: %w", err)
	}
	return binary.LittleEndian.Uint32(buf), nil
}

func (pr *ParquetReader) getFooterTail() (uint32, string, error) {
	if pr.readerAt() == nil {
		return 0, "", perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if pr.fileSize < 8 {
		return 0, "", perr.Errorf(perr.ErrInvalidFile, "file too short for a footer: %d bytes", pr.fileSize)
	}
	if pr.coalesced != nil {
		if err := pr.coalesced.PrefetchTail(pr.context()); err != nil {
			return 0, "", fmt.Errorf("prefetch footer tail: %w", err)
		}
	}

	buf := make([]byte, 8)
	tailOffset := pr.fileSize - 8
	if _, err := pio.ReadFullAt(pr.context(), pr.readerAt(), buf, tailOffset); err != nil {
		return 0, "", fmt.Errorf("read footer tail: %w", err)
	}
	size := binary.LittleEndian.Uint32(buf[:4])
	available := tailOffset - int64(len(common.MagicBytes))
	if available <= 0 {
		return 0, "", perr.Errorf(perr.ErrInvalidFile, "file too short for a footer: %d bytes", pr.fileSize)
	}
	if int64(size) > available {
		return 0, "", perr.Errorf(perr.ErrInvalidFile, "footer length %d exceeds the %d bytes available in the file", size, available)
	}
	// A footer past MaxInt32 bytes cannot be allocated on 32-bit platforms.
	if size > math.MaxInt32 {
		return 0, "", perr.Errorf(perr.ErrInvalidFile, "footer length %d exceeds the %d-byte limit", size, math.MaxInt32)
	}
	return size, string(buf[4:]), nil
}

// ReadFooter reads and publishes the file footer once using ctx.
func (pr *ParquetReader) ReadFooter(ctx context.Context) error {
	if err := pr.setContext(ctx); err != nil {
		return err
	}
	pr.footerMu.Lock()
	defer pr.footerMu.Unlock()

	if pr.footerLoaded {
		return nil
	}
	defer func() {
		// Only a footer that passes every check is published.
		if !pr.footerLoaded {
			pr.Footer, pr.FileCrypto = nil, nil
		}
	}()

	size, magic, err := pr.getFooterTail()
	if err != nil {
		return fmt.Errorf("get footer tail: %w", err)
	}
	switch magic {
	case common.MagicBytesEncrypted:
		if err := pr.readEncryptedFooter(size); err != nil {
			return fmt.Errorf("read encrypted footer: %w", err)
		}
	case common.MagicBytes:
		if err := pr.readPlainFooter(size); err != nil {
			return fmt.Errorf("read plain footer: %w", err)
		}
		if pr.requireEncryption && !pr.Footer.IsSetEncryptionAlgorithm() {
			return perr.Errorf(perr.ErrDecryption, "file is not encrypted but encryption is required")
		}
	default:
		return perr.Errorf(perr.ErrInvalidFile, "invalid footer magic %q", magic)
	}
	fileSchema, err := newFileSchemaHandler(pr.Footer)
	if err != nil {
		return perr.Errorf(perr.ErrInvalidFile, "validate footer schema: %w", err)
	}
	// Reject ambiguous keys before using them to decrypt column metadata.
	var leaves map[string]struct{}
	for path := range fileSchema.AmbiguousPaths() {
		_, configured, ok := pr.lookupColumnKeyPath(common.PathToStr(common.StrToPath(path)[1:]))
		if !ok {
			_, configured, ok = pr.lookupColumnKeyPath(path)
			if !ok {
				continue
			}
			// A group named after the root can make this a valid rootless key.
			nested := common.PathToStr([]string{fileSchema.GetRootExName(), configured})
			if leaves == nil {
				leaves = leafColumnFullExternalPaths(fileSchema)
			}
			if _, ok, _ := pr.matchLeafColumnFullExternalPath(leaves, nested); ok {
				continue
			}
		}
		return perr.Errorf(perr.ErrSchemaMismatch, "WithColumnKey: ambiguous column path %s", columnpath.Format(common.StrToPath(configured)))
	}
	if err := pr.resolveColumnKeyPaths(fileSchema); err != nil {
		return err
	}
	if err := pr.decryptEncryptedColumnMetadata(); err != nil {
		return fmt.Errorf("decrypt encrypted column metadata: %w", err)
	}
	if err := validateRowCounts(pr.Footer); err != nil {
		return err
	}
	pr.fileSchemaOnce.Do(func() { pr.fileSchema = fileSchema })
	pr.footerLoaded = true
	return nil
}

func validateRowCounts(footer *format.FileMetaData) error {
	if footer.NumRows < 0 {
		return perr.Errorf(perr.ErrInvalidFile, "file num_rows %d is negative", footer.NumRows)
	}
	for i, rowGroup := range footer.RowGroups {
		if rowGroup != nil && rowGroup.NumRows < 0 {
			return perr.Errorf(perr.ErrInvalidFile, "row group %d num_rows %d is negative", i, rowGroup.NumRows)
		}
	}
	return nil
}

func (pr *ParquetReader) readPlainFooter(size uint32) error {
	footerOff := pr.fileSize - 8 - int64(size)
	section := make([]byte, size)
	if _, err := pio.ReadFullAt(pr.context(), pr.readerAt(), section, footerOff); err != nil {
		return fmt.Errorf("read footer: %w", err)
	}
	pf := thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{})
	bufferReader := thrift.NewTBufferedTransport(thrift.NewStreamTransportR(bytes.NewReader(section)), max(1, len(section)))
	protocol := pf.GetProtocol(bufferReader)
	if err := pr.decodeFooter(protocol); err != nil {
		return err
	}

	if pr.Footer.IsSetEncryptionAlgorithm() {
		if err := pr.verifyPlaintextFooter(section); err != nil {
			return fmt.Errorf("verify plaintext footer: %w", err)
		}
	}
	return nil
}

func (pr *ParquetReader) decodeFooter(protocol thrift.TProtocol) error {
	pr.Footer = format.NewFileMetaData()
	if err := pr.Footer.Read(pr.context(), protocol); err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			err = perr.Wrap(perr.ErrInvalidFile, err)
		}
		return fmt.Errorf("read footer: %w", err)
	}
	return nil
}
