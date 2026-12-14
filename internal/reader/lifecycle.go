package reader

import (
	"context"
	"errors"
	"fmt"

	"github.com/parquet-tools/parquet/source"
)

// GetNumRows returns the number of rows declared by the file footer.
func (pr *ParquetReader) GetNumRows() int64 {
	return pr.Footer.GetNumRows()
}

// ErrResetRequired reports reads and skips blocked by an earlier failure until [ParquetReader.Reset] or [ParquetReader.SetSchemaHandlerFromJSON]; replacing a failed column's buffer unblocks only that column.
var ErrResetRequired = errors.New("reader cursor is invalid; reset required")

// Reset restarts at row zero, clearing [ErrResetRequired] on success and reporting it if reset fails after closing starts.
func (pr *ParquetReader) Reset(ctx context.Context) error {
	if err := pr.setContext(ctx); err != nil {
		return err
	}
	pr.resetRequired = true
	closeCtx := context.WithoutCancel(ctx)
	var errs []error
	for pathStr, cb := range pr.ColumnBuffers {
		if cb == nil || cb.PFile == nil {
			continue
		}
		if err := source.CloseWithContext(closeCtx, cb.PFile); err != nil {
			errs = append(errs, fmt.Errorf("close column buffer for path %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err))
			continue
		}
		cb.PFile = nil
	}
	if err := errors.Join(append(errs, ctx.Err())...); err != nil {
		return fmt.Errorf("%w: %w", ErrResetRequired, err)
	}
	pr.noColumnRowsRead = 0
	for pathStr := range pr.ColumnBuffers {
		newCB, err := pr.newColumnBuffer(pathStr)
		if err != nil {
			return fmt.Errorf("%w: recreate column buffer for %s: %w", ErrResetRequired, columnDisplayName(pr.SchemaHandler, pathStr), err)
		}
		pr.ColumnBuffers[pathStr] = newCB
	}
	pr.resetRequired, pr.rowResetRequired = false, false
	return nil
}

// ReadStop closes all column-buffer file handles and any file opened by OpenFile or OpenColumnFile using ctx.
func (pr *ParquetReader) ReadStop(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	errs := closeColumnBuffers(ctx, pr.ColumnBuffers)
	if pr.ownedCloser != nil {
		closer := pr.ownedCloser
		pr.ownedCloser = nil
		if err := source.CloseWithContext(context.WithoutCancel(ctx), closer); err != nil {
			errs = append(errs, fmt.Errorf("close file: %w", err))
		}
	}
	return errors.Join(append(errs, ctx.Err())...)
}

// closeColumnBuffers closes each buffer's file handle and returns the close failures.
func closeColumnBuffers(ctx context.Context, buffers map[string]*ColumnBufferType) []error {
	var errs []error
	for pathStr, cb := range buffers {
		if cb == nil || cb.PFile == nil {
			continue
		}
		if err := source.CloseWithContext(ctx, cb.PFile); err != nil {
			errs = append(errs, fmt.Errorf("close column buffer for path %s: %w", columnDisplayName(cb.SchemaHandler, pathStr), err))
		}
	}
	return errs
}
