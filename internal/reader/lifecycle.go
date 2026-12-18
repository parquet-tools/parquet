package reader

import (
	"context"
	"errors"
	"fmt"

	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/pio"
)

// GetNumRows returns the number of rows declared by the file footer.
func (pr *ParquetReader) GetNumRows() int64 {
	return pr.Footer.GetNumRows()
}

// ErrResetRequired reports reads and skips blocked by an earlier failure until [ParquetReader.Reset] or [ParquetReader.SetSchemaHandlerFromJSON]; replacing a failed column's buffer unblocks only that column.
var ErrResetRequired = perr.ErrResetRequired

// Reset restarts at row zero, clearing [ErrResetRequired] on success and reporting it if reset fails.
func (pr *ParquetReader) Reset(ctx context.Context) error {
	if err := pr.setContext(ctx); err != nil {
		return err
	}
	pr.resetRequired = true
	closeColumnBuffers(pr.ColumnBuffers)
	pr.releaseAllPrefetchedChunks()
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

// ReadStop releases internal reader buffers and closes any file owned by OpenFile or OpenColumnFile.
// Caller-supplied io.ReaderAt handles are never closed.
func (pr *ParquetReader) ReadStop(ctx context.Context) error {
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	closeColumnBuffers(pr.ColumnBuffers)
	pr.releaseAllPrefetchedChunks()
	if pr.coalesced != nil {
		pr.coalesced.ReleaseAll()
	}
	var closeErr error
	if pr.ownedCloser != nil {
		closer := pr.ownedCloser
		pr.ownedCloser = nil
		// ReadStop reports ctx.Err() itself, so the close only needs ctx's values.
		closeErr = pio.Close(context.WithoutCancel(ctx), closer)
	}
	return errors.Join(ctx.Err(), closeErr)
}

func closeColumnBuffers(buffers map[string]*ColumnBufferType) {
	for _, cb := range buffers {
		closeColumnBuffer(cb)
	}
}

func closeColumnBuffer(cb *ColumnBufferType) {
	if cb != nil && cb.ThriftReader != nil {
		_ = cb.ThriftReader.Close()
		cb.ThriftReader = nil
	}
}
