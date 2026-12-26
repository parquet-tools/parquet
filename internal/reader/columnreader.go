package reader

import (
	"context"
	"fmt"
	"io"

	"golang.org/x/sync/errgroup"

	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// NewParquetColumnReader creates a parquet column reader over r of byte length size using ctx; the caller retains ownership of r.
func NewParquetColumnReader(ctx context.Context, r io.ReaderAt, size int64, opts ...ReaderOption) (*ParquetReader, error) {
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
	res.ColumnBuffers = make(map[int]*ColumnBufferType)
	res.SchemaHandler = res.fileSchemaHandler()

	return res, nil
}

// SkipRows skips num rows across all value columns using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) SkipRows(ctx context.Context, num int64) error {
	if err := pr.setRowCursorContext(ctx); err != nil {
		return err
	}
	if num <= 0 {
		return nil
	}
	leaves := schema.Leaves(pr.SchemaHandler)
	if len(leaves) == 0 {
		pr.noColumnRowsRead += min(num, pr.noColumnRowsLeft())
		return nil
	}

	for leaf := range leaves {
		if _, ok := pr.ColumnBuffers[leaf]; !ok {
			cb, err := pr.newColumnBuffer(leaf)
			if err != nil {
				return fmt.Errorf("create column buffer for %s: %w", pr.leafName(leaf), err)
			}
			pr.ColumnBuffers[leaf] = cb
		}
	}

	started, err := pr.visitColumns(func(leaf int) error {
		if _, err := pr.ColumnBuffers[leaf].SkipRows(num); err != nil {
			return fmt.Errorf("skip rows for column %s: %w", pr.leafName(leaf), err)
		}
		return nil
	})
	if err != nil && started && !pr.resetRequired {
		return pr.requireReset(err)
	}
	return err
}

// visitColumns reports whether any column operation started and invalidates the cursor if one failed.
func (pr *ParquetReader) visitColumns(visit func(leaf int) error) (bool, error) {
	pr.readingAllColumns = true
	defer func() { pr.readingAllColumns = false }()
	g, ctx := errgroup.WithContext(pr.context())
	slots := make(chan struct{}, max(1, pr.np))
	started := false
	var dispatchErr error
	for leaf := range pr.ColumnBuffers {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
		}
		if dispatchErr = ctx.Err(); dispatchErr != nil {
			break
		}
		started = true
		g.Go(func() error {
			defer func() { <-slots }()
			return visit(leaf)
		})
	}
	if err := g.Wait(); err != nil {
		return started, pr.requireReset(err)
	}
	return started, dispatchErr
}

// SkipColumnRows skips num rows in the leaf column at index in the reader schema, using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) SkipColumnRows(ctx context.Context, index int32, num int64) error {
	if err := pr.setCursorContext(ctx); err != nil {
		return err
	}
	leaf, err := pr.columnLeaf(index)
	if err != nil {
		return err
	}
	return pr.skipColumn(leaf, num)
}

// columnLeaf returns the leaf ordinal of the leaf column at index in the reader schema.
func (pr *ParquetReader) columnLeaf(index int32) (int, error) {
	if pr.SchemaHandler == nil {
		return -1, fmt.Errorf("SchemaHandler is nil")
	}
	if err := schema.CheckLeaf(pr.SchemaHandler, index); err != nil {
		return -1, err
	}
	return schema.LeafOrdinal(pr.SchemaHandler, index), nil
}

// leafName formats the file path of the reader leaf at ordinal leaf for a message.
func (pr *ParquetReader) leafName(leaf int) string {
	if leaves := schema.Leaves(pr.SchemaHandler); leaf >= 0 && leaf < len(leaves) {
		return columnDisplayName(pr.SchemaHandler, leaves[leaf])
	}
	return fmt.Sprintf("#%d", leaf)
}

// columnBuffer returns the buffer of the reader leaf at ordinal leaf, opening it on first use.
func (pr *ParquetReader) columnBuffer(leaf int) (*ColumnBufferType, error) {
	if pr.ColumnBuffers == nil {
		return nil, fmt.Errorf("ColumnBuffers is nil")
	}
	if cb, ok := pr.ColumnBuffers[leaf]; ok {
		return cb, nil
	}
	cb, err := pr.newColumnBuffer(leaf)
	if err != nil {
		return nil, fmt.Errorf("init column buffer for %s: %w", pr.leafName(leaf), err)
	}
	pr.ColumnBuffers[leaf] = cb
	return cb, nil
}

func (pr *ParquetReader) skipColumn(leaf int, num int64) error {
	if num <= 0 {
		return nil
	}
	cb, err := pr.columnBuffer(leaf)
	if err != nil {
		return err
	}
	if cb.cursorInvalid {
		return ErrResetRequired
	}
	if _, err := cb.SkipRows(int64(num)); err != nil {
		return pr.invalidateColumn(cb, fmt.Errorf("skip rows %v: %w", pr.leafName(leaf), err))
	}

	return nil
}

// ReadColumn reads up to num rows of the leaf column at index in the reader schema, using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) ReadColumn(ctx context.Context, index int32, num int64) (values []any, rls, dls []int32, err error) {
	if err := pr.setCursorContext(ctx); err != nil {
		return nil, nil, nil, err
	}
	leaf, err := pr.columnLeaf(index)
	if err != nil {
		return nil, nil, nil, err
	}
	return pr.readColumn(leaf, num)
}

func (pr *ParquetReader) readColumn(leaf int, num int64) (values []any, rls, dls []int32, err error) {
	if num <= 0 {
		return []any{}, []int32{}, []int32{}, nil
	}
	cb, err := pr.columnBuffer(leaf)
	if err != nil {
		return []any{}, []int32{}, []int32{}, err
	}

	if cb.cursorInvalid {
		return nil, nil, nil, ErrResetRequired
	}
	table, _, rerr := cb.ReadRows(int64(num))
	if rerr != nil {
		return []any{}, []int32{}, []int32{}, pr.invalidateColumn(cb, fmt.Errorf("read rows %v: %w", pr.leafName(leaf), rerr))
	}
	values, err = pr.inspectionValues(table.Values, pr.SchemaHandler.SchemaElements[cb.index])
	if err != nil {
		return nil, nil, nil, err
	}
	return values, table.RepetitionLevels, table.DefinitionLevels, nil
}
