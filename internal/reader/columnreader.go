package reader

import (
	"context"
	"fmt"
	"io"

	"golang.org/x/sync/errgroup"

	"github.com/parquet-tools/parquet/internal/columnpath"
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
	res.ColumnBuffers = make(map[string]*ColumnBufferType)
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
	if len(pr.SchemaHandler.ValueColumns) == 0 {
		pr.noColumnRowsRead += min(num, pr.noColumnRowsLeft())
		return nil
	}

	for _, pathStr := range pr.SchemaHandler.ValueColumns {
		if _, ok := pr.ColumnBuffers[pathStr]; !ok {
			cb, err := pr.newColumnBuffer(pathStr)
			if err != nil {
				return fmt.Errorf("create column buffer for %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
			}
			pr.ColumnBuffers[pathStr] = cb
		}
	}

	started, err := pr.visitColumns(func(path string) error {
		if _, err := pr.ColumnBuffers[path].SkipRows(num); err != nil {
			return fmt.Errorf("skip rows for column %s: %w", columnDisplayName(pr.SchemaHandler, path), err)
		}
		return nil
	})
	if err != nil && started && !pr.resetRequired {
		return pr.requireReset(err)
	}
	return err
}

// visitColumns reports whether any column operation started and invalidates the cursor if one failed.
func (pr *ParquetReader) visitColumns(visit func(string) error) (bool, error) {
	pr.readingAllColumns = true
	defer func() { pr.readingAllColumns = false }()
	g, ctx := errgroup.WithContext(pr.context())
	slots := make(chan struct{}, max(1, pr.np))
	started := false
	var dispatchErr error
	for path := range pr.ColumnBuffers {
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
			return visit(path)
		})
	}
	if err := g.Wait(); err != nil {
		return started, pr.requireReset(err)
	}
	return started, dispatchErr
}

// SkipRowsByPath skips rows in the leaf column at path using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) SkipRowsByPath(ctx context.Context, path columnpath.Path, num int64) error {
	if err := pr.setCursorContext(ctx); err != nil {
		return err
	}

	if pr.SchemaHandler == nil {
		return fmt.Errorf("SchemaHandler is nil")
	}

	pathStr, err := pr.leafInPath(path)
	if err != nil {
		return err
	}

	return pr.skipColumn(pathStr, num)
}

// leafInPath returns the internal path of the leaf column at path in the reader schema.
func (pr *ParquetReader) leafInPath(path columnpath.Path) (string, error) {
	index, err := schema.LookupLeaf(pr.SchemaHandler, path)
	if err != nil {
		return "", err
	}
	return pr.SchemaHandler.IndexMap[index], nil
}

func (pr *ParquetReader) skipColumn(pathStr string, num int64) error {
	if num <= 0 || pathStr == "" {
		return nil
	}
	if _, ok := pr.SchemaHandler.MapIndex[pathStr]; !ok {
		return fmt.Errorf("path %s not found", columnDisplayName(pr.SchemaHandler, pathStr))
	}

	if pr.ColumnBuffers == nil {
		return fmt.Errorf("ColumnBuffers is nil")
	}

	cb, ok := pr.ColumnBuffers[pathStr]
	if !ok {
		var err error
		cb, err = pr.newColumnBuffer(pathStr)
		if err != nil {
			return fmt.Errorf("init column buffer for %v: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
		}
		pr.ColumnBuffers[pathStr] = cb
	}

	if cb.cursorInvalid {
		return ErrResetRequired
	}
	if _, err := cb.SkipRows(int64(num)); err != nil {
		return pr.invalidateColumn(cb, fmt.Errorf("skip rows by path %v: %w", columnDisplayName(pr.SchemaHandler, pathStr), err))
	}

	return nil
}

// SkipRowsByIndex skips rows by column index using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) SkipRowsByIndex(ctx context.Context, index, num int64) error {
	if err := pr.setCursorContext(ctx); err != nil {
		return err
	}
	if pr.SchemaHandler == nil {
		return fmt.Errorf("SchemaHandler is nil")
	}
	if index < 0 || index >= int64(len(pr.SchemaHandler.ValueColumns)) {
		return fmt.Errorf("index %d out of range [0, %d)", index, len(pr.SchemaHandler.ValueColumns))
	}
	pathStr := pr.SchemaHandler.ValueColumns[index]
	if err := pr.skipColumn(pathStr, num); err != nil {
		return fmt.Errorf("skip rows by path %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
	}
	return nil
}

// ReadColumnByPath reads the leaf column at path using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) ReadColumnByPath(ctx context.Context, path columnpath.Path, num int64) (values []any, rls, dls []int32, err error) {
	if err := pr.setCursorContext(ctx); err != nil {
		return nil, nil, nil, err
	}

	pathStr, err := pr.leafInPath(path)
	if err != nil {
		return []any{}, []int32{}, []int32{}, err
	}

	return pr.readColumn(pathStr, num)
}

func (pr *ParquetReader) readColumn(pathStr string, num int64) (values []any, rls, dls []int32, err error) {
	if num <= 0 || pathStr == "" {
		return []any{}, []int32{}, []int32{}, nil
	}
	idx, ok := pr.SchemaHandler.MapIndex[pathStr]
	if !ok {
		return []any{}, []int32{}, []int32{}, fmt.Errorf("path %s not found", columnDisplayName(pr.SchemaHandler, pathStr))
	}

	cb, ok := pr.ColumnBuffers[pathStr]
	if !ok {
		cb, err = pr.newColumnBuffer(pathStr)
		if err != nil {
			return []any{}, []int32{}, []int32{}, fmt.Errorf("init column buffer for %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
		}
		pr.ColumnBuffers[pathStr] = cb
	}

	if cb.cursorInvalid {
		return nil, nil, nil, ErrResetRequired
	}
	table, _, rerr := cb.ReadRows(int64(num))
	if rerr != nil {
		return []any{}, []int32{}, []int32{}, pr.invalidateColumn(cb, fmt.Errorf("read rows %v: %w", columnDisplayName(pr.SchemaHandler, pathStr), rerr))
	}
	values, err = pr.inspectionValues(table.Values, pr.SchemaHandler.SchemaElements[idx])
	if err != nil {
		return nil, nil, nil, err
	}
	return values, table.RepetitionLevels, table.DefinitionLevels, nil
}

// ReadColumnByIndex reads a column by index using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) ReadColumnByIndex(ctx context.Context, index, num int64) ([]any, []int32, []int32, error) {
	if err := pr.setCursorContext(ctx); err != nil {
		return nil, nil, nil, err
	}
	if index < 0 || index >= int64(len(pr.SchemaHandler.ValueColumns)) {
		return nil, nil, nil, fmt.Errorf("index %v out of range [0, %v)", index, len(pr.SchemaHandler.ValueColumns))
	}
	pathStr := pr.SchemaHandler.ValueColumns[index]
	values, rls, dls, err := pr.readColumn(pathStr, num)
	if err != nil {
		return values, rls, dls, fmt.Errorf("read column by index %v: %w", index, err)
	}
	return values, rls, dls, nil
}
