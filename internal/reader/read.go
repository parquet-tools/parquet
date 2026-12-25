package reader

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/marshal"
)

// Read reads rows using ctx; a batch that fails to unmarshal is still consumed and dst is left unchanged. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) Read(ctx context.Context, dstInterface any) error {
	if err := pr.setRowCursorContext(ctx); err != nil {
		return err
	}
	return pr.read(dstInterface)
}

// ReadByNumber reads up to maxReadNumber objects using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) ReadByNumber(ctx context.Context, maxReadNumber int) ([]any, error) {
	if err := pr.setRowCursorContext(ctx); err != nil {
		return nil, err
	}
	if maxReadNumber < 0 {
		return nil, fmt.Errorf("negative maxReadNumber: %d", maxReadNumber)
	}

	var err error
	if pr.ObjType == nil {
		if pr.ObjType, err = pr.inferredType(); err != nil {
			return nil, fmt.Errorf("get type: %w", err)
		}
	}

	vs := reflect.MakeSlice(reflect.SliceOf(pr.ObjType), maxReadNumber, maxReadNumber)
	res := reflect.New(vs.Type())
	res.Elem().Set(vs)

	if err = pr.Read(ctx, res.Interface()); err != nil {
		return nil, fmt.Errorf("read by number: %w", err)
	}

	ln := res.Elem().Len()
	ret := make([]any, ln)
	for i := range ln {
		ret[i] = res.Elem().Index(i).Interface()
	}
	return ret, nil
}

func (pr *ParquetReader) read(dstInterface any) error {
	ptr := reflect.ValueOf(dstInterface)
	if ptr.Kind() != reflect.Pointer || ptr.Elem().Kind() != reflect.Slice {
		return fmt.Errorf("read destination must be a non-nil pointer to a slice, got %T", dstInterface)
	}
	dst := ptr.Elem()
	num := dst.Len()
	if num <= 0 {
		return nil
	}
	leaves := schema.Leaves(pr.SchemaHandler)
	if len(leaves) == 0 {
		pr.readNoColumnRows(dst)
		return nil
	}
	tables := make([]*layout.Table, len(leaves))
	if err := pr.fetchColumnData(num, tables); err != nil {
		return fmt.Errorf("fetch column data: %w", err)
	}
	// Every column fetched the batch, so consuming it on an unmarshal error keeps them aligned, as in v3.13.2.
	if pr.enforceUTF8 {
		for leaf, table := range tables {
			if table == nil {
				continue
			}
			// A projection can request text as unannotated bytes.
			se := table.Schema
			if ordinal := pr.ColumnBuffers[leaf].leafOrdinal; ordinal >= 0 {
				elements := pr.columnSchema.leafPaths[ordinal]
				se = elements[len(elements)-1]
			}
			if err := types.ValidateTextValues(se, table.Values); err != nil {
				return err
			}
		}
	}
	return pr.unmarshalToResult(num, tables, dstInterface)
}

// readNoColumnRows fills dst with empty rows, since a schema without columns
// records its rows only in the footer's row count.
func (pr *ParquetReader) readNoColumnRows(dst reflect.Value) {
	n := min(int64(dst.Len()), pr.noColumnRowsLeft())
	pr.noColumnRowsRead += n
	dst.SetLen(int(n))
	for i := range dst.Len() {
		dst.Index(i).SetZero()
	}
}

// noColumnRowsLeft is clamped at zero because Footer is exported and may have been altered after validation.
func (pr *ParquetReader) noColumnRowsLeft() int64 {
	return max(pr.GetNumRows()-pr.noColumnRowsRead, 0)
}

// fetchColumnData reads num rows of each open column into tables, by leaf ordinal, returning them all on failure.
func (pr *ParquetReader) fetchColumnData(num int, tables []*layout.Table) error {
	// Each column fills only its own slot, so the goroutines need no lock.
	_, err := pr.visitColumns(func(leaf int) error {
		table, _, err := pr.ColumnBuffers[leaf].ReadRows(int64(num))
		if err != nil {
			return fmt.Errorf("column %s: %w", pr.leafName(leaf), err)
		}
		tables[leaf] = table
		return nil
	})
	if err != nil && !pr.resetRequired {
		for leaf, batch := range tables {
			if batch != nil {
				pr.ColumnBuffers[leaf].unreadRows(batch)
			}
		}
	}
	return err
}

func (pr *ParquetReader) unmarshalToResult(num int, tables []*layout.Table, dstInterface any) error {
	ot := reflect.TypeOf(dstInterface).Elem().Elem()
	dstList := make([]any, pr.np)
	delta := (int64(num) + pr.np - 1) / pr.np

	var firstErr error
	var errMu sync.Mutex
	var wg sync.WaitGroup
	for c := range pr.np {
		bgn := c * delta
		end := min(bgn+delta, int64(num))
		if bgn >= int64(num) {
			bgn, end = int64(num), int64(num)
		}
		wg.Add(1)
		go func(b, e, index int) {
			defer wg.Done()
			dstList[index] = reflect.New(reflect.SliceOf(ot)).Interface()
			if err2 := marshal.Unmarshal(tables, b, e, dstList[index], pr.SchemaHandler); err2 != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err2
				}
				errMu.Unlock()
			}
		}(int(bgn), int(end), int(c))
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	dstValue := reflect.ValueOf(dstInterface).Elem()
	dstValue.SetLen(0)
	for _, dst := range dstList {
		dstValue.Set(reflect.AppendSlice(dstValue, reflect.ValueOf(dst).Elem()))
	}
	return nil
}
