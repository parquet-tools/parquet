package reader

import (
	"context"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/pio"
)

type rgPrefetchState struct {
	done chan struct{}
	err  error
}

func (pr *ParquetReader) ensureRowGroupPrefetched(ctx context.Context, rgIndex int64) error {
	if pr.coalesced == nil || pr.coalesceGap < 0 || pr.Footer == nil {
		return nil
	}
	if rgIndex < 0 || int(rgIndex) >= len(pr.Footer.RowGroups) {
		return nil
	}

	pr.prefetchMu.Lock()
	if pr.skipRGPrefetch[rgIndex] {
		pr.prefetchMu.Unlock()
		return nil
	}
	if pr.prefetchedRG == nil {
		pr.prefetchedRG = make(map[int64]*rgPrefetchState)
	}
	if st, ok := pr.prefetchedRG[rgIndex]; ok {
		pr.prefetchMu.Unlock()
		select {
		case <-st.done:
			return st.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	st := &rgPrefetchState{done: make(chan struct{})}
	pr.prefetchedRG[rgIndex] = st
	pr.prefetchMu.Unlock()

	ranges := pr.rowGroupPrefetchRanges(rgIndex)
	err := pr.coalesced.PrefetchGroup(ctx, rgIndex, ranges)
	st.err = err
	close(st.done)
	if err != nil {
		pr.prefetchMu.Lock()
		delete(pr.prefetchedRG, rgIndex)
		pr.prefetchMu.Unlock()
		return err
	}
	return nil
}

func (pr *ParquetReader) rowGroupPrefetchRanges(rgIndex int64) []pio.ByteRange {
	rg := pr.Footer.RowGroups[rgIndex]
	if rg == nil || pr.SchemaHandler == nil {
		return nil
	}
	cols := rg.GetColumns()
	ranges := make([]pio.ByteRange, 0, len(pr.SchemaHandler.ValueColumns))
	for _, pathStr := range pr.SchemaHandler.ValueColumns {
		leaf := pr.columnSchema.leafOrdinal(pr.SchemaHandler, pr.fileSchemaHandler, pathStr, pr.caseInsensitive)
		idx, err := locateChunk(cols, rgIndex, pr.fileSchemaHandler(), leaf, func(path []string) bool {
			return columnPathToInPath(pr.SchemaHandler, pr.fileSchemaHandler, path, pr.caseInsensitive) == pathStr
		})
		if err != nil || idx < 0 || idx >= len(cols) {
			continue
		}
		ranges = appendChunkPrefetchRange(ranges, cols[idx])
	}
	if pr.filterState != nil {
		for _, fc := range pr.filterState.plan.extraCols {
			if fc.leafIdx >= 0 && fc.leafIdx < len(cols) {
				ranges = appendChunkPrefetchRange(ranges, cols[fc.leafIdx])
			}
		}
	}
	return ranges
}

func appendChunkPrefetchRange(ranges []pio.ByteRange, chunk *format.ColumnChunk) []pio.ByteRange {
	if chunk == nil || chunk.MetaData == nil {
		return ranges
	}
	start := chunk.MetaData.GetDataPageOffset()
	if chunk.MetaData.IsSetDictionaryPageOffset() && chunk.MetaData.GetDictionaryPageOffset() < start {
		start = chunk.MetaData.GetDictionaryPageOffset()
	}
	length := chunk.MetaData.GetTotalCompressedSize()
	if start >= 0 && length > 0 {
		ranges = append(ranges, pio.ByteRange{Offset: start, Length: length})
	}
	return ranges
}

func (pr *ParquetReader) releaseCompletedRowGroups() {
	if pr.coalesced == nil || len(pr.ColumnBuffers) == 0 {
		return
	}
	minRG := int64(-1)
	for _, cb := range pr.ColumnBuffers {
		if cb == nil {
			continue
		}
		rg := cb.RowGroupIndex - 1
		if minRG < 0 || rg < minRG {
			minRG = rg
		}
	}
	if minRG <= 0 {
		return
	}
	pr.prefetchMu.Lock()
	for g := range pr.prefetchedRG {
		if g < minRG {
			pr.coalesced.ReleaseGroup(g)
			delete(pr.prefetchedRG, g)
		}
	}
	pr.prefetchMu.Unlock()
}

func (pr *ParquetReader) releaseAllPrefetchedGroups() {
	if pr.coalesced == nil {
		return
	}
	pr.prefetchMu.Lock()
	for g := range pr.prefetchedRG {
		pr.coalesced.ReleaseGroup(g)
		delete(pr.prefetchedRG, g)
	}
	pr.prefetchMu.Unlock()
}
