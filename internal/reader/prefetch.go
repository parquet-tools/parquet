package reader

import (
	"context"

	"github.com/parquet-tools/parquet/internal/pio"
)

type chunkKey struct {
	column   *ColumnBufferType
	rowGroup int64
}

// chunkPrefetch tracks one column chunk's prefetch; held means the cache keeps rng for the column.
type chunkPrefetch struct {
	done     chan struct{}
	err      error
	rng      pio.ByteRange
	held     bool
	finished bool
}

var closedDone = func() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

// prefetchChunk caches cbt's current chunk before its first page is read.
func (pr *ParquetReader) prefetchChunk(ctx context.Context, cbt *ColumnBufferType) error {
	rg := cbt.RowGroupIndex - 1
	if pr.coalesced == nil || pr.coalesceGap < 0 || pr.Footer == nil || rg < 0 || int(rg) >= len(pr.Footer.RowGroups) {
		return nil
	}

	pr.prefetchMu.Lock()
	if st, ok := pr.prefetchedChunks[chunkKey{cbt, rg}]; ok {
		pr.prefetchMu.Unlock()
		select {
		case <-st.done:
			return st.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if pr.prefetchedChunks == nil {
		pr.prefetchedChunks = make(map[chunkKey]*chunkPrefetch)
	}
	// When every column reads the same rows, as in Read and SkipRows, each column not past this
	// row group will read it too, so their chunks come in the same fetch; a single-column read
	// fetches only its own chunk.
	done := make(chan struct{})
	batch := make(map[chunkKey]*chunkPrefetch)
	var ranges []pio.ByteRange
	if pr.readingAllColumns {
		for _, cb := range pr.ColumnBuffers {
			if cb != nil && cb != cbt && cb.prefetchRowGroup <= rg {
				pr.addChunkLocked(batch, &ranges, chunkKey{cb, rg}, done)
			}
		}
	}
	pr.addChunkLocked(batch, &ranges, chunkKey{cbt, rg}, done)
	pr.prefetchMu.Unlock()

	err := pr.coalesced.Prefetch(ctx, ranges)

	pr.prefetchMu.Lock()
	for key, st := range batch {
		st.err = err
		switch {
		case err != nil:
			if pr.prefetchedChunks[key] == st {
				delete(pr.prefetchedChunks, key)
			}
		case st.finished:
			// The column finished or left the chunk while it was being fetched.
			pr.coalesced.Release(st.rng)
		default:
			st.held = true
		}
	}
	pr.prefetchMu.Unlock()
	close(done)
	return err
}

func (pr *ParquetReader) addChunkLocked(batch map[chunkKey]*chunkPrefetch, ranges *[]pio.ByteRange, key chunkKey, done chan struct{}) {
	if _, ok := pr.prefetchedChunks[key]; ok {
		return
	}
	st := &chunkPrefetch{done: done}
	if r, ok := chunkRange(key.column, key.rowGroup); ok {
		st.rng = r
		*ranges = append(*ranges, r)
	}
	pr.prefetchedChunks[key] = st
	batch[key] = st
}

// chunkRange returns the bytes of cb's chunk in row group rg, from its dictionary page through its last data page.
func chunkRange(cb *ColumnBufferType, rg int64) (pio.ByteRange, bool) {
	group := cb.Footer.RowGroups[rg]
	if group == nil {
		return pio.ByteRange{}, false
	}
	idx, err := cb.chunkIndex(rg)
	cols := group.GetColumns()
	if err != nil || idx < 0 || idx >= len(cols) || cols[idx] == nil || cols[idx].MetaData == nil {
		return pio.ByteRange{}, false
	}
	md := cols[idx].MetaData
	start := md.GetDataPageOffset()
	if md.IsSetDictionaryPageOffset() && md.GetDictionaryPageOffset() < start {
		start = md.GetDictionaryPageOffset()
	}
	length := md.GetTotalCompressedSize()
	return pio.ByteRange{Offset: start, Length: length}, start >= 0 && length > 0
}

// finishChunk lets the cache drop cbt's chunk in row group rg once cbt has read all of its bytes.
func (pr *ParquetReader) finishChunk(cbt *ColumnBufferType, rg int64) {
	if pr.coalesced == nil {
		return
	}
	pr.prefetchMu.Lock()
	defer pr.prefetchMu.Unlock()
	key := chunkKey{cbt, rg}
	st, ok := pr.prefetchedChunks[key]
	if !ok {
		// Record the chunk as read so no other column prefetches it for cbt.
		if pr.prefetchedChunks == nil {
			pr.prefetchedChunks = make(map[chunkKey]*chunkPrefetch)
		}
		pr.prefetchedChunks[key] = &chunkPrefetch{done: closedDone, finished: true}
		return
	}
	pr.finishLocked(st)
}

// moveChunk records that cbt moved from row group from to row group to, dropping its chunk in from.
func (pr *ParquetReader) moveChunk(cbt *ColumnBufferType, from, to int64) {
	pr.prefetchMu.Lock()
	defer pr.prefetchMu.Unlock()
	cbt.prefetchRowGroup = to
	key := chunkKey{cbt, from}
	if st, ok := pr.prefetchedChunks[key]; ok {
		pr.finishLocked(st)
		delete(pr.prefetchedChunks, key)
	}
}

func (pr *ParquetReader) finishLocked(st *chunkPrefetch) {
	st.finished = true
	if st.held {
		pr.coalesced.Release(st.rng)
		st.held = false
	}
}

func (pr *ParquetReader) releaseAllPrefetchedChunks() {
	if pr.coalesced == nil {
		return
	}
	pr.prefetchMu.Lock()
	defer pr.prefetchMu.Unlock()
	for key, st := range pr.prefetchedChunks {
		pr.finishLocked(st)
		delete(pr.prefetchedChunks, key)
	}
}
