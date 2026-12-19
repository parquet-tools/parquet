package reader

import (
	"context"
	"math"
	"slices"

	"github.com/parquet-tools/parquet/internal/pio"
)

// minWindow keeps a prefetch window worth a request when the read memory limit is spread over many columns.
const minWindow = 64 << 10

type chunkKey struct {
	column   *ColumnBufferType
	rowGroup int64
}

// chunkPrefetch tracks one column chunk's prefetch; held means the cache keeps rng, the column's window into the chunk ending at end.
type chunkPrefetch struct {
	done     chan struct{}
	err      error
	rng      pio.ByteRange
	end      int64
	window   int64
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
	if pr.readingAllColumns {
		for _, cb := range pr.ColumnBuffers {
			if cb != nil && cb != cbt && cb.prefetchRowGroup <= rg {
				pr.addChunkLocked(batch, chunkKey{cb, rg}, done)
			}
		}
	}
	pr.addChunkLocked(batch, chunkKey{cbt, rg}, done)
	ranges := pr.sizeWindows(batch)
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

func (pr *ParquetReader) addChunkLocked(batch map[chunkKey]*chunkPrefetch, key chunkKey, done chan struct{}) {
	if _, ok := pr.prefetchedChunks[key]; ok {
		return
	}
	st := &chunkPrefetch{done: done}
	if r, ok := chunkRange(key.column, key.rowGroup); ok {
		st.rng = r
		st.end = r.Offset + r.Length
	}
	pr.prefetchedChunks[key] = st
	batch[key] = st
}

// sizeWindows cuts each chunk in batch to the front window it prefetches, so that the windows fit half the read memory limit and leave the other half to the next row group.
func (pr *ParquetReader) sizeWindows(batch map[chunkKey]*chunkPrefetch) []pio.ByteRange {
	lengths := make([]int64, 0, len(batch))
	for _, st := range batch {
		if st.rng.Length > 0 {
			lengths = append(lengths, st.rng.Length)
		}
	}
	budget := int64(-1)
	if pr.readMemoryLimit > 0 {
		budget = pr.readMemoryLimit / 2
	}
	window := windowSize(lengths, budget)
	ranges := make([]pio.ByteRange, 0, len(lengths))
	for _, st := range batch {
		st.window = window
		if st.rng.Length > 0 {
			st.rng.Length = min(st.rng.Length, window)
			ranges = append(ranges, st.rng)
		}
	}
	return ranges
}

// windowSize returns the largest window that keeps chunks of the given lengths, each cut to it, within budget; a negative budget is unlimited.
func windowSize(lengths []int64, budget int64) int64 {
	if budget < 0 {
		return math.MaxInt64
	}
	sorted := slices.Sorted(slices.Values(lengths))
	for i, n := range sorted {
		share := budget / int64(len(sorted)-i)
		if n > share {
			return max(share, minWindow)
		}
		budget -= n
	}
	return math.MaxInt64
}

// cachedEnd returns where the cached bytes from off end, up to limit, first moving cbt's window to off when off lies in cbt's chunk but outside the cache.
func (pr *ParquetReader) cachedEnd(ctx context.Context, cbt *ColumnBufferType, off, limit int64) (int64, bool, error) {
	if pr.coalesced == nil {
		return 0, false, nil
	}
	if end, ok := pr.coalesced.CachedEnd(off, limit); ok {
		return end, true, nil
	}
	pr.prefetchMu.Lock()
	st, ok := pr.prefetchedChunks[chunkKey{cbt, cbt.RowGroupIndex - 1}]
	if !ok || st.finished || !isClosed(st.done) || off >= st.end {
		pr.prefetchMu.Unlock()
		return 0, false, nil
	}
	if st.held {
		pr.coalesced.Release(st.rng)
		st.held = false
	}
	// Read from the file in one request when the read is longer than a window, which would take a
	// request per window, or the cache lacks room for a window, which would cut it to a few bytes.
	n := min(st.window, st.end-off)
	if limit-off > n || pr.readMemoryLimit > 0 && pr.readMemoryLimit-pr.coalesced.UsedBytes() < min(n, minWindow) {
		pr.prefetchMu.Unlock()
		return 0, false, nil
	}
	// Only cbt's own reads touch its chunk's state once the chunk's prefetch is done, so the
	// state can be updated around the fetch rather than holding the lock through it.
	st.rng = pio.ByteRange{Offset: off, Length: n}
	pr.prefetchMu.Unlock()
	if err := pr.coalesced.Prefetch(ctx, []pio.ByteRange{st.rng}); err != nil {
		return 0, false, err
	}
	pr.prefetchMu.Lock()
	st.held = true
	pr.prefetchMu.Unlock()
	end, ok := pr.coalesced.CachedEnd(off, limit)
	return end, ok, nil
}

func isClosed(done chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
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
