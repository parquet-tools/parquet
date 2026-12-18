package pio

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"sync"

	"github.com/parquet-tools/parquet/internal/perr"
)

const (
	// DefaultTailPrefetchSize is the default number of trailing bytes fetched on open.
	DefaultTailPrefetchSize int64 = 64 * 1024
	// DefaultCoalesceGap is the default maximum gap merged between adjacent byte ranges.
	DefaultCoalesceGap int64 = 64 * 1024
	// DefaultMaxReadSpan is the default maximum size of a coalesced range fetch.
	DefaultMaxReadSpan int64 = 8 * 1024 * 1024
	// DefaultReadMemoryLimit is the default byte budget for cached prefetch spans.
	DefaultReadMemoryLimit int64 = 64 * 1024 * 1024
	// DefaultReadParallelism is the default concurrent range fetch limit.
	DefaultReadParallelism = 4
)

// ByteRange represents a half-open byte interval [Offset, Offset+Length).
type ByteRange struct {
	Offset int64
	Length int64
}

// CoalesceOptions configures tail prefetch, range coalescing, and cache memory limits.
type CoalesceOptions struct {
	// TailPrefetchSize sets how many trailing bytes PrefetchTail reads; 0 uses default, <0 disables.
	TailPrefetchSize int64
	// CoalesceGap sets the maximum gap merged between ranges; 0 uses default, <0 disables coalescing.
	CoalesceGap int64
	// MaxReadSpan sets the maximum size of one merged range; <=0 uses default.
	MaxReadSpan int64
	// MemoryLimit bounds total cached prefetch bytes; 0 uses default, <0 means unlimited.
	MemoryLimit int64
	// Parallelism bounds concurrent range fetches; <=0 uses default.
	Parallelism int
}

type cachedSpan struct {
	offset int64
	data   []byte
	refs   int // held ranges that overlap the span
}

func (s cachedSpan) end() int64 {
	return s.offset + int64(len(s.data))
}

func (s cachedSpan) overlaps(r ByteRange) bool {
	return s.offset < r.Offset+r.Length && r.Offset < s.end()
}

// CoalescedReader caches a tail prefetch and coalesced ranges over an io.ReaderAt.
type CoalescedReader struct {
	base io.ReaderAt
	size int64
	opts CoalesceOptions

	mu        sync.RWMutex
	tailStart int64
	tailBuf   []byte
	spans     []cachedSpan
	held      map[ByteRange]int
	usedBytes int64
}

var (
	_ io.ReaderAt     = (*CoalescedReader)(nil)
	_ readerAtContext = (*CoalescedReader)(nil)
)

// NewCoalescedReader wraps base with tail prefetch and coalesced range caching.
func NewCoalescedReader(base io.ReaderAt, size int64, opts CoalesceOptions) (*CoalescedReader, error) {
	if base == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if size < 0 {
		return nil, perr.Errorf(perr.ErrInvalidOption, "negative file size %d", size)
	}
	normalized := normalizeCoalesceOptions(opts)
	return &CoalescedReader{
		base: base,
		size: size,
		opts: normalized,
	}, nil
}

func normalizeCoalesceOptions(opts CoalesceOptions) CoalesceOptions {
	if opts.TailPrefetchSize == 0 {
		opts.TailPrefetchSize = DefaultTailPrefetchSize
	}
	if opts.CoalesceGap == 0 {
		opts.CoalesceGap = DefaultCoalesceGap
	}
	if opts.MaxReadSpan <= 0 {
		opts.MaxReadSpan = DefaultMaxReadSpan
	}
	if opts.MemoryLimit == 0 {
		opts.MemoryLimit = DefaultReadMemoryLimit
	}
	if opts.Parallelism <= 0 {
		opts.Parallelism = DefaultReadParallelism
	}
	return opts
}

// Size returns the declared size of the underlying file.
func (c *CoalescedReader) Size() int64 {
	return c.size
}

// UsedBytes returns the bytes currently held in cached prefetch buffers (excluding tail).
func (c *CoalescedReader) UsedBytes() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.usedBytes
}

// PrefetchTail reads and caches the trailing TailPrefetchSize bytes of the file once.
func (c *CoalescedReader) PrefetchTail(ctx context.Context) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if c.size == 0 || c.opts.TailPrefetchSize < 0 {
		return nil
	}
	c.mu.RLock()
	loaded := c.tailBuf != nil
	c.mu.RUnlock()
	if loaded {
		return nil
	}

	n := min(c.size, c.opts.TailPrefetchSize)
	if c.opts.MemoryLimit > 0 && n > c.opts.MemoryLimit {
		n = c.opts.MemoryLimit
	}
	start := c.size - n
	buf := make([]byte, n)
	if _, err := ReadFullAt(ctx, c.base, buf, start); err != nil {
		return err
	}

	c.mu.Lock()
	if c.tailBuf == nil {
		c.tailStart = start
		c.tailBuf = buf
	}
	c.mu.Unlock()
	return nil
}

// PlanSpans sorts ranges and merges those separated by at most gap bytes into spans of at most maxSpan bytes; a range longer than maxSpan stays whole for reserveSpans to split within the memory budget.
func PlanSpans(ranges []ByteRange, fileSize, gap, maxSpan int64) []ByteRange {
	if len(ranges) == 0 || fileSize <= 0 || gap < 0 || maxSpan <= 0 {
		return nil
	}
	valid := make([]ByteRange, 0, len(ranges))
	for _, r := range ranges {
		if r.Length <= 0 || r.Offset >= fileSize {
			continue
		}
		start := max(r.Offset, 0)
		end := min(r.Offset+r.Length, fileSize)
		if end <= start {
			continue
		}
		valid = append(valid, ByteRange{Offset: start, Length: end - start})
	}
	if len(valid) == 0 {
		return nil
	}
	slices.SortFunc(valid, func(a, b ByteRange) int {
		if a.Offset < b.Offset {
			return -1
		}
		if a.Offset > b.Offset {
			return 1
		}
		if a.Length < b.Length {
			return -1
		}
		if a.Length > b.Length {
			return 1
		}
		return 0
	})

	merged := make([]ByteRange, 0, len(valid))
	cur := valid[0]
	for _, next := range valid[1:] {
		curEnd := cur.Offset + cur.Length
		nextEnd := next.Offset + next.Length
		if nextEnd <= curEnd {
			continue
		}
		// Planning only the part cur does not cover keeps a range overlapping a long one from being fetched twice.
		if next.Offset < curEnd {
			next = ByteRange{Offset: curEnd, Length: nextEnd - curEnd}
		}
		if next.Offset-curEnd <= gap && nextEnd-cur.Offset <= maxSpan {
			cur.Length = nextEnd - cur.Offset
			continue
		}
		merged = append(merged, cur)
		cur = next
	}
	merged = append(merged, cur)
	return merged
}

// Prefetch coalesces and fetches ranges within MemoryLimit and holds each range cached until Release; bytes past the budget are read on demand.
func (c *CoalescedReader) Prefetch(ctx context.Context, ranges []ByteRange) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	planned := PlanSpans(ranges, c.size, c.opts.CoalesceGap, c.opts.MaxReadSpan)
	toFetch := c.reserveSpans(planned)
	fetched, err := c.fetchSpans(ctx, toFetch)
	if err != nil {
		c.releaseReserved(toFetch)
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range ranges {
		if r.Length <= 0 {
			continue
		}
		if c.held == nil {
			c.held = make(map[ByteRange]int)
		}
		c.held[r]++
		for i := range c.spans {
			if c.spans[i].overlaps(r) {
				c.spans[i].refs++
			}
		}
	}
	for _, s := range fetched {
		for r, n := range c.held {
			if s.overlaps(r) {
				s.refs += n
			}
		}
		c.spans = append(c.spans, s)
	}
	slices.SortFunc(c.spans, func(a, b cachedSpan) int {
		return cmp.Compare(a.offset, b.offset)
	})
	return nil
}

// reserveSpans reserves budget for the uncached parts of planned in pieces of at most MaxReadSpan, in offset order, until the budget is full.
func (c *CoalescedReader) reserveSpans(planned []ByteRange) []ByteRange {
	c.mu.Lock()
	defer c.mu.Unlock()

	toFetch := make([]ByteRange, 0, len(planned))
	for _, span := range planned {
		end := span.Offset + span.Length
		// Advancing by each piece's length stays within end, so the offset cannot overflow.
		for off := span.Offset; off < end; {
			// Reserve only bytes not cached: jump over cached ones and stop where the next cached ones begin.
			data, start, next := c.cachedAtLocked(off)
			if data != nil {
				off = min(start+int64(len(data)), end)
				continue
			}
			n := min(c.opts.MaxReadSpan, end-off, next-off)
			// Cut the piece that crosses the budget so a span larger than the budget still caches its front, which is read first.
			if c.opts.MemoryLimit > 0 {
				n = min(n, c.opts.MemoryLimit-c.usedBytes)
				if n <= 0 {
					return toFetch
				}
			}
			c.usedBytes += n
			toFetch = append(toFetch, ByteRange{Offset: off, Length: n})
			off += n
		}
	}
	return toFetch
}

func (c *CoalescedReader) releaseReserved(spans []ByteRange) {
	var total int64
	for _, r := range spans {
		total += r.Length
	}
	c.mu.Lock()
	c.usedBytes = max(0, c.usedBytes-total)
	c.mu.Unlock()
}

func (c *CoalescedReader) fetchSpans(ctx context.Context, ranges []ByteRange) ([]cachedSpan, error) {
	results := make([]cachedSpan, len(ranges))
	workers := min(c.opts.Parallelism, len(ranges))
	if workers <= 1 {
		for i, r := range ranges {
			buf := make([]byte, r.Length)
			if _, err := ReadFullAt(ctx, c.base, buf, r.Offset); err != nil {
				return nil, err
			}
			results[i] = cachedSpan{offset: r.Offset, data: buf}
		}
		return results, nil
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	jobs := make(chan int, len(ranges))
	for i := range ranges {
		jobs <- i
	}
	close(jobs)

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if fetchCtx.Err() != nil {
					return
				}
				r := ranges[idx]
				buf := make([]byte, r.Length)
				if _, err := ReadFullAt(fetchCtx, c.base, buf, r.Offset); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				results[idx] = cachedSpan{offset: r.Offset, data: buf}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	// Workers stop without an error of their own once ctx is canceled, leaving spans unread.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return results, nil
}

// Release ends one hold that Prefetch placed on r and drops the cached spans no held range overlaps.
func (c *CoalescedReader) Release(r ByteRange) {
	c.mu.Lock()
	defer c.mu.Unlock()

	n := c.held[r]
	if n == 0 {
		return
	}
	if n == 1 {
		delete(c.held, r)
	} else {
		c.held[r] = n - 1
	}
	kept := c.spans[:0]
	for _, s := range c.spans {
		if s.overlaps(r) {
			s.refs--
		}
		if s.refs > 0 {
			kept = append(kept, s)
			continue
		}
		c.usedBytes = max(0, c.usedBytes-int64(len(s.data)))
	}
	clear(c.spans[len(kept):])
	c.spans = kept
}

// ReleaseAll drops all cached spans and the tail buffer.
func (c *CoalescedReader) ReleaseAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tailBuf = nil
	c.tailStart = 0
	c.spans = nil
	c.held = nil
	c.usedBytes = 0
}

// ReadAt implements io.ReaderAt using context.Background().
func (c *CoalescedReader) ReadAt(p []byte, off int64) (int, error) {
	return c.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext serves reads from the tail or span cache when covered, else delegates to base.
func (c *CoalescedReader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= c.size {
		return 0, io.EOF
	}
	if n, err, hit := c.readCached(p, off); hit {
		return n, err
	}
	return ReadAt(ctx, c.base, p, off)
}

// readCached serves a read whose bytes are all cached, across adjacent spans and the tail; on a miss p may hold some copied bytes.
func (c *CoalescedReader) readCached(p []byte, off int64) (int, error, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	end := c.size
	if int64(len(p)) < c.size-off {
		end = off + int64(len(p))
	}
	for pos := off; pos < end; {
		data, start, _ := c.cachedAtLocked(pos)
		if data == nil {
			return 0, nil, false
		}
		pos += int64(copy(p[pos-off:end-off], data[pos-start:]))
	}
	if n := int(end - off); n < len(p) {
		return n, io.EOF, true
	}
	return len(p), nil, true
}

// cachedAtLocked returns the cached bytes holding off and where they start; when off is not cached, it returns where the next cached bytes begin (math.MaxInt64 if none do).
func (c *CoalescedReader) cachedAtLocked(off int64) (data []byte, start, next int64) {
	next = math.MaxInt64
	if c.tailBuf != nil {
		if off >= c.tailStart {
			return c.tailBuf, c.tailStart, 0
		}
		next = c.tailStart
	}
	i := sort.Search(len(c.spans), func(i int) bool { return c.spans[i].offset > off })
	if i > 0 && off < c.spans[i-1].end() {
		return c.spans[i-1].data, c.spans[i-1].offset, 0
	}
	if i < len(c.spans) {
		next = min(next, c.spans[i].offset)
	}
	return nil, 0, next
}
