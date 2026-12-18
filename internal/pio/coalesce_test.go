package pio

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type countingReaderAt struct {
	data  []byte
	calls atomic.Int64
	bytes atomic.Int64
	errAt int64 // -1 disables
}

func newCountingReaderAt(data []byte) *countingReaderAt {
	return &countingReaderAt{data: data, errAt: -1}
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return c.ReadAtContext(context.Background(), p, off)
}

func (c *countingReaderAt) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	c.calls.Add(1)
	if c.errAt >= 0 && off == c.errAt {
		return 0, errors.New("injected read error")
	}
	n, err := bytes.NewReader(c.data).ReadAt(p, off)
	c.bytes.Add(int64(n))
	return n, err
}

func makePattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return b
}

func TestPlanSpans(t *testing.T) {
	tests := []struct {
		name     string
		ranges   []ByteRange
		fileSize int64
		gap      int64
		maxSpan  int64
		want     []ByteRange
	}{
		{
			name:     "empty and disabled",
			ranges:   []ByteRange{{0, 10}},
			fileSize: 100,
			gap:      -1,
			maxSpan:  100,
			want:     nil,
		},
		{
			name: "filters invalid and clamps to fileSize",
			ranges: []ByteRange{
				{Offset: -5, Length: 10},
				{Offset: 50, Length: 0},
				{Offset: 100, Length: 10},
				{Offset: 90, Length: 20},
			},
			fileSize: 100,
			gap:      10,
			maxSpan:  100,
			want: []ByteRange{
				{Offset: 0, Length: 5},
				{Offset: 90, Length: 10},
			},
		},
		{
			name: "sorts merges within gap and respects maxSpan",
			ranges: []ByteRange{
				{Offset: 200, Length: 20},
				{Offset: 10, Length: 30},
				{Offset: 50, Length: 30},
				{Offset: 50, Length: 40},
				{Offset: 95, Length: 20},
			},
			fileSize: 300,
			gap:      15,
			maxSpan:  100,
			want: []ByteRange{
				{Offset: 10, Length: 80},  // [10,90), adding [95,115) would be 105 > maxSpan
				{Offset: 95, Length: 20},  // gap to 200 is 85 > 15
				{Offset: 200, Length: 20}, // standalone
			},
		},
		{
			// Splitting is left to reserveSpans, which stops at the memory budget.
			name:     "keeps a range longer than maxSpan whole",
			ranges:   []ByteRange{{Offset: 0, Length: 1 << 20}},
			fileSize: 1 << 20,
			gap:      0,
			maxSpan:  8,
			want:     []ByteRange{{Offset: 0, Length: 1 << 20}},
		},
		{
			name:     "absorbs a range inside a longer one",
			ranges:   []ByteRange{{Offset: 0, Length: 100}, {Offset: 105, Length: 10}, {Offset: 10, Length: 20}},
			fileSize: 200,
			gap:      10,
			maxSpan:  40,
			want:     []ByteRange{{Offset: 0, Length: 100}, {Offset: 105, Length: 10}},
		},
		{
			name:     "trims a range overlapping a longer one",
			ranges:   []ByteRange{{Offset: 0, Length: 100}, {Offset: 90, Length: 30}},
			fileSize: 200,
			gap:      0,
			maxSpan:  40,
			want:     []ByteRange{{Offset: 0, Length: 100}, {Offset: 100, Length: 20}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := PlanSpans(tc.ranges, tc.fileSize, tc.gap, tc.maxSpan)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCoalescedReaderTailAndHeldRanges(t *testing.T) {
	data := makePattern(256 * 1024)
	base := newCountingReaderAt(data)

	_, err := NewCoalescedReader(nil, 10, CoalesceOptions{})
	require.ErrorContains(t, err, "reader is nil")
	_, err = NewCoalescedReader(base, -1, CoalesceOptions{})
	require.ErrorContains(t, err, "negative file size")

	cr, err := NewCoalescedReader(base, int64(len(data)), CoalesceOptions{
		TailPrefetchSize: 16 * 1024,
		CoalesceGap:      4 * 1024,
		MaxReadSpan:      64 * 1024,
		MemoryLimit:      128 * 1024,
		Parallelism:      4,
	})
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), cr.Size())

	// Tail prefetch runs once and serves repeated tail reads without hitting base.
	ctx := context.Background()
	require.NoError(t, cr.PrefetchTail(ctx))
	require.NoError(t, cr.PrefetchTail(ctx))
	require.Equal(t, int64(1), base.calls.Load())

	tailSlice := make([]byte, 8)
	n, err := cr.ReadAtContext(ctx, tailSlice, int64(len(data))-8)
	require.NoError(t, err)
	require.Equal(t, 8, n)
	require.Equal(t, data[len(data)-8:], tailSlice)

	// Read extending past EOF from tail returns EOF with remaining bytes.
	over := make([]byte, 16)
	n, err = cr.ReadAt(over, int64(len(data))-4)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 4, n)
	require.Equal(t, data[len(data)-4:], over[:4])
	require.Equal(t, int64(1), base.calls.Load())

	// Coalesce 3 nearby column chunks + 1 distant chunk into 2 backend requests.
	ranges := []ByteRange{
		{Offset: 1000, Length: 4000},
		{Offset: 6000, Length: 4000},
		{Offset: 11000, Length: 4000},
		{Offset: 100000, Length: 8000},
		// Already covered by tail; should not trigger another fetch.
		{Offset: int64(len(data)) - 1024, Length: 1024},
	}
	require.NoError(t, cr.Prefetch(ctx, ranges))
	require.Equal(t, int64(3), base.calls.Load()) // 1 tail + 2 coalesced spans
	require.Equal(t, int64(14000+8000), cr.UsedBytes())

	// Concurrent reads across cached and uncached ranges must be race-free.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 1024)
			off := int64(1000 + id*500)
			gotN, readErr := cr.ReadAtContext(ctx, buf, off)
			require.NoError(t, readErr)
			require.Equal(t, len(buf), gotN)
			require.Equal(t, data[off:off+int64(len(buf))], buf)
		}(i)
	}
	wg.Wait()
	require.Equal(t, int64(3), base.calls.Load())

	// Uncached range delegates directly to base.
	uncached := make([]byte, 128)
	n, err = cr.ReadAtContext(ctx, uncached, 50000)
	require.NoError(t, err)
	require.Equal(t, 128, n)
	require.Equal(t, data[50000:50128], uncached)
	require.Equal(t, int64(4), base.calls.Load())

	// A coalesced span stays cached until every range it holds is released.
	cr.Release(ranges[0])
	cr.Release(ranges[1])
	require.Equal(t, int64(14000+8000), cr.UsedBytes())
	cr.Release(ranges[2])
	require.Equal(t, int64(8000), cr.UsedBytes())
	cr.Release(ranges[2]) // no longer held
	cr.Release(ranges[4]) // served by the tail, so no span was cached for it
	require.Equal(t, int64(8000), cr.UsedBytes())
	cr.Release(ranges[3])
	require.Equal(t, int64(0), cr.UsedBytes())

	cr.ReleaseAll()
	require.Equal(t, int64(0), cr.UsedBytes())
}

func TestCoalescedReaderMemoryLimitAndErrors(t *testing.T) {
	data := makePattern(64 * 1024)
	base := newCountingReaderAt(data)

	// A tiny memory limit caches what fits and leaves the rest uncached without failing.
	cr, err := NewCoalescedReader(base, int64(len(data)), CoalesceOptions{
		TailPrefetchSize: -1,
		CoalesceGap:      1024,
		MaxReadSpan:      32 * 1024,
		MemoryLimit:      4 * 1024,
		Parallelism:      1,
	})
	require.NoError(t, err)
	require.NoError(t, cr.PrefetchTail(context.Background()))
	require.Equal(t, int64(0), base.calls.Load())

	require.NoError(t, cr.Prefetch(context.Background(), []ByteRange{
		{Offset: 0, Length: 8 * 1024},     // exceeds the 4 KiB budget -> first 4 KiB cached
		{Offset: 16 * 1024, Length: 1024}, // budget already full -> not cached
	}))
	require.Equal(t, int64(1), base.calls.Load())
	require.Equal(t, int64(4*1024), cr.UsedBytes())

	// ReadAt edge cases.
	_, err = cr.ReadAtContext(context.Background(), make([]byte, 4), -1)
	require.ErrorContains(t, err, "negative offset")

	n, err := cr.ReadAtContext(context.Background(), nil, 0)
	require.NoError(t, err)
	require.Equal(t, 0, n)

	n, err = cr.ReadAtContext(context.Background(), make([]byte, 4), int64(len(data)))
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 0, n)

	// Injected error during parallel fetch releases reserved bytes.
	errBase := newCountingReaderAt(data)
	errBase.errAt = 32 * 1024
	errCR, err := NewCoalescedReader(errBase, int64(len(data)), CoalesceOptions{
		CoalesceGap: 1024,
		MaxReadSpan: 4 * 1024,
		MemoryLimit: 64 * 1024,
		Parallelism: 2,
	})
	require.NoError(t, err)
	err = errCR.Prefetch(context.Background(), []ByteRange{
		{Offset: 0, Length: 2048},
		{Offset: 32 * 1024, Length: 2048},
	})
	require.ErrorContains(t, err, "injected read error")
	require.Equal(t, int64(0), errCR.UsedBytes())

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, errCR.PrefetchTail(canceled), context.Canceled)
	require.ErrorIs(t, errCR.Prefetch(canceled, []ByteRange{{0, 10}}), context.Canceled)
	_, err = errCR.ReadAtContext(canceled, make([]byte, 4), 0)
	require.ErrorIs(t, err, context.Canceled)

	// Default options, repeated prefetch of already-covered span, cross-span fallback, and selective Release.
	defBase := newCountingReaderAt(data)
	defCR, err := NewCoalescedReader(defBase, int64(len(data)), CoalesceOptions{})
	require.NoError(t, err)
	require.NoError(t, defCR.Prefetch(context.Background(), []ByteRange{{Offset: 0, Length: 100}}))
	require.NoError(t, defCR.Prefetch(context.Background(), []ByteRange{{Offset: 10, Length: 50}})) // already covered
	require.NoError(t, defCR.Prefetch(context.Background(), []ByteRange{{Offset: 50000, Length: 100}}))
	require.Equal(t, int64(2), defBase.calls.Load())

	// Reading across the end of a non-EOF cached span falls back to base.
	cross := make([]byte, 200)
	n, err = defCR.ReadAtContext(context.Background(), cross, 50)
	require.NoError(t, err)
	require.Equal(t, 200, n)
	require.Equal(t, data[50:250], cross)
	require.Equal(t, int64(3), defBase.calls.Load())

	// The span at 0 is held by both of its ranges; the span at 50000 stays cached throughout.
	defCR.Release(ByteRange{Offset: 0, Length: 100})
	require.Equal(t, int64(200), defCR.UsedBytes())
	defCR.Release(ByteRange{Offset: 10, Length: 50})
	require.Equal(t, int64(100), defCR.UsedBytes())

	// Single-worker error path and PrefetchTail error path.
	singleErrBase := newCountingReaderAt(data)
	singleErrBase.errAt = 0
	singleErrCR, err := NewCoalescedReader(singleErrBase, int64(len(data)), CoalesceOptions{
		TailPrefetchSize: int64(len(data)),
		MemoryLimit:      1024,
		Parallelism:      1,
	})
	require.NoError(t, err)
	require.ErrorContains(t, singleErrCR.Prefetch(context.Background(), []ByteRange{{Offset: 0, Length: 128}}), "injected read error")
	singleErrBase.errAt = int64(len(data)) - 1024
	require.ErrorContains(t, singleErrCR.PrefetchTail(context.Background()), "injected read error")

	// Empty/invalid spans and sorting tie-breakers.
	require.Nil(t, PlanSpans([]ByteRange{{Offset: -10, Length: 5}}, 100, 10, 100))
	require.Equal(t, []ByteRange{{Offset: 10, Length: 20}}, PlanSpans([]ByteRange{
		{Offset: 10, Length: 20},
		{Offset: 10, Length: 10},
		{Offset: 10, Length: 10},
	}, 100, 0, 100))
	require.NoError(t, defCR.Prefetch(context.Background(), nil))
	require.NoError(t, defCR.Prefetch(context.Background(), []ByteRange{{Offset: 5, Length: 0}}))
	require.NoError(t, defCR.Prefetch(context.Background(), []ByteRange{{Offset: 0, Length: 50}}))
}

func TestCoalescedReaderSplitsLargeChunk(t *testing.T) {
	data := makePattern(64 * 1024)
	testCases := map[string]struct {
		memoryLimit int64
		wantCalls   int64
		wantUsed    int64
	}{
		// 20,000 bytes in spans of at most 4,096 take five reads.
		"fits-budget": {memoryLimit: 64 * 1024, wantCalls: 5, wantUsed: 20000},
		// A chunk larger than the budget is prefetched until the budget is full, the last piece cut short.
		"exceeds-budget": {memoryLimit: 10000, wantCalls: 3, wantUsed: 10000},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			base := newCountingReaderAt(data)
			cr, err := NewCoalescedReader(base, int64(len(data)), CoalesceOptions{
				TailPrefetchSize: -1,
				MaxReadSpan:      4096,
				MemoryLimit:      tc.memoryLimit,
				Parallelism:      2,
			})
			require.NoError(t, err)
			require.NoError(t, cr.Prefetch(context.Background(), []ByteRange{{Offset: 0, Length: 20000}}))
			require.Equal(t, tc.wantCalls, base.calls.Load())
			require.Equal(t, tc.wantUsed, cr.UsedBytes())

			// A read inside the first span is served from the cache.
			got := make([]byte, 100)
			n, err := cr.ReadAtContext(context.Background(), got, 1000)
			require.NoError(t, err)
			require.Equal(t, 100, n)
			require.Equal(t, data[1000:1100], got)
			require.Equal(t, tc.wantCalls, base.calls.Load())

			// So is a read inside the last span, even when the budget cut it short.
			n, err = cr.ReadAtContext(context.Background(), got, 9000)
			require.NoError(t, err)
			require.Equal(t, 100, n)
			require.Equal(t, data[9000:9100], got)
			require.Equal(t, tc.wantCalls, base.calls.Load())
		})
	}
}

// cancelingReaderAt cancels the prefetch partway: the read at cancelAt cancels it, and the read at waitAt waits for that.
type cancelingReaderAt struct {
	data     []byte
	cancel   context.CancelFunc
	waitAt   int64
	cancelAt int64
}

func (c *cancelingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return c.ReadAtContext(context.Background(), p, off)
}

func (c *cancelingReaderAt) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	switch off {
	case c.waitAt:
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			return 0, errors.New("prefetch was never canceled")
		}
	case c.cancelAt:
		c.cancel()
	}
	return bytes.NewReader(c.data).ReadAt(p, off)
}

func TestCoalescedReaderPrefetchCanceledMidway(t *testing.T) {
	data := makePattern(1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Two workers take spans 0 and 100 in order; the second cancels, so the third span is never read.
	base := &cancelingReaderAt{data: data, cancel: cancel, waitAt: 0, cancelAt: 100}
	cr, err := NewCoalescedReader(base, int64(len(data)), CoalesceOptions{
		TailPrefetchSize: -1,
		CoalesceGap:      1, // keep the three ranges as separate spans
		MemoryLimit:      4096,
		Parallelism:      2,
	})
	require.NoError(t, err)
	err = cr.Prefetch(ctx, []ByteRange{{Offset: 0, Length: 10}, {Offset: 100, Length: 10}, {Offset: 200, Length: 10}})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, cr.UsedBytes())

	// Nothing was cached, so a later read goes to the base reader.
	got := make([]byte, 10)
	n, err := cr.ReadAtContext(context.Background(), got, 200)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, data[200:210], got)
}

func TestReserveSpansSplitsWithinBudget(t *testing.T) {
	testCases := map[string]struct {
		size        int64
		cached      []ByteRange
		planned     []ByteRange
		maxSpan     int64
		memoryLimit int64
		want        []ByteRange
	}{
		// A 16 GiB range under a 64 KiB budget yields only the eight 8 KiB pieces that fit.
		"budget-bounds-pieces": {
			size:        1 << 34,
			planned:     []ByteRange{{Offset: 0, Length: 1 << 34}},
			maxSpan:     8 << 10,
			memoryLimit: 64 << 10,
			want: []ByteRange{
				{Offset: 0, Length: 8 << 10},
				{Offset: 8 << 10, Length: 8 << 10},
				{Offset: 16 << 10, Length: 8 << 10},
				{Offset: 24 << 10, Length: 8 << 10},
				{Offset: 32 << 10, Length: 8 << 10},
				{Offset: 40 << 10, Length: 8 << 10},
				{Offset: 48 << 10, Length: 8 << 10},
				{Offset: 56 << 10, Length: 8 << 10},
			},
		},
		// The piece that crosses the budget is cut to what remains, and later spans get nothing.
		"budget-filled-in-offset-order": {
			size:        1000,
			planned:     []ByteRange{{Offset: 0, Length: 300}, {Offset: 500, Length: 50}},
			maxSpan:     100,
			memoryLimit: 260,
			want:        []ByteRange{{Offset: 0, Length: 100}, {Offset: 100, Length: 100}, {Offset: 200, Length: 60}},
		},
		// A span larger than both the budget and the read span still caches its first bytes.
		"span-larger-than-budget": {
			size:        16 << 20,
			planned:     []ByteRange{{Offset: 0, Length: 16 << 20}},
			maxSpan:     8 << 20,
			memoryLimit: 1 << 10,
			want:        []ByteRange{{Offset: 0, Length: 1 << 10}},
		},
		// Pieces already cached are skipped and cost no budget.
		"covered-piece-skipped": {
			size:        1000,
			cached:      []ByteRange{{Offset: 0, Length: 100}},
			planned:     []ByteRange{{Offset: 0, Length: 100}, {Offset: 200, Length: 100}},
			maxSpan:     100,
			memoryLimit: 160,
			want:        []ByteRange{{Offset: 200, Length: 60}},
		},
		// A piece that starts in cached bytes is reserved from the first byte not cached.
		"cached-prefix-skipped": {
			size:        1000,
			cached:      []ByteRange{{Offset: 0, Length: 100}},
			planned:     []ByteRange{{Offset: 0, Length: 200}},
			maxSpan:     1000,
			memoryLimit: 160,
			want:        []ByteRange{{Offset: 100, Length: 60}},
		},
		// A piece stops where cached bytes begin and resumes after them.
		"cached-middle-skipped": {
			size:        1000,
			cached:      []ByteRange{{Offset: 100, Length: 50}},
			planned:     []ByteRange{{Offset: 0, Length: 300}},
			maxSpan:     1000,
			memoryLimit: 1000,
			want:        []ByteRange{{Offset: 0, Length: 100}, {Offset: 150, Length: 150}},
		},
		// A cached piece is skipped whole even when a single byte of budget is left.
		"covered-piece-skipped-with-one-byte-left": {
			size:        1 << 20,
			cached:      []ByteRange{{Offset: 0, Length: 512 << 10}},
			planned:     []ByteRange{{Offset: 0, Length: 1 << 20}},
			maxSpan:     512 << 10,
			memoryLimit: 512<<10 + 1,
			want:        []ByteRange{{Offset: 512 << 10, Length: 1}},
		},
		"near-max-int64": {
			size:        math.MaxInt64,
			planned:     []ByteRange{{Offset: math.MaxInt64 - 10, Length: 10}},
			maxSpan:     8,
			memoryLimit: 64,
			want:        []ByteRange{{Offset: math.MaxInt64 - 10, Length: 8}, {Offset: math.MaxInt64 - 2, Length: 2}},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cr, err := NewCoalescedReader(newCountingReaderAt(nil), tc.size, CoalesceOptions{
				TailPrefetchSize: -1,
				MaxReadSpan:      tc.maxSpan,
				MemoryLimit:      tc.memoryLimit,
			})
			require.NoError(t, err)
			var used int64
			for _, r := range tc.cached {
				cr.spans = append(cr.spans, cachedSpan{offset: r.Offset, data: make([]byte, r.Length)})
				used += r.Length
			}
			cr.usedBytes = used
			require.Equal(t, tc.want, cr.reserveSpans(tc.planned))
			for _, r := range tc.want {
				used += r.Length
			}
			require.Equal(t, used, cr.UsedBytes())
		})
	}
}

func TestCoalescedReaderReleaseKeepsHeldBytes(t *testing.T) {
	a, b, c := ByteRange{Offset: 0, Length: 100}, ByteRange{Offset: 50, Length: 100}, ByteRange{Offset: 500, Length: 100}
	type step struct {
		release bool
		r       ByteRange
		used    int64 // UsedBytes after the step
	}
	testCases := map[string]struct {
		limit       int64
		steps       []step
		wantFetched int64
	}{
		// a is held but not cached while c fills the budget, so the span later fetched for b also holds a and outlives b.
		"later-span-counts-earlier-hold": {limit: 100, steps: []step{
			{r: c, used: 100},
			{r: a, used: 100},
			{release: true, r: c},
			{r: b, used: 100},
			{release: true, r: b, used: 100},
			{release: true, r: a},
		}, wantFetched: 200},
		// b fetches only its bytes past a, which are dropped with b.
		"overlap-fetches-only-new-bytes": {limit: 1000, steps: []step{
			{r: a, used: 100}, {r: b, used: 150}, {release: true, r: b, used: 100}, {release: true, r: a},
		}, wantFetched: 150},
		"repeated-hold": {limit: 1000, steps: []step{
			{r: a, used: 100}, {r: a, used: 100}, {release: true, r: a, used: 100}, {release: true, r: a},
		}, wantFetched: 100},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			base := newCountingReaderAt(makePattern(1000))
			cr, err := NewCoalescedReader(base, 1000, CoalesceOptions{TailPrefetchSize: -1, MemoryLimit: tc.limit})
			require.NoError(t, err)
			for i, st := range tc.steps {
				if st.release {
					cr.Release(st.r)
				} else {
					require.NoError(t, cr.Prefetch(context.Background(), []ByteRange{st.r}))
				}
				require.Equal(t, st.used, cr.UsedBytes(), "after step %d", i)
			}
			require.Equal(t, tc.wantFetched, base.bytes.Load())
		})
	}
}

func TestCoalescedReaderReadsAcrossCachedRuns(t *testing.T) {
	data := makePattern(1000)
	base := newCountingReaderAt(data)
	cr, err := NewCoalescedReader(base, int64(len(data)), CoalesceOptions{TailPrefetchSize: 100, MaxReadSpan: 50})
	require.NoError(t, err)
	require.NoError(t, cr.PrefetchTail(context.Background()))
	// Cached: pieces [100,150) and [150,200), pieces [800,850) and [850,900) that stop at the tail, and the tail [900,1000).
	require.NoError(t, cr.Prefetch(context.Background(), []ByteRange{{Offset: 100, Length: 100}, {Offset: 800, Length: 200}}))
	require.Equal(t, int64(200), cr.UsedBytes())

	testCases := map[string]struct {
		off       int64
		length    int
		wantN     int
		wantEOF   bool
		wantCalls int64
	}{
		"across-pieces":        {off: 140, length: 20, wantN: 20},
		"across-tail-boundary": {off: 880, length: 40, wantN: 40},
		"through-tail-to-eof":  {off: 830, length: 200, wantN: 170, wantEOF: true},
		"across-gap":           {off: 190, length: 20, wantN: 20, wantCalls: 1},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			before := base.calls.Load()
			got := make([]byte, tc.length)
			n, err := cr.ReadAtContext(context.Background(), got, tc.off)
			if tc.wantEOF {
				require.ErrorIs(t, err, io.EOF)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantN, n)
			require.Equal(t, data[tc.off:tc.off+int64(n)], got[:n])
			require.Equal(t, tc.wantCalls, base.calls.Load()-before)
		})
	}
}
