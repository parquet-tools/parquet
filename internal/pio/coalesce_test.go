package pio

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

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
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := PlanSpans(tc.ranges, tc.fileSize, tc.gap, tc.maxSpan)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCoalescedReaderTailAndGroups(t *testing.T) {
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
	require.NoError(t, cr.PrefetchGroup(ctx, 0, ranges))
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

	// ReleaseGroup reclaims group memory.
	cr.ReleaseGroup(0)
	require.Equal(t, int64(0), cr.UsedBytes())

	cr.ReleaseAll()
	require.Equal(t, int64(0), cr.UsedBytes())
}

func TestCoalescedReaderMemoryLimitAndErrors(t *testing.T) {
	data := makePattern(64 * 1024)
	base := newCountingReaderAt(data)

	// Tiny memory limit skips caching oversized spans without failing.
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

	require.NoError(t, cr.PrefetchGroup(context.Background(), 1, []ByteRange{
		{Offset: 0, Length: 8 * 1024},     // exceeds 4 KiB budget -> skipped
		{Offset: 16 * 1024, Length: 1024}, // fits -> cached
	}))
	require.Equal(t, int64(1), base.calls.Load())
	require.Equal(t, int64(1024), cr.UsedBytes())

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
	err = errCR.PrefetchGroup(context.Background(), 2, []ByteRange{
		{Offset: 0, Length: 2048},
		{Offset: 32 * 1024, Length: 2048},
	})
	require.ErrorContains(t, err, "injected read error")
	require.Equal(t, int64(0), errCR.UsedBytes())

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, errCR.PrefetchTail(canceled), context.Canceled)
	require.ErrorIs(t, errCR.PrefetchGroup(canceled, 3, []ByteRange{{0, 10}}), context.Canceled)
	_, err = errCR.ReadAtContext(canceled, make([]byte, 4), 0)
	require.ErrorIs(t, err, context.Canceled)

	// Default options, repeated prefetch of already-covered span, cross-span fallback, and selective ReleaseGroup.
	defBase := newCountingReaderAt(data)
	defCR, err := NewCoalescedReader(defBase, int64(len(data)), CoalesceOptions{})
	require.NoError(t, err)
	require.NoError(t, defCR.PrefetchGroup(context.Background(), 10, []ByteRange{{Offset: 0, Length: 100}}))
	require.NoError(t, defCR.PrefetchGroup(context.Background(), 10, []ByteRange{{Offset: 10, Length: 50}})) // already covered
	require.NoError(t, defCR.PrefetchGroup(context.Background(), 11, []ByteRange{{Offset: 50000, Length: 100}}))
	require.Equal(t, int64(2), defBase.calls.Load())

	// Reading across the end of a non-EOF cached span falls back to base.
	cross := make([]byte, 200)
	n, err = defCR.ReadAtContext(context.Background(), cross, 50)
	require.NoError(t, err)
	require.Equal(t, 200, n)
	require.Equal(t, data[50:250], cross)
	require.Equal(t, int64(3), defBase.calls.Load())

	// Release only group 10; group 11 stays cached.
	defCR.ReleaseGroup(10)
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
	require.ErrorContains(t, singleErrCR.PrefetchGroup(context.Background(), 1, []ByteRange{{Offset: 0, Length: 128}}), "injected read error")
	singleErrBase.errAt = int64(len(data)) - 1024
	require.ErrorContains(t, singleErrCR.PrefetchTail(context.Background()), "injected read error")

	// Empty/invalid spans and sorting tie-breakers.
	require.Nil(t, PlanSpans([]ByteRange{{Offset: -10, Length: 5}}, 100, 10, 100))
	require.Equal(t, []ByteRange{{Offset: 10, Length: 20}}, PlanSpans([]ByteRange{
		{Offset: 10, Length: 20},
		{Offset: 10, Length: 10},
		{Offset: 10, Length: 10},
	}, 100, 0, 100))
	require.NoError(t, defCR.PrefetchGroup(context.Background(), 12, nil))
	require.NoError(t, defCR.PrefetchGroup(context.Background(), 12, []ByteRange{{Offset: 0, Length: 50}}))
	_, _, ok := copyFromSpan(make([]byte, 4), 0, 10, []byte("abcd"), 100)
	require.False(t, ok)
}
