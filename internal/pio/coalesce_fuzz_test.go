package pio

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// refusingReaderAt fails every read while refusing is set, proving a read was served from the cache.
type refusingReaderAt struct {
	r         *bytes.Reader
	refusing  bool
	sawRefuse bool
}

func (r *refusingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if r.refusing {
		r.sawRefuse = true
		return 0, errors.New("read reached the source")
	}
	return r.r.ReadAt(p, off)
}

func FuzzCoalescedReader(f *testing.F) {
	// Each op is five bytes: the op, an offset and a length, and for a two-range prefetch the second
	// range's distance from the first and its length. The first seed's pairs sit 5 and 20 bytes apart.
	f.Add(uint16(1000), int8(100), uint8(8), uint8(50), int16(300), []byte{0, 10, 20, 0, 0, 0, 60, 70, 0, 0, 3, 15, 30, 0, 0, 4, 10, 40, 0, 0, 1, 10, 2, 10, 3, 1, 100, 2, 40, 3, 2, 0, 0, 0, 0})
	f.Add(uint16(500), int8(-1), uint8(64), uint8(15), int16(100), []byte{0, 0, 10, 0, 0, 0, 100, 10, 0, 0, 1, 0, 120, 200, 30, 4, 0, 200, 0, 0, 2, 1, 0, 0, 0, 2, 0, 0, 0, 0})
	f.Add(uint16(64), int8(0), uint8(0), uint8(0), int16(-1), []byte{5, 0, 0, 0, 0, 1, 10, 250, 127, 9, 6, 0, 0, 0, 0, 3, 0, 255, 0, 0})

	f.Fuzz(func(t *testing.T, size uint16, tail int8, gap, maxSpan uint8, limit int16, ops []byte) {
		// A small file and a bounded op count keep each input fast even with one-byte spans.
		size %= 4096
		ops = ops[:min(len(ops), 64*5)]
		ctx := context.Background()
		data := makePattern(int(size))
		base := &refusingReaderAt{r: bytes.NewReader(data)}
		cr, err := NewCoalescedReader(base, int64(size), CoalesceOptions{
			TailPrefetchSize: int64(tail),
			CoalesceGap:      int64(gap),
			MaxReadSpan:      int64(maxSpan) + 1,
			MemoryLimit:      int64(limit),
			Parallelism:      2,
		})
		require.NoError(t, err)

		// Offsets reach a little past the end of the file, and lengths are at least one byte.
		scale := func(b byte) int64 { return int64(b) * (int64(size) + 16) / 256 }
		// The second range starts up to four gaps before or after the first one's end, so it
		// overlaps the first, sits within the coalesce gap, or lies beyond it.
		distance := func(b byte) int64 { return int64(int8(b)) * max(int64(gap), 16) / 32 }
		var held []ByteRange
		for i := 0; i+4 < len(ops); i += 5 {
			off, length := scale(ops[i+1]), scale(ops[i+2])+1
			switch ops[i] % 7 {
			case 0, 1:
				ranges := []ByteRange{{Offset: off, Length: length}}
				if ops[i]%7 == 1 {
					ranges = append(ranges, ByteRange{Offset: off + length + distance(ops[i+3]), Length: scale(ops[i+4]) + 1})
				}
				require.NoError(t, cr.Prefetch(ctx, ranges))
				held = append(held, ranges...)
				// A span no held range overlaps would be fetched for nothing and dropped by the next Release.
				for _, s := range cr.spans {
					require.Positive(t, s.refs, "span [%d,%d)", s.offset, s.end())
				}
			case 2:
				if len(held) > 0 {
					j := int(ops[i+1]) % len(held)
					cr.Release(held[j])
					held = append(held[:j], held[j+1:]...)
				}
			case 3:
				got := make([]byte, length)
				want := make([]byte, length)
				n, err := cr.ReadAt(got, off)
				wantN, wantErr := bytes.NewReader(data).ReadAt(want, off)
				require.Equal(t, wantN, n)
				require.Equal(t, want[:wantN], got[:n])
				require.Equal(t, wantErr == nil, err == nil, "err %v, want %v", err, wantErr)
			case 4:
				end, ok := cr.CachedEnd(off, off+length)
				if !ok {
					break
				}
				require.Greater(t, end, off)
				require.LessOrEqual(t, end, min(off+length, int64(size)))
				got := make([]byte, end-off)
				base.refusing = true
				n, err := cr.ReadAt(got, off)
				base.refusing = false
				require.NoError(t, err)
				require.False(t, base.sawRefuse, "CachedEnd reported [%d,%d) cached", off, end)
				require.Equal(t, data[off:end], got[:n])
			case 5:
				require.NoError(t, cr.PrefetchTail(ctx))
			case 6:
				cr.ReleaseAll()
				held = nil
			}
			if limit > 0 {
				require.LessOrEqual(t, cr.UsedBytes(), int64(limit))
			}
		}

		// Releasing every held range frees every cached byte.
		for _, r := range held {
			cr.Release(r)
		}
		require.Zero(t, cr.UsedBytes())
		require.Empty(t, cr.spans)
	})
}
