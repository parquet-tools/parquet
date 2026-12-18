package pio

import "slices"

// ByteRange represents a half-open byte interval [Offset, Offset+Length).
type ByteRange struct {
	Offset int64
	Length int64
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
