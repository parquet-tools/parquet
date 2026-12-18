package pio

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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
