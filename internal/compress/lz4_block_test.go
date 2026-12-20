package compress

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/require"
)

func TestLZ4LevelBlock(t *testing.T) {
	// 1 to 9 is what the frame writer took before compression moved to blocks,
	// since lz4.Level1 is 1<<9 and lz4.Level9 is 1<<17.
	require.Equal(t, lz4.Level1, lz4.CompressionLevel(1<<(8+1)))
	require.Equal(t, lz4.Level9, lz4.CompressionLevel(1<<(8+9)))

	input := bytes.Repeat([]byte("high compression block "), 64)
	for _, tt := range []struct {
		level int
		want  bool
	}{
		{-1, false},
		{0, true},
		{1, true},
		{9, true},
		{10, false},
	} {
		t.Run(strconv.Itoa(tt.level), func(t *testing.T) {
			compressBlock, err := lz4LevelBlock("codec", tt.level)
			if !tt.want {
				require.EqualError(t, err, "invalid codec compression level "+strconv.Itoa(tt.level)+": must be between 0 and 9")
				return
			}
			require.NoError(t, err)
			dst := make([]byte, lz4.CompressBlockBound(len(input)))
			n, err := compressBlock(input, dst)
			require.NoError(t, err)
			got := make([]byte, len(input))
			m, err := lz4.UncompressBlock(dst[:n], got)
			require.NoError(t, err)
			require.Equal(t, input, got[:m])

			// Level 0 is the fast compressor the codecs default to.
			fast := make([]byte, len(dst))
			f, err := new(lz4.Compressor).CompressBlock(input, fast)
			require.NoError(t, err)
			require.Equal(t, tt.level == 0, bytes.Equal(fast[:f], dst[:n]))
		})
	}
}
