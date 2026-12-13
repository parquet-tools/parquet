package compress

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestCodec_UNCOMPRESSED(t *testing.T) {
	c := DefaultCompressor()
	raw := []byte{1, 2, 3}
	compressed, err := c.Compress(raw, format.CompressionCodec_UNCOMPRESSED)
	require.NoError(t, err)
	require.Equal(t, raw, compressed)

	uncompressed, err := c.Uncompress(compressed, format.CompressionCodec_UNCOMPRESSED)
	require.NoError(t, err)
	require.Equal(t, raw, uncompressed)
}
