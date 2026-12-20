package compress

import (
	"strings"
	"sync"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestLz4RawCompress(t *testing.T) {
	c := DefaultCompressor()
	input := []byte("Peter Parker")
	compressed := []byte{
		0xc0, 0x50, 0x65, 0x74, 0x65, 0x72, 0x20, 0x50, 0x61, 0x72, 0x6b, 0x65, 0x72,
	}

	// compression
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			output, err := c.Compress(input, format.CompressionCodec_LZ4_RAW)
			require.NoError(t, err)
			require.Equal(t, compressed, output)
		}()
	}
	wg.Wait()

	// uncompression
	output, err := c.Uncompress(compressed, format.CompressionCodec_LZ4_RAW)
	require.NoError(t, err)
	require.Equal(t, input, output)
}

func TestLz4RawUncompressLargeData(t *testing.T) {
	c := DefaultCompressor()

	// Test with larger data that requires buffer growth
	largeInput := make([]byte, 10000)
	for i := range largeInput {
		largeInput[i] = byte(i % 256)
	}

	compressed, err := c.Compress(largeInput, format.CompressionCodec_LZ4_RAW)
	require.NoError(t, err)
	require.NotNil(t, compressed)

	output, err := c.Uncompress(compressed, format.CompressionCodec_LZ4_RAW)
	require.NoError(t, err)
	require.Equal(t, largeInput, output)

	// Zeros come close to the format's 255-fold expansion limit.
	zeros := make([]byte, 1<<20)
	compressed, err = c.Compress(zeros, format.CompressionCodec_LZ4_RAW)
	require.NoError(t, err)
	require.Greater(t, len(zeros)/len(compressed), 200)
	output, err = c.UncompressWithExpectedSize(compressed, format.CompressionCodec_LZ4_RAW, int64(len(zeros)))
	require.NoError(t, err)
	require.Equal(t, zeros, output)
}

func TestLz4RawUncompressSizeLimit(t *testing.T) {
	c := DefaultCompressor()

	// Create compressible data
	input := make([]byte, 5000)
	for i := range input {
		input[i] = byte(i % 10) // Repeating pattern
	}

	compressed, err := c.Compress(input, format.CompressionCodec_LZ4_RAW)
	require.NoError(t, err)
	require.NotNil(t, compressed)

	// Set a small limit that will be exceeded
	smallLimit, err := NewCompressor(WithMaxDecompressedSize(100))
	require.NoError(t, err)

	_, err = smallLimit.Uncompress(compressed, format.CompressionCodec_LZ4_RAW)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrDecompressedSizeExceeded)
}

func TestLz4RawCompressionLevel(t *testing.T) {
	input := []byte(strings.Repeat("lz4 raw levels match lz4; ", 40) + "with a tail that differs")

	t.Run("default writes the fast compressor's block", func(t *testing.T) {
		want := make([]byte, lz4.CompressBlockBound(len(input)))
		n, err := new(lz4.Compressor).CompressBlock(input, want)
		require.NoError(t, err)
		got, err := DefaultCompressor().Compress(input, format.CompressionCodec_LZ4_RAW)
		require.NoError(t, err)
		require.Equal(t, want[:n], got)

		// Level 0 picks the same compressor, so a column can override a file-level level back to it.
		fast, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_LZ4_RAW, 0))
		require.NoError(t, err)
		zero, err := fast.Compress(input, format.CompressionCodec_LZ4_RAW)
		require.NoError(t, err)
		require.Equal(t, got, zero)
		unset, err := newLZ4RawCompressor(nil)
		require.NoError(t, err)
		zero, err = unset.compress(input)
		require.NoError(t, err)
		require.Equal(t, got, zero)

		leveled, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_LZ4_RAW, 9))
		require.NoError(t, err)
		hc, err := leveled.Compress(input, format.CompressionCodec_LZ4_RAW)
		require.NoError(t, err)
		require.NotEqual(t, got, hc)
	})

	t.Run("levels outside 0 to 9 are rejected", func(t *testing.T) {
		for _, level := range []int{-1, 10} {
			_, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_LZ4_RAW, level))
			require.ErrorContains(t, err, "invalid lz4 raw compression level")
		}
	})

	t.Run("concurrent compression with custom level", func(t *testing.T) {
		c, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_LZ4_RAW, 4))
		require.NoError(t, err)

		input := []byte("Peter Parker")
		var wg sync.WaitGroup
		for range 10 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				compressed, compErr := c.Compress(input, format.CompressionCodec_LZ4_RAW)
				require.NoError(t, compErr)
				require.NotNil(t, compressed)
			}()
		}
		wg.Wait()
	})
}

func TestLz4RawUncompressInvalidData(t *testing.T) {
	// The buffer is sized to the most the block could produce, so invalid data is not
	// reported as oversized, and without a limit the buffer no longer grows without end.
	for _, limit := range []int64{DefaultMaxDecompressedSize, NoSizeLimit} {
		c := DefaultCompressor().WithMaxDecompressedSize(limit)
		_, err := c.Uncompress([]byte{0xFF, 0xFF, 0xFF, 0xFF}, format.CompressionCodec_LZ4_RAW)
		require.ErrorContains(t, err, "lz4 decompress")
		require.NotErrorIs(t, err, ErrDecompressedSizeExceeded)
	}
}

func TestLz4RawTruncatedDeclaredPage(t *testing.T) {
	c := DefaultCompressor()
	buf, err := c.Compress([]byte("some text"), format.CompressionCodec_LZ4_RAW)
	require.NoError(t, err)
	_, err = c.UncompressWithExpectedSize(buf[:len(buf)-1], format.CompressionCodec_LZ4_RAW, 9)
	require.ErrorContains(t, err, "invalid")
	require.NotErrorIs(t, err, ErrDecompressedSizeExceeded)
	require.NotContains(t, err.Error(), "WithMaxDecompressedSize")
}
