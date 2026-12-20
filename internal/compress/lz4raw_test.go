package compress

import (
	"sync"
	"testing"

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
	t.Run("level 0 round-trip", func(t *testing.T) {
		c, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_LZ4_RAW, 0))
		require.NoError(t, err)

		input := []byte("test data for lz4 raw level 0 testing")
		compressed, err := c.Compress(input, format.CompressionCodec_LZ4_RAW)
		require.NoError(t, err)
		require.NotNil(t, compressed)

		output, err := c.Uncompress(compressed, format.CompressionCodec_LZ4_RAW)
		require.NoError(t, err)
		require.Equal(t, input, output)
	})

	t.Run("default level is distinct from explicit level 0", func(t *testing.T) {
		defaultCodec, err := newLZ4RawCompressor(nil)
		require.NoError(t, err)

		zero := 0
		levelZeroCodec, err := newLZ4RawCompressor(&zero)
		require.NoError(t, err)

		require.Equal(t, 9, int(lz4RawCompressionLevel(nil)))
		require.Equal(t, 0, int(lz4RawCompressionLevel(&zero)))

		input := []byte("test data for lz4 raw default and level 0 testing")
		defaultCompressed, err := defaultCodec.compress(input)
		require.NoError(t, err)
		levelZeroCompressed, err := levelZeroCodec.compress(input)
		require.NoError(t, err)

		defaultOutput, err := defaultCodec.uncompress(defaultCompressed, DefaultMaxDecompressedSize)
		require.NoError(t, err)
		require.Equal(t, input, defaultOutput)

		levelZeroOutput, err := levelZeroCodec.uncompress(levelZeroCompressed, DefaultMaxDecompressedSize)
		require.NoError(t, err)
		require.Equal(t, input, levelZeroOutput)
	})

	t.Run("valid level round-trip", func(t *testing.T) {
		c, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_LZ4_RAW, 4))
		require.NoError(t, err)

		input := []byte("test data for lz4 raw level testing, needs enough data to compress")
		compressed, err := c.Compress(input, format.CompressionCodec_LZ4_RAW)
		require.NoError(t, err)
		require.NotNil(t, compressed)

		output, err := c.Uncompress(compressed, format.CompressionCodec_LZ4_RAW)
		require.NoError(t, err)
		require.Equal(t, input, output)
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
