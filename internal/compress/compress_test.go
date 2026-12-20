package compress

import (
	"bytes"
	"errors"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestCompress(t *testing.T) {
	testCases := []struct {
		name         string
		codec        format.CompressionCodec
		rawData      []byte
		expectedData []byte
		errMsg       string
	}{
		{
			name:         "uncompressed-data",
			codec:        format.CompressionCodec_UNCOMPRESSED,
			rawData:      []byte{1, 2, 3, 4, 5},
			expectedData: []byte{1, 2, 3, 4, 5},
		},
		{
			name:         "uncompressed-empty",
			codec:        format.CompressionCodec_UNCOMPRESSED,
			rawData:      []byte{},
			expectedData: []byte{},
		},
		{
			name:         "uncompressed-nil",
			codec:        format.CompressionCodec_UNCOMPRESSED,
			rawData:      nil,
			expectedData: nil,
		},
		{
			name:         "snappy-compression",
			codec:        format.CompressionCodec_SNAPPY,
			rawData:      []byte{1, 2, 3, 4, 5},
			expectedData: nil, // Will be verified by round-trip test
		},
		{
			name:    "unsupported-codec",
			codec:   format.CompressionCodec(-1),
			rawData: []byte{1, 2, 3, 4, 5},
			errMsg:  "unsupported compress method",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			actualCompressedData, err := Compress(testCase.rawData, testCase.codec)

			if testCase.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), testCase.errMsg)
				require.Nil(t, actualCompressedData)
			} else if testCase.codec == format.CompressionCodec_UNCOMPRESSED {
				require.NoError(t, err)
				if testCase.name == "uncompressed-nil" {
					decompressed, err := Uncompress(actualCompressedData, testCase.codec)
					require.NoError(t, err)
					require.Equal(t, 0, len(decompressed))
				} else {
					require.Equal(t, testCase.expectedData, actualCompressedData)
				}
			} else {
				require.NoError(t, err)
				if actualCompressedData != nil {
					decompressed, err := Uncompress(actualCompressedData, testCase.codec)
					require.NoError(t, err)
					require.Equal(t, testCase.rawData, decompressed)
				}
			}
		})
	}
}

func TestCompressLargeData(t *testing.T) {
	// Test with larger data that should benefit from compression
	largeData := make([]byte, 10000)
	for i := range largeData {
		largeData[i] = byte(i % 10) // Repeating pattern for better compression
	}

	compressed, err := Compress(largeData, format.CompressionCodec_SNAPPY)
	require.NoError(t, err)
	require.NotNil(t, compressed)
	require.Less(t, len(compressed), len(largeData))

	decompressed, err := Uncompress(compressed, format.CompressionCodec_SNAPPY)
	require.NoError(t, err)
	require.Equal(t, largeData, decompressed)
}

func TestDefaultCompressorCodecRoundTrip(t *testing.T) {
	testCases := []struct {
		name  string
		codec format.CompressionCodec
	}{
		{"uncompressed", format.CompressionCodec_UNCOMPRESSED},
		{"snappy", format.CompressionCodec_SNAPPY},
		{"gzip", format.CompressionCodec_GZIP},
		{"lz4", format.CompressionCodec_LZ4},
		{"zstd", format.CompressionCodec_ZSTD},
		{"brotli", format.CompressionCodec_BROTLI},
		{"lz4raw", format.CompressionCodec_LZ4_RAW},
	}

	input := bytes.Repeat([]byte("default codec pool initialization test data "), 128)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			compressed, err := Compress(input, tc.codec)
			require.NoError(t, err)
			require.NotNil(t, compressed)

			decompressed, err := Uncompress(compressed, tc.codec)
			require.NoError(t, err)
			require.Equal(t, input, decompressed)
		})
	}
}

func TestErrorHandling(t *testing.T) {
	// Test Uncompress with unsupported codec
	_, err := Uncompress([]byte{1, 2, 3}, format.CompressionCodec(999))
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported compress method")

	// Test Compress with unsupported codec returns error
	result, err := Compress([]byte{1, 2, 3}, format.CompressionCodec(999))
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported compress method")
	require.Nil(t, result)
}

func TestUncompress(t *testing.T) {
	testCases := []struct {
		name             string
		codec            format.CompressionCodec
		compressedData   []byte
		expectedData     []byte
		expectedErrorMsg string
	}{
		{
			name:           "successful-snappy-decompression",
			codec:          format.CompressionCodec_SNAPPY,
			compressedData: []byte{3, 8, 1, 2, 3},
			expectedData:   []byte{1, 2, 3},
		},
		{
			name:             "corrupt-snappy-input",
			codec:            format.CompressionCodec_SNAPPY,
			compressedData:   []byte{1, 2, 3},
			expectedData:     nil,
			expectedErrorMsg: "corrupt input",
		},
		{
			name:             "unsupported-compression-codec",
			codec:            format.CompressionCodec(-1),
			compressedData:   []byte{1, 2, 3},
			expectedData:     nil,
			expectedErrorMsg: "unsupported compress method",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			actualData, err := Uncompress(testCase.compressedData, testCase.codec)

			if testCase.expectedErrorMsg == "" {
				// Expecting success
				require.NoError(t, err)
				require.Equal(t, testCase.expectedData, actualData)
			} else {
				// Expecting error
				require.Error(t, err)
				require.Contains(t, err.Error(), testCase.expectedErrorMsg)
				require.Equal(t, testCase.expectedData, actualData)
			}
		})
	}
}

func TestDecompressionSizeLimit(t *testing.T) {
	// Create test data that will exceed a small limit
	testData := make([]byte, 1000)
	for i := range testData {
		testData[i] = byte(i % 256)
	}

	// Compress with snappy using default compressor
	compressed, err := Compress(testData, format.CompressionCodec_SNAPPY)
	require.NoError(t, err)
	require.NotNil(t, compressed)

	// Create compressor with small limit — decompression should fail
	smallLimit, err := NewCompressor(WithMaxDecompressedSize(100))
	require.NoError(t, err)

	_, err = smallLimit.Uncompress(compressed, format.CompressionCodec_SNAPPY)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrDecompressedSizeExceeded)

	// Create compressor with larger limit — decompression should succeed
	largeLimit, err := NewCompressor(WithMaxDecompressedSize(10000))
	require.NoError(t, err)

	decompressed, err := largeLimit.Uncompress(compressed, format.CompressionCodec_SNAPPY)
	require.NoError(t, err)
	require.Equal(t, testData, decompressed)
}

func TestUncompressWithExpectedSize(t *testing.T) {
	testData := []byte("Hello, World! This is test data for compression.")
	compressed, err := Compress(testData, format.CompressionCodec_SNAPPY)
	require.NoError(t, err)
	require.NotNil(t, compressed)

	c := DefaultCompressor()

	// Test with correct expected size
	decompressed, err := c.UncompressWithExpectedSize(compressed, format.CompressionCodec_SNAPPY, int64(len(testData)))
	require.NoError(t, err)
	require.Equal(t, testData, decompressed)

	// Test with wrong expected size
	_, err = c.UncompressWithExpectedSize(compressed, format.CompressionCodec_SNAPPY, int64(len(testData)+10))
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not match expected size")

	// Test with expected size exceeding max
	smallLimit, err := NewCompressor(WithMaxDecompressedSize(10))
	require.NoError(t, err)
	_, err = smallLimit.UncompressWithExpectedSize(compressed, format.CompressionCodec_SNAPPY, int64(len(testData)))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrDecompressedSizeExceeded)

	// Test top-level UncompressWithExpectedSize
	decompressed2, err := UncompressWithExpectedSize(compressed, format.CompressionCodec_SNAPPY, int64(len(testData)))
	require.NoError(t, err)
	require.Equal(t, testData, decompressed2)

	t.Run("unsupported codec returns decompressor error", func(t *testing.T) {
		_, err := c.UncompressWithExpectedSize([]byte("bad"), format.CompressionCodec(-1), int64(len(testData)))
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported compress method")
	})

	t.Run("corrupt compressed data returns decompressor error", func(t *testing.T) {
		_, err := c.UncompressWithExpectedSize([]byte{1, 2, 3}, format.CompressionCodec_SNAPPY, int64(len(testData)))
		require.Error(t, err)
		require.Contains(t, err.Error(), "corrupt input")
	})
}

func TestDeclaredPageSizeLimit(t *testing.T) {
	for method := range defaultCodecs {
		t.Run(method.String(), func(t *testing.T) {
			c := DefaultCompressor().WithMaxDecompressedSize(NoSizeLimit)
			data := bytes.Repeat([]byte("page"), 1000)
			buf, err := c.Compress(data, method)
			require.NoError(t, err)
			for _, limit := range []int64{0, 3} {
				_, err := c.UncompressWithExpectedSize(buf, method, limit)
				require.ErrorContains(t, err, "declared page size")
				require.NotErrorIs(t, err, ErrDecompressedSizeExceeded)
			}
			_, err = c.UncompressWithExpectedSize(buf, method, -1)
			require.ErrorContains(t, err, "negative")
			for _, input := range [][]byte{data, {}} {
				buf, err := c.Compress(input, method)
				require.NoError(t, err)
				got, err := c.UncompressWithExpectedSize(buf, method, int64(len(input)))
				require.NoError(t, err)
				require.True(t, bytes.Equal(input, got))
			}
		})
	}
}

func TestNewCompressor(t *testing.T) {
	t.Run("default settings", func(t *testing.T) {
		c, err := NewCompressor()
		require.NoError(t, err)
		require.Equal(t, int64(DefaultMaxDecompressedSize), c.MaxDecompressedSize())
	})

	t.Run("custom max size", func(t *testing.T) {
		c, err := NewCompressor(WithMaxDecompressedSize(1024))
		require.NoError(t, err)
		require.Equal(t, int64(1024), c.MaxDecompressedSize())
	})

	t.Run("invalid max size", func(t *testing.T) {
		for _, size := range []int64{0, -2} {
			_, err := NewCompressor(WithMaxDecompressedSize(size))
			require.ErrorContains(t, err, "value must be positive or -1")
		}
	})

	t.Run("no limit", func(t *testing.T) {
		c, err := NewCompressor(WithMaxDecompressedSize(NoSizeLimit))
		require.NoError(t, err)
		require.Equal(t, int64(NoSizeLimit), c.MaxDecompressedSize())

		// Should decompress without limit
		testData := make([]byte, 1000)
		compressed, err := c.Compress(testData, format.CompressionCodec_SNAPPY)
		require.NoError(t, err)
		decompressed, err := c.Uncompress(compressed, format.CompressionCodec_SNAPPY)
		require.NoError(t, err)
		require.Equal(t, testData, decompressed)
	})

	t.Run("unsupported codec level", func(t *testing.T) {
		_, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_UNCOMPRESSED, 5))
		require.Error(t, err)
		require.Contains(t, err.Error(), "does not support compression levels")
	})

	t.Run("codec without factory", func(t *testing.T) {
		_, err := NewCompressor(WithCompressionLevel(format.CompressionCodec_SNAPPY, 5))
		require.Error(t, err)
		require.Contains(t, err.Error(), "does not support compression levels")
	})
}

func TestCompressorCompressionLevelRoundTrip(t *testing.T) {
	testCases := []struct {
		name  string
		codec format.CompressionCodec
		level int
	}{
		{"gzip-level-1", format.CompressionCodec_GZIP, 1},
		{"gzip-level-9", format.CompressionCodec_GZIP, 9},
		{"zstd-level-1", format.CompressionCodec_ZSTD, 1},
		{"zstd-level-22", format.CompressionCodec_ZSTD, 22},
		{"brotli-level-0", format.CompressionCodec_BROTLI, 0},
		{"brotli-level-11", format.CompressionCodec_BROTLI, 11},
		{"lz4raw-level-0", format.CompressionCodec_LZ4_RAW, 0},
		{"lz4raw-level-1", format.CompressionCodec_LZ4_RAW, 1},
		{"lz4raw-level-9", format.CompressionCodec_LZ4_RAW, 9},
		{"lz4-level-0", format.CompressionCodec_LZ4, 0},
		{"lz4-level-1", format.CompressionCodec_LZ4, 1},
	}

	input := make([]byte, 1000)
	for i := range input {
		input[i] = byte(i % 10)
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCompressor(WithCompressionLevel(tc.codec, tc.level))
			require.NoError(t, err)

			compressed, err := c.Compress(input, tc.codec)
			require.NoError(t, err)
			require.NotNil(t, compressed)

			decompressed, err := c.Uncompress(compressed, tc.codec)
			require.NoError(t, err)
			require.Equal(t, input, decompressed)
		})
	}
}

func TestDefaultCompressor(t *testing.T) {
	c := DefaultCompressor()
	require.NotNil(t, c)
	require.Equal(t, int64(DefaultMaxDecompressedSize), c.MaxDecompressedSize())

	// Should be the same instance on repeated calls
	c2 := DefaultCompressor()
	require.Same(t, c, c2)
}

func TestCompressorWithMaxDecompressedSize(t *testing.T) {
	c := DefaultCompressor().WithMaxDecompressedSize(16)
	require.Equal(t, int64(16), c.MaxDecompressedSize())
	require.Equal(t, int64(DefaultMaxDecompressedSize), DefaultCompressor().MaxDecompressedSize())

	compressed, err := c.Compress(make([]byte, 32), format.CompressionCodec_GZIP)
	require.NoError(t, err)
	_, err = c.Uncompress(compressed, format.CompressionCodec_GZIP)
	require.ErrorIs(t, err, ErrDecompressedSizeExceeded)
	data, err := c.WithMaxDecompressedSize(NoSizeLimit).Uncompress(compressed, format.CompressionCodec_GZIP)
	require.NoError(t, err)
	require.Len(t, data, 32)
}

func TestCompressorCheckSize(t *testing.T) {
	c := DefaultCompressor().WithMaxDecompressedSize(16)
	require.NoError(t, c.CheckSize(16))
	require.ErrorIs(t, c.CheckSize(17), ErrDecompressedSizeExceeded)
	require.NoError(t, c.WithMaxDecompressedSize(NoSizeLimit).CheckSize(1<<40))
}

func TestErrDecompressedSizeExceeded(t *testing.T) {
	require.True(t, errors.Is(ErrDecompressedSizeExceeded, ErrDecompressedSizeExceeded))
}

func Test_limitedReadAll(t *testing.T) {
	t.Run("within limit", func(t *testing.T) {
		data := []byte("hello world")
		reader := bytes.NewReader(data)
		result, err := limitedReadAll(reader, 100)
		require.NoError(t, err)
		require.Equal(t, data, result)
	})

	t.Run("exceeds limit", func(t *testing.T) {
		data := []byte("hello world")
		reader := bytes.NewReader(data)
		_, err := limitedReadAll(reader, 5)
		require.ErrorContains(t, err, "decompressed data exceeds maximum size 5")
		require.ErrorIs(t, err, ErrDecompressedSizeExceeded)
	})

	t.Run("disabled limit", func(t *testing.T) {
		data := []byte("hello world")
		reader := bytes.NewReader(data)
		result, err := limitedReadAll(reader, NoSizeLimit)
		require.NoError(t, err)
		require.Equal(t, data, result)
	})
}

func TestErrDecompressedSizeExceededNamesOption(t *testing.T) {
	require.ErrorContains(t, ErrDecompressedSizeExceeded, "reader.WithMaxDecompressedSize")
}

func TestUncompressMalformedPageAllocation(t *testing.T) {
	junk := make([]byte, 8<<10)
	for i := range junk {
		junk[i] = byte(i*7 + 3)
	}
	tests := []struct {
		name  string
		codec format.CompressionCodec
		buf   []byte
		want  string
	}{
		{"zstd without magic", format.CompressionCodec_ZSTD, junk, "magic number mismatch"},
		{"zstd truncated header", format.CompressionCodec_ZSTD, []byte{0x28, 0xb5, 0x2f, 0xfd}, "unexpected EOF"},
		{"zstd skippable frame then junk", format.CompressionCodec_ZSTD, append([]byte{0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0}, junk...), "magic number mismatch"},
		{"zstd truncated skippable frame", format.CompressionCodec_ZSTD, append([]byte{0x50, 0x2a, 0x4d, 0x18, 0xff, 0xff, 0, 0}, junk...), "skippable frame of 65535 bytes exceeds the 8192 that remain"},
		{"lz4 raw invalid block", format.CompressionCodec_LZ4_RAW, junk[:1<<10], "lz4 decompress"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A small malformed page declaring the default limit must fail without allocating toward it.
			var err error
			allocated := allocatedBytes(func() {
				_, err = DefaultCompressor().UncompressWithExpectedSize(tt.buf, tt.codec, DefaultMaxDecompressedSize)
			})
			require.ErrorContains(t, err, tt.want)
			require.Less(t, allocated, uint64(1<<20))
		})
	}

	// Empty input has no frame header but is still an empty zstd page.
	got, err := DefaultCompressor().UncompressWithExpectedSize(nil, format.CompressionCodec_ZSTD, 0)
	require.NoError(t, err)
	require.Empty(t, got)
}

// allocatedBytes reports the bytes allocated while f runs.
func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestZeroDecompressedSizeLimit(t *testing.T) {
	c := DefaultCompressor().WithMaxDecompressedSize(0)
	require.NoError(t, c.CheckSize(0))
	require.ErrorIs(t, c.CheckSize(1), ErrDecompressedSizeExceeded)
	_, err := c.UncompressWithExpectedSize([]byte("x"), format.CompressionCodec_UNCOMPRESSED, 1)
	require.ErrorIs(t, err, ErrDecompressedSizeExceeded)
}
