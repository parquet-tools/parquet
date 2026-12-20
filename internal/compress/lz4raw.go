//go:build !no_lz4raw
// +build !no_lz4raw

package compress

import (
	"errors"
	"fmt"
	"math"

	"github.com/pierrec/lz4/v4"

	"github.com/parquet-tools/parquet/format"
)

func init() {
	codecFactories[format.CompressionCodec_LZ4_RAW] = newLZ4RawCompressor

	defaultCodecs[format.CompressionCodec_LZ4_RAW] = &codec{
		compress:   lz4RawCompress(lz4.CompressionLevel(9)),
		uncompress: lz4RawUncompress,
	}
}

func lz4RawCompress(level lz4.CompressionLevel) func([]byte) ([]byte, error) {
	return func(buf []byte) ([]byte, error) {
		// CompressorHC is NOT thread-safe — must create per call
		lz4hc := lz4.CompressorHC{Level: level}
		res := make([]byte, lz4.CompressBlockBound(len(buf)))
		count, err := lz4hc.CompressBlock(buf, res)
		if err != nil {
			return nil, fmt.Errorf("lz4 raw compress: %w", err)
		}
		return res[:count], nil
	}
}

func lz4RawUncompress(buf []byte, maxSize int64) ([]byte, error) {
	// One buffer the most the block can produce, or maxSize if smaller, holds any output within
	// the limit, so a short buffer is an error rather than a reason to grow.
	size := min(int64(len(buf))*lz4MaxExpansion, int64(math.MaxInt))
	limited := maxSize >= 0 && maxSize < size
	if limited {
		size = maxSize
	}
	res := make([]byte, size)
	count, err := lz4.UncompressBlock(buf, res)
	if err == nil {
		return res[:count], nil
	}
	if limited && errors.Is(err, lz4.ErrInvalidSourceShortBuffer) {
		return nil, &outputSizeError{"invalid block or lz4 decompression output", maxSize}
	}
	return nil, fmt.Errorf("lz4 decompress: %w", err)
}

func lz4RawCompressionLevel(level *int) lz4.CompressionLevel {
	l := 9
	if level != nil {
		l = *level
	}
	return lz4.CompressionLevel(l)
}

func newLZ4RawCompressor(level *int) (*codec, error) {
	cl := lz4RawCompressionLevel(level)
	// Validate via test encode — CompressorHC does not validate level on construction
	testHC := lz4.CompressorHC{Level: cl}
	testSrc := []byte("test")
	testDst := make([]byte, lz4.CompressBlockBound(len(testSrc)))
	if _, err := testHC.CompressBlock(testSrc, testDst); err != nil {
		return nil, fmt.Errorf("invalid lz4 raw compression level %d: %w", int(cl), err)
	}

	return &codec{
		compress:   lz4RawCompress(cl),
		uncompress: lz4RawUncompress,
	}, nil
}
