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

	// As for LZ4, writes default to the fast compressor, which level 0 also selects.
	defaultCodecs[format.CompressionCodec_LZ4_RAW] = &codec{
		compress:   lz4RawCompress(lz4FastBlock()),
		uncompress: lz4RawUncompress,
	}
}

// lz4RawCompress writes buf as a single raw LZ4 block.
func lz4RawCompress(compressBlock func(src, dst []byte) (int, error)) func([]byte) ([]byte, error) {
	return func(buf []byte) ([]byte, error) {
		res := make([]byte, lz4.CompressBlockBound(len(buf)))
		count, err := compressBlock(buf, res)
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

func newLZ4RawCompressor(level *int) (*codec, error) {
	// NewCompressor always passes a level; nil takes the fast default as defaultCodecs does.
	l := 0
	if level != nil {
		l = *level
	}
	compressBlock, err := lz4LevelBlock("lz4 raw", l)
	if err != nil {
		return nil, err
	}
	return &codec{
		compress:   lz4RawCompress(compressBlock),
		uncompress: lz4RawUncompress,
	}, nil
}
