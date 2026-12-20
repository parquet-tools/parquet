//go:build !no_lz4 || !no_lz4raw
// +build !no_lz4 !no_lz4raw

package compress

import (
	"fmt"
	"sync"

	"github.com/pierrec/lz4/v4"
)

// lz4MaxExpansion bounds how far a raw LZ4 block can expand: a match-length byte adds at most 255.
const lz4MaxExpansion = 255

// lz4BlockCompressor is what the fast and high compression block compressors share.
type lz4BlockCompressor interface {
	CompressBlock(src, dst []byte) (int, error)
}

// pooledLZ4Block compresses raw blocks with pooled compressors.
func pooledLZ4Block(newCompressor func() any) func(src, dst []byte) (int, error) {
	// Neither compressor is safe to share, and both carry tables far larger than a
	// chunk. Reuse is safe: each zeroes its tables when handed a new block.
	pool := sync.Pool{New: newCompressor}
	return func(src, dst []byte) (int, error) {
		compressor := pool.Get().(lz4BlockCompressor)
		defer pool.Put(compressor)
		return compressor.CompressBlock(src, dst)
	}
}

// lz4FastBlock compresses raw blocks with pooled fast compressors.
func lz4FastBlock() func(src, dst []byte) (int, error) {
	return pooledLZ4Block(func() any { return new(lz4.Compressor) })
}

// lz4LevelBlock compresses raw blocks at level 0, the fast default, or 1 to 9; name labels range errors.
func lz4LevelBlock(name string, level int) (func(src, dst []byte) (int, error), error) {
	if level < 0 || level > 9 {
		return nil, fmt.Errorf("invalid %s compression level %d: must be between 0 and 9", name, level)
	}
	if level == 0 {
		return lz4FastBlock(), nil
	}
	// Levels 1 to 9 are what the frame writer took, and lz4.Level1 through Level9
	// are the high compression block compressor's search depths behind them.
	depth := lz4.CompressionLevel(1 << (8 + level))
	return pooledLZ4Block(func() any { return &lz4.CompressorHC{Level: depth} }), nil
}
