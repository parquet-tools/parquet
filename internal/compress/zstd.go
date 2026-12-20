//go:build !no_zstd
// +build !no_zstd

package compress

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/klauspost/compress/zstd"

	"github.com/parquet-tools/parquet/format"
)

func init() {
	enc, _ := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	defaultCodecs[format.CompressionCodec_ZSTD] = &codec{
		compress: func(buf []byte) ([]byte, error) {
			return enc.EncodeAll(buf, nil), nil
		},
		uncompress: zstdUncompress,
	}
	codecFactories[format.CompressionCodec_ZSTD] = newZSTDCompressor
}

var (
	zstdBounded, _   = zstd.NewReader(nil, zstd.WithDecodeAllCapLimit(true))
	zstdUnlimited, _ = zstd.NewReader(nil)
)

func zstdUncompress(buf []byte, maxSize int64) ([]byte, error) {
	if maxSize < 0 {
		out, err := zstdUnlimited.DecodeAll(buf, nil)
		if err != nil {
			return nil, fmt.Errorf("zstd decode: %w", err)
		}
		return out, nil
	}

	// Each encoded block needs at least four bytes to produce up to 128 KiB.
	const maxExpansion = (128 << 10) / 4
	limit := min(maxSize, int64(math.MaxInt))
	if int64(len(buf)) <= math.MaxInt64/maxExpansion {
		limit = min(limit, int64(len(buf))*maxExpansion)
	}
	h, ok, err := zstdFirstFrame(buf)
	if err != nil {
		return nil, fmt.Errorf("zstd decode: %w", err)
	}
	if !ok {
		// DecodeAll returns empty input, or input of only skippable frames, as no output.
		return []byte{}, nil
	}
	if h.HasFCS && h.FrameContentSize > uint64(maxSize) {
		return nil, &outputSizeError{fmt.Sprintf("zstd frame content size %d", h.FrameContentSize), maxSize}
	}
	out, err := zstdBounded.DecodeAll(buf, make([]byte, 0, limit))
	if err == nil {
		return out, nil
	}
	if limit == maxSize {
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
			return nil, &outputSizeError{"zstd output", limit}
		}
		// Sequence decoding can report a short destination as an oversized block.
		if strings.HasPrefix(err.Error(), "output bigger than max block size (") {
			return nil, &outputSizeError{"invalid zstd block or decompression output", limit}
		}
	}
	return nil, fmt.Errorf("zstd decode: %w", err)
}

// zstdFirstFrame decodes the first header after any skippable frames, reporting false if none follows.
func zstdFirstFrame(buf []byte) (zstd.Header, bool, error) {
	// Headers are checked before the output buffer is allocated, so bytes that are not zstd cost nothing.
	for len(buf) > 0 {
		var h zstd.Header
		rest, err := h.DecodeAndStrip(buf)
		if err != nil {
			return h, false, err
		}
		if !h.Skippable {
			return h, true, nil
		}
		if uint64(h.SkippableSize) > uint64(len(rest)) {
			return h, false, fmt.Errorf("skippable frame of %d bytes exceeds the %d that remain", h.SkippableSize, len(rest))
		}
		buf = rest[h.SkippableSize:]
	}
	return zstd.Header{}, false, nil
}

func newZSTDCompressor(level *int) (*codec, error) {
	opts := []zstd.EOption{
		zstd.WithZeroFrames(true),
	}
	if level != nil {
		opts = append(opts, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(*level)))
	}
	enc, err := zstd.NewWriter(nil, opts...)
	if err != nil {
		return nil, fmt.Errorf("create zstd encoder: %w", err)
	}
	return &codec{
		compress: func(buf []byte) ([]byte, error) {
			return enc.EncodeAll(buf, nil), nil
		},
		uncompress: zstdUncompress,
	}, nil
}
