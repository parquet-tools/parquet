//go:build !no_lz4 || !no_lz4raw

package compress

// lz4MaxExpansion bounds how far a raw LZ4 block can expand: a match-length byte adds at most 255.
const lz4MaxExpansion = 255
