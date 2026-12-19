package types

import (
	"fmt"
	"math/big"
)

// Variant is an encoded Parquet VARIANT: the metadata and value binaries of its group.
// Writers store it unshredded; readers also rebuild shredded values from typed_value.
type Variant struct {
	Metadata []byte
	Value    []byte
}

func (v Variant) isContainer() bool {
	return len(v.Value) > 0 && v.Value[0]&3 >= variantBasicTypeObject
}

// Variant basic types (2-bit values in value_metadata)
// Defined in: https://github.com/apache/parquet-format/blob/master/VariantEncoding.md
const (
	variantBasicTypePrimitive   = 0
	variantBasicTypeShortString = 1
	variantBasicTypeObject      = 2
	variantBasicTypeArray       = 3
)

// Variant primitive type IDs (6-bit values in value_header for basic_type=0)
// Defined in: https://github.com/apache/parquet-format/blob/master/VariantEncoding.md
const (
	variantPrimitiveNull              = 0
	variantPrimitiveTrue              = 1
	variantPrimitiveFalse             = 2
	variantPrimitiveInt8              = 3
	variantPrimitiveInt16             = 4
	variantPrimitiveInt32             = 5
	variantPrimitiveInt64             = 6
	variantPrimitiveDouble            = 7
	variantPrimitiveDecimal4          = 8
	variantPrimitiveDecimal8          = 9
	variantPrimitiveDecimal16         = 10
	variantPrimitiveDate              = 11
	variantPrimitiveTimestampMicro    = 12 // UTC timestamp in microseconds
	variantPrimitiveTimestampNTZMicro = 13 // Local timestamp in microseconds (no timezone)
	variantPrimitiveFloat             = 14
	variantPrimitiveBinary            = 15
	variantPrimitiveString            = 16
	variantPrimitiveTimeNTZ           = 17 // Local time in microseconds (no timezone)
	variantPrimitiveTimestampNano     = 18 // UTC timestamp in nanoseconds
	variantPrimitiveTimestampNTZNano  = 19 // Local timestamp in nanoseconds (no timezone)
	variantPrimitiveUUID              = 20
)

// variantMetadata holds the decoded dictionary from variant metadata
type variantMetadata struct {
	dictionary []string
	sorted     bool
}

// decodeVariantMetadata decodes variant metadata. The spec allows unsorted dictionaries,
// so the sorted flag is recorded but not enforced, picking binary or linear lookup.
func decodeVariantMetadata(data []byte) (*variantMetadata, error) {
	if len(data) == 0 {
		return &variantMetadata{dictionary: []string{}}, nil
	}

	// header = version | sorted_strings << 4 | offset_size_minus_one << 6. Bit 5 is reserved
	// and ignored here, as the format requires of a reader.
	header := data[0]
	version := header & 0x0F
	if version != 1 {
		return nil, fmt.Errorf("unsupported variant metadata version: %d", version)
	}

	meta, err := decodeVariantDictionary(data, int((header>>6)&0x03)+1)
	if err == nil {
		return meta, nil
	}
	// Releases up to v3.8.3 wrote the width in bits 5-6; where those imply another width, try it
	// only once the conforming widths fail, so no conforming value depends on the reserved bit.
	if legacy := int((header>>5)&0x03) + 1; legacy != int((header>>6)&0x03)+1 {
		if legacyMeta, legacyErr := decodeVariantDictionary(data, legacy); legacyErr == nil {
			return legacyMeta, nil
		}
	}
	return nil, err
}

// decodeVariantDictionary reads a metadata dictionary written with the given offset width.
func decodeVariantDictionary(data []byte, offsetSize int) (*variantMetadata, error) {
	sortedStrings := (data[0]>>4)&1 == 1
	pos := 1

	// Read dictionary_size
	if pos+offsetSize > len(data) {
		return nil, fmt.Errorf("variant metadata too short for dictionary size")
	}
	dictSize := readLittleEndianUint(data[pos:pos+offsetSize], offsetSize)
	pos += offsetSize

	// Read offsets (dictSize + 1 offsets), bounding the count before a 32-bit int could wrap it.
	if dictSize+1 > uint64(len(data)-pos)/uint64(offsetSize) {
		return nil, fmt.Errorf("variant metadata too short for offsets")
	}
	numOffsets := int(dictSize) + 1

	offsets := make([]uint64, numOffsets)
	for i := range numOffsets {
		offsets[i] = readLittleEndianUint(data[pos:pos+offsetSize], offsetSize)
		pos += offsetSize
	}

	// The dictionary is the last thing in metadata, so a reading that does not end where the
	// metadata does is reading it with the wrong widths.
	if uint64(pos)+offsets[numOffsets-1] != uint64(len(data)) {
		return nil, fmt.Errorf("variant metadata dictionary ends at %d, value carries %d bytes", uint64(pos)+offsets[numOffsets-1], len(data))
	}

	// Read dictionary strings
	dictionary := make([]string, dictSize)
	for i := range int(dictSize) {
		start, end := offsets[i], offsets[i+1]
		if start > end || uint64(pos)+end > uint64(len(data)) {
			return nil, fmt.Errorf("variant metadata string offset out of bounds")
		}
		dictionary[i] = string(data[pos+int(start) : pos+int(end)])
	}

	return &variantMetadata{
		dictionary: dictionary,
		sorted:     sortedStrings,
	}, nil
}

// readLittleEndianUint reads an unsigned integer of the specified size in little-endian order
func readLittleEndianUint(data []byte, size int) uint64 {
	var result uint64
	for i := range size {
		result |= uint64(data[i]) << (8 * i)
	}
	return result
}

// readLittleEndianInt128 reads a 128-bit signed integer in little-endian order
func readLittleEndianInt128(data []byte) *big.Int {
	// Read as little-endian: reverse bytes to get big-endian for big.Int
	reversed := make([]byte, 16)
	for i := 0; i < 16; i++ {
		reversed[15-i] = data[i]
	}
	// big.Int.SetBytes interprets as unsigned, so handle sign separately
	result := new(big.Int).SetBytes(reversed)
	// Check if negative (high bit set)
	if reversed[0]&0x80 != 0 {
		// Two's complement: subtract 2^128
		twoTo128 := new(big.Int).Lsh(big.NewInt(1), 128)
		result.Sub(result, twoTo128)
	}
	return result
}
