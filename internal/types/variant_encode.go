package types

import (
	"encoding/binary"
	"math"
	"slices"
)

// EncodeVariantMetadata encodes variant metadata for the dictionary in the given order, setting
// the sorted_strings flag, which speeds up lookups, when it is already sorted and unique.
func EncodeVariantMetadata(dictionary []string) []byte {
	if len(dictionary) == 0 {
		// Empty dictionary: header (version=1, offset_size=1) + dict_size(0) + one offset(0)
		return []byte{0x01, 0x00, 0x00}
	}

	totalLen := 0
	for _, s := range dictionary {
		totalLen += len(s)
	}

	// offset_size bytes hold dictionary_size as well as every offset.
	widest := max(len(dictionary), totalLen)
	offsetSize := 1
	if widest > 255 {
		offsetSize = 2
	}
	if widest > 65535 {
		offsetSize = 4
	}

	// header = version | sorted_strings << 4 | offset_size_minus_one << 6
	header := byte(0x01 | ((offsetSize - 1) << 6))
	if sortedAndUnique(dictionary) {
		header |= 0x10
	}

	// Build metadata
	result := []byte{header}

	// Dictionary size
	result = appendLittleEndianUint(result, uint64(len(dictionary)), offsetSize)

	// Offsets
	offset := uint64(0)
	for _, s := range dictionary {
		result = appendLittleEndianUint(result, offset, offsetSize)
		offset += uint64(len(s))
	}
	result = appendLittleEndianUint(result, offset, offsetSize) // Final offset

	// Dictionary strings
	for _, s := range dictionary {
		result = append(result, []byte(s)...)
	}

	return result
}

// sortedAndUnique reports whether the strings strictly increase in byte order.
func sortedAndUnique(dictionary []string) bool {
	for i := 1; i < len(dictionary); i++ {
		if dictionary[i-1] >= dictionary[i] {
			return false
		}
	}
	return true
}

// appendLittleEndianUint appends an unsigned integer in little-endian order
func appendLittleEndianUint(buf []byte, val uint64, size int) []byte {
	for i := range size {
		buf = append(buf, byte(val>>(8*i)))
	}
	return buf
}

// EncodeVariantMetadataSorted sorts the field names, dropping duplicates, and returns the encoded
// metadata and each name's field ID; sorted metadata is canonical and fastest to look up.
func EncodeVariantMetadataSorted(fieldNames []string) ([]byte, map[string]uint32) {
	if len(fieldNames) == 0 {
		return []byte{0x01, 0x00, 0x00}, map[string]uint32{}
	}

	sorted := slices.Clone(fieldNames)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)

	// Build field ID map
	fieldIDs := make(map[string]uint32, len(sorted))
	for i, name := range sorted {
		fieldIDs[name] = uint32(i)
	}

	// Encode with sorted dictionary
	metadata := EncodeVariantMetadata(sorted)

	return metadata, fieldIDs
}

// EncodeVariantNull returns a variant-encoded null value
func EncodeVariantNull() []byte {
	return []byte{0x00} // basic_type=0 (primitive), primitive_type=0 (null)
}

// EncodeVariantBool returns a variant-encoded boolean value
func EncodeVariantBool(b bool) []byte {
	if b {
		return []byte{0x04} // basic_type=0, primitive_type=1 (true)
	}
	return []byte{0x08} // basic_type=0, primitive_type=2 (false)
}

// EncodeVariantInt32 returns a variant-encoded int32 value
func EncodeVariantInt32(v int32) []byte {
	buf := make([]byte, 5)
	buf[0] = 0x14 // basic_type=0, primitive_type=5 (int32)
	binary.LittleEndian.PutUint32(buf[1:], uint32(v))
	return buf
}

// EncodeVariantInt64 returns a variant-encoded int64 value
func EncodeVariantInt64(v int64) []byte {
	buf := make([]byte, 9)
	buf[0] = 0x18 // basic_type=0, primitive_type=6 (int64)
	binary.LittleEndian.PutUint64(buf[1:], uint64(v))
	return buf
}

// EncodeVariantDouble returns a variant-encoded double value
func EncodeVariantDouble(v float64) []byte {
	buf := make([]byte, 9)
	buf[0] = 0x1C // basic_type=0, primitive_type=7 (double)
	binary.LittleEndian.PutUint64(buf[1:], math.Float64bits(v))
	return buf
}

// EncodeVariantString returns a variant-encoded string value
func EncodeVariantString(s string) []byte {
	if len(s) < 64 {
		// Short string: basic_type=1, length in value_header
		buf := make([]byte, 1+len(s))
		buf[0] = byte(0x01 | (len(s) << 2)) // basic_type=1, length in upper 6 bits
		copy(buf[1:], s)
		return buf
	}
	// Long string: basic_type=0, primitive_type=16
	buf := make([]byte, 5+len(s))
	buf[0] = 0x40 // basic_type=0, primitive_type=16 (string)
	binary.LittleEndian.PutUint32(buf[1:], uint32(len(s)))
	copy(buf[5:], s)
	return buf
}

// EncodeVariantObject encodes an object from metadata dictionary indexes and the
// already-encoded values of those fields.
func EncodeVariantObject(fieldIDs []uint32, values [][]byte) []byte {
	if len(fieldIDs) != len(values) {
		return nil
	}

	numElements := len(fieldIDs)
	if numElements == 0 {
		return []byte{0x02, 0x00, 0x00} // Empty object with zero final offset
	}

	// Calculate total value size for offset sizing
	totalValueSize := 0
	for _, v := range values {
		totalValueSize += len(v)
	}

	// Determine field ID size and offset size
	var maxFieldID uint32
	for _, id := range fieldIDs {
		if id > maxFieldID {
			maxFieldID = id
		}
	}

	fieldIDSize := 1
	if maxFieldID > 255 {
		fieldIDSize = 2
	}
	if maxFieldID > 65535 {
		fieldIDSize = 4
	}

	offsetSize := 1
	if totalValueSize > 255 {
		offsetSize = 2
	}
	if totalValueSize > 65535 {
		offsetSize = 4
	}

	isLarge := numElements > 255

	// object_header = is_large << 4 | field_id_size_minus_one << 2 | field_offset_size_minus_one
	valueHeader := byte((offsetSize - 1) | ((fieldIDSize - 1) << 2))
	if isLarge {
		valueHeader |= 0x10
	}

	// value_metadata: basic_type=2 (object) | value_header
	buf := []byte{byte(0x02 | (valueHeader << 2))}

	// num_elements
	if isLarge {
		tmp := make([]byte, 4)
		binary.LittleEndian.PutUint32(tmp, uint32(numElements))
		buf = append(buf, tmp...)
	} else {
		buf = append(buf, byte(numElements))
	}

	// Field IDs
	for _, id := range fieldIDs {
		buf = appendLittleEndianUint(buf, uint64(id), fieldIDSize)
	}

	// Field offsets
	offset := 0
	for _, v := range values {
		buf = appendLittleEndianUint(buf, uint64(offset), offsetSize)
		offset += len(v)
	}
	buf = appendLittleEndianUint(buf, uint64(offset), offsetSize)

	// Values
	for _, v := range values {
		buf = append(buf, v...)
	}

	return buf
}

// EncodeVariantArray returns a variant-encoded array value.
// Each element should already be variant-encoded.
func EncodeVariantArray(elements [][]byte) []byte {
	numElements := len(elements)
	if numElements == 0 {
		return []byte{0x03, 0x00, 0x00} // Empty array with zero final offset
	}

	// Calculate total element size
	totalSize := 0
	for _, e := range elements {
		totalSize += len(e)
	}

	offsetSize := 1
	if totalSize > 255 {
		offsetSize = 2
	}
	if totalSize > 65535 {
		offsetSize = 4
	}

	isLarge := numElements > 255

	// array_header = is_large << 2 | element_offset_size_minus_one
	valueHeader := byte(offsetSize - 1)
	if isLarge {
		valueHeader |= 0x04
	}

	// value_metadata: basic_type=3 (array) | value_header
	buf := []byte{byte(0x03 | (valueHeader << 2))}

	// num_elements
	if isLarge {
		tmp := make([]byte, 4)
		binary.LittleEndian.PutUint32(tmp, uint32(numElements))
		buf = append(buf, tmp...)
	} else {
		buf = append(buf, byte(numElements))
	}

	// Element offsets
	offset := 0
	for _, e := range elements {
		buf = appendLittleEndianUint(buf, uint64(offset), offsetSize)
		offset += len(e)
	}
	buf = appendLittleEndianUint(buf, uint64(offset), offsetSize)

	// Elements
	for _, e := range elements {
		buf = append(buf, e...)
	}

	return buf
}

// EncodeVariantFloat returns a variant-encoded float32 value
func EncodeVariantFloat(v float32) []byte {
	buf := make([]byte, 5)
	buf[0] = 0x38 // basic_type=0, primitive_type=14 (float)
	binary.LittleEndian.PutUint32(buf[1:], math.Float32bits(v))
	return buf
}

// EncodeVariantInt8 returns a variant-encoded int8 value
func EncodeVariantInt8(v int8) []byte {
	return []byte{0x0C, byte(v)} // basic_type=0, primitive_type=3 (int8)
}

// EncodeVariantInt16 returns a variant-encoded int16 value
func EncodeVariantInt16(v int16) []byte {
	buf := make([]byte, 3)
	buf[0] = 0x10 // basic_type=0, primitive_type=4 (int16)
	binary.LittleEndian.PutUint16(buf[1:], uint16(v))
	return buf
}
