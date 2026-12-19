package types

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Large array/object tests

func TestDecodeObjectValue_FieldIDOutOfBounds(t *testing.T) {
	// Object with field_id that exceeds dictionary size
	dictionary := []string{"only_one"}
	metadata := EncodeVariantMetadata(dictionary)
	meta, _ := decodeVariantMetadata(metadata)

	// Manually craft object with field_id=5 (out of bounds)
	data := []byte{
		0x02, // object
		0x01, // num_elements=1
		0x05, // field_id=5 (out of bounds)
		0x00, // offset[0]=0
		0x01, // offset[1]=1
		0x00, // null value
	}

	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for field ID out of bounds")
	}
}

func TestDecodeArrayValue_LargeArray(t *testing.T) {
	// Test decoding a large array (is_large=1)
	// Manually construct a large array header
	meta := &variantMetadata{dictionary: []string{}}

	// Array with is_large (header bit 2): value_metadata = 3 | (0x04 << 2) = 0x13.
	data := []byte{
		0x13,                   // array with is_large=1
		0x02, 0x00, 0x00, 0x00, // num_elements=2 (4 bytes for large)
		0x00, // offset[0]=0
		0x01, // offset[1]=1
		0x02, // offset[2]=2
		0x04, // true
		0x08, // false
	}

	val, err := decodeVariantValue(data, meta)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	arr, ok := val.([]any)
	if !ok {
		t.Fatalf("expected []any, got %T", val)
	}
	if len(arr) != 2 {
		t.Errorf("expected 2 elements, got %d", len(arr))
	}
}

func TestDecodeObjectValue_LargeObject(t *testing.T) {
	// Test decoding a large object (is_large=1)
	dictionary := []string{"a", "b"}
	metadata := EncodeVariantMetadata(dictionary)
	meta, _ := decodeVariantMetadata(metadata)

	// object_header = is_large << 4 | field_id_size_minus_one << 2 | field_offset_size_minus_one,
	// so is_large with one-byte sizes is 0x10 and value_metadata = 2 | (0x10 << 2) = 0x42.
	data := []byte{
		0x42,                   // object with is_large=1
		0x02, 0x00, 0x00, 0x00, // num_elements=2 (4 bytes for large)
		0x00, // field_id[0]=0
		0x01, // field_id[1]=1
		0x00, // offset[0]=0
		0x01, // offset[1]=1
		0x02, // offset[2]=2
		0x04, // true
		0x08, // false
	}

	val, err := decodeVariantValue(data, meta)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	obj, ok := val.(map[string]any)
	if !ok {
		t.Fatalf("expected map[string]any, got %T", val)
	}
	if len(obj) != 2 {
		t.Errorf("expected 2 fields, got %d", len(obj))
	}
}

func TestDecodeObjectValue_TruncatedNumElements(t *testing.T) {
	// Object header but no num_elements
	data := []byte{0x02} // object, but no num_elements
	meta := &variantMetadata{dictionary: []string{}}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for truncated object")
	}
}

func TestDecodeArrayValue_TruncatedNumElements(t *testing.T) {
	// Array header but no num_elements
	data := []byte{0x03} // array, but no num_elements
	meta := &variantMetadata{dictionary: []string{}}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for truncated array")
	}
}

// TestDecodeObjectValue_LargeObjTruncatedNumElements covers the isLarge num_elements bounds check.
// valueHeader bit4=1 -> isLarge; valueMetadata = (0x10<<2)|2 = 0x42.
func TestDecodeObjectValue_LargeObjTruncatedNumElements(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{}}
	// Header claims large object but lacks 4 bytes for num_elements.
	data := []byte{0x42, 0x00, 0x00}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for truncated large object num_elements")
	}
}

// TestDecodeContainer_CountPastInt32 pins that a large container's num_elements above 2^31-1 is rejected, not wrapped negative on 32-bit builds.
func TestDecodeContainer_CountPastInt32(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{"x"}}
	for name, header := range map[string]byte{"object": 0x42, "array": 0x13} {
		t.Run(name, func(t *testing.T) {
			data := []byte{header, 0xf0, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00}
			_, err := decodeVariantValue(data, meta)
			require.ErrorContains(t, err, "num_elements 4294967280 exceeds")
		})
	}
}

// TestDecodeContainer_WidthsPastInt32 checks that 4-byte field IDs and offsets past 2^31-1 fail as
// they do on 64-bit builds instead of wrapping negative on 32-bit ones (hangxie/parquet-go#749).
func TestDecodeContainer_WidthsPastInt32(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{"a", "b"}}
	for name, tc := range map[string]struct {
		data []byte
		want string
	}{
		"object field ID":     {[]byte{0x32, 1, 0xff, 0xff, 0xff, 0xff, 0, 1, 0}, "field ID 4294967295 exceeds dictionary size 2"},
		"object final offset": {[]byte{0x0e, 1, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0}, "object is 4294967306 bytes, value carries 12"},
		"object inner offset": {[]byte{0x0e, 2, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0x80, 2, 0, 0, 0, 0, 0}, "object value offsets overlap at 2147483648"},
		"array final offset":  {[]byte{0x0f, 1, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0}, "array values exceed data"},
		"array inner offset":  {[]byte{0x0f, 2, 0, 0, 0, 0, 0, 0, 0, 0x80, 2, 0, 0, 0, 0, 0}, "array element offsets overlap at 2147483648"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeVariantValue(tc.data, meta)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// nestedVariant wraps a null in depth one-element arrays, or one-field objects using field ID 0.
func nestedVariant(depth int, object bool) []byte {
	header, idBytes := byte(variantBasicTypeArray), 0
	if object {
		header, idBytes = variantBasicTypeObject, 1
	}
	sizes, widths := make([]int, depth+1), make([]int, depth+1)
	sizes[0] = 1
	for k := 1; k <= depth; k++ {
		widths[k] = 1
		for c := sizes[k-1]; c > 0xff; c >>= 8 {
			widths[k]++
		}
		sizes[k] = 2 + idBytes + 2*widths[k] + sizes[k-1]
	}
	out := make([]byte, 0, sizes[depth])
	for k := depth; k >= 1; k-- {
		// Both headers keep the offset width in bits 2-3 of the byte; field IDs stay one byte.
		w := widths[k]
		out = append(out, header|byte(w-1)<<2, 1)
		out = append(out, make([]byte, idBytes+w)...)
		for i, c := 0, sizes[k-1]; i < w; i, c = i+1, c>>8 {
			out = append(out, byte(c))
		}
	}
	return append(out, 0)
}

// TestDecodeContainer_NestingDepth checks that nesting past the limit fails, where 900,000 objects
// used to overflow the stack, which no recover can catch (hangxie/parquet-go#749).
func TestDecodeContainer_NestingDepth(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{"a"}}
	for _, object := range []bool{false, true} {
		for _, depth := range []int{maxVariantDepth, maxVariantDepth + 1, 900_000} {
			t.Run(fmt.Sprintf("object=%v/depth=%d", object, depth), func(t *testing.T) {
				val, err := decodeVariantValue(nestedVariant(depth, object), meta)
				if depth > maxVariantDepth {
					// Bare, as a path would repeat the same level a thousand times.
					require.EqualError(t, err, fmt.Sprintf("decode variant value: VARIANT nests deeper than %d levels", maxVariantDepth))
					return
				}
				require.NoError(t, err)
				for range depth {
					if object {
						val = val.(map[string]any)["a"]
					} else {
						val = val.([]any)[0]
					}
				}
				require.Nil(t, val)
			})
		}
	}
}

// TestDecodeContainer_ErrorPathIsLinear checks that an error under deep nesting names each level
// once, cutting long field names, where rewrapping per level allocated gigabytes.
func TestDecodeContainer_ErrorPathIsLinear(t *testing.T) {
	key := strings.Repeat("k", 10_000)
	data := nestedVariant(maxVariantDepth, true)
	data[len(data)-1] = 0xfc // primitive type 63, which is undefined
	_, err := decodeVariantValue(data, &variantMetadata{dictionary: []string{key}})
	level := fmt.Sprintf("decode object field %q: ", key[:32])
	require.ErrorContains(t, err, "decode variant value: "+strings.Repeat(level, maxVariantDepth)+"unknown")
	require.Less(t, len(err.Error()), 60*maxVariantDepth)
}

// TestDecodeObjectValue_TruncatedFieldIDs covers the field-ID bounds check.
// Non-large object (valueHeader=0), num_elements=1 but only 2 bytes total.
func TestDecodeObjectValue_TruncatedFieldIDs(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{"x"}}
	// header + num_elements=1, but fieldID bytes are missing.
	data := []byte{0x02, 0x01}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for truncated object field IDs")
	}
}

// TestDecodeObjectValue_TruncatedFieldOffsets covers the field-offset bounds check.
// header + num_elements=1 + fieldID=0 but field-offset bytes are missing.
func TestDecodeObjectValue_TruncatedFieldOffsets(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{"x"}}
	data := []byte{0x02, 0x01, 0x00}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for truncated object field offsets")
	}
}

// TestDecodeObjectValue_FieldIDOutOfRange covers the field-ID-exceeds-dictionary check.
// Empty dictionary but fieldID=0 in the data.
func TestDecodeObjectValue_FieldIDOutOfRange(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{}}
	// header + num_elements=1 + fieldID=0 + two fieldOffset bytes (0, 0)
	data := []byte{0x02, 0x01, 0x00, 0x00, 0x00}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for field ID exceeding dictionary size")
	}
}

// TestDecodeArrayValue_LargeArrayTruncatedNumElements covers the large-array num_elements bounds check.
// valueHeader=4 -> elementOffsetSize=1, isLarge=1; valueMetadata=(4<<2)|3=0x13.
func TestDecodeArrayValue_LargeArrayTruncatedNumElements(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{}}
	// Header claims large array but only 2 bytes total (need 5 for large num_elements).
	data := []byte{0x13, 0x00}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for truncated large array num_elements")
	}
}

// TestDecodeArrayValue_TruncatedElementOffsets covers the element-offset bounds check.
// Non-large array (valueHeader=0), num_elements=2 but insufficient bytes for offsets.
func TestDecodeArrayValue_TruncatedElementOffsets(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{}}
	// header(0x03) + num_elements=2, needs 3 offset bytes but none follow.
	data := []byte{0x03, 0x02}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for truncated array element offsets")
	}
}

// TestDecodeObjectValue_FieldDecodeError covers the "decode object field" error path.
// The object header is valid but the embedded value bytes are corrupt (truncated short string).
func TestDecodeObjectValue_FieldDecodeError(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{"x"}}
	// object: 1 field, fieldID=0, offset[0]=0, offset[1]=1; value is 0x05 (short string len=1, no data)
	data := []byte{0x02, 0x01, 0x00, 0x00, 0x01, 0x05}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for corrupt object field value")
	}
}

// TestDecodeArrayValue_ElementDecodeError covers the "decode array element" error path.
// The array header is valid but the embedded value bytes are corrupt (truncated short string).
func TestDecodeArrayValue_ElementDecodeError(t *testing.T) {
	meta := &variantMetadata{dictionary: []string{}}
	// array: 1 element, offset[0]=0, offset[1]=1; value is 0x05 (short string len=1, no data)
	data := []byte{0x03, 0x01, 0x00, 0x01, 0x05}
	_, err := decodeVariantValue(data, meta)
	if err == nil {
		t.Error("expected error for corrupt array element value")
	}
}

func TestDecodeObjectValue_SizeBits(t *testing.T) {
	// object_header = is_large << 4 | field_id_size_minus_one << 2 | field_offset_size_minus_one.
	// Both vectors hold {"a": int8(7), "b": int8(8)} with unequal widths.
	wide := []byte{ // one-byte field IDs, two-byte offsets
		0x06,       // object, object_header=0x01
		0x02,       // num_elements=2
		0x00, 0x01, // field IDs
		0x00, 0x00, 0x02, 0x00, 0x04, 0x00, // offsets 0, 2, 4
		0x0C, 0x07, 0x0C, 0x08, // int8(7), int8(8)
	}
	narrow := []byte{ // two-byte field IDs, one-byte offsets
		0x12,                   // object, object_header=0x04
		0x02,                   // num_elements=2
		0x00, 0x00, 0x01, 0x00, // field IDs
		0x00, 0x02, 0x04, // offsets 0, 2, 4
		0x0C, 0x07, 0x0C, 0x08, // int8(7), int8(8)
	}
	// Releases up to v3.8.3 wrote the two widths in the opposite bit positions,
	// so the same bodies carry the other header byte.
	legacyWide := append([]byte{0x12}, wide[1:]...)
	legacyNarrow := append([]byte{0x06}, narrow[1:]...)

	meta := &variantMetadata{dictionary: []string{"a", "b"}}
	testCases := []struct {
		name string
		data []byte
	}{
		{"two byte offsets", wide},
		{"two byte field IDs", narrow},
		{"legacy two byte offsets", legacyWide},
		{"legacy two byte field IDs", legacyNarrow},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			val, err := decodeVariantValue(tc.data, meta)
			require.NoError(t, err)
			require.Equal(t, map[string]any{"a": int8(7), "b": int8(8)}, val)
		})
	}
}

func TestDecodeObjectValue_LegacyShortParse(t *testing.T) {
	// The spec widths read this object as a one-byte empty string and stop after seven of
	// its 264 bytes, so the older layout cannot be reached by waiting for an error.
	value := EncodeVariantString(strings.Repeat("x", 252))
	legacy := EncodeVariantObject([]uint32{0}, [][]byte{value})
	legacy[0] = 0x12 // the widths as releases up to v3.8.3 wrote them

	val, err := decodeVariantValue(legacy, &variantMetadata{dictionary: []string{"a"}})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"a": strings.Repeat("x", 252)}, val)
}
