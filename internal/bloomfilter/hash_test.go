package bloomfilter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestHashValue(t *testing.T) {
	testCases := map[string]struct {
		value  any
		pType  format.Type
		errMsg string
	}{
		"int32":                {int32(42), format.Type_INT32, ""},
		"int64":                {int64(42), format.Type_INT64, ""},
		"float32":              {float32(3.14), format.Type_FLOAT, ""},
		"float64":              {float64(3.14), format.Type_DOUBLE, ""},
		"bool-true":            {true, format.Type_BOOLEAN, ""},
		"bool-false":           {false, format.Type_BOOLEAN, ""},
		"byte-array":           {"hello", format.Type_BYTE_ARRAY, ""},
		"byte-array-empty":     {"", format.Type_BYTE_ARRAY, ""},
		"fixed-len-byte-array": {"abcdefgh", format.Type_FIXED_LEN_BYTE_ARRAY, ""},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			hash, err := HashValue(tc.value, tc.pType)
			if tc.errMsg == "" {
				require.NoError(t, err)
				require.NotEqual(t, uint64(0), hash)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestHashValueEncodingError(t *testing.T) {
	// Passing a string value with INT32 type causes WritePlain to fail
	_, err := HashValue("not-an-int", format.Type_INT32)
	require.Error(t, err)
	require.Contains(t, err.Error(), "encode value for bloom filter hash")
}

func TestHashValueDeterministic(t *testing.T) {
	// Same value should always produce the same hash
	h1, err := HashValue(int64(12345), format.Type_INT64)
	require.NoError(t, err)
	h2, err := HashValue(int64(12345), format.Type_INT64)
	require.NoError(t, err)
	require.Equal(t, h1, h2)
}

func TestHashValueDifferentValues(t *testing.T) {
	// Different values should (very likely) produce different hashes
	h1, err := HashValue(int64(1), format.Type_INT64)
	require.NoError(t, err)
	h2, err := HashValue(int64(2), format.Type_INT64)
	require.NoError(t, err)
	require.NotEqual(t, h1, h2)
}

func TestHashValueByteArrayStripsPrefix(t *testing.T) {
	// BYTE_ARRAY should hash raw bytes, not the length-prefixed encoding
	// Two identical strings should produce the same hash
	h1, err := HashValue("test", format.Type_BYTE_ARRAY)
	require.NoError(t, err)
	h2, err := HashValue("test", format.Type_BYTE_ARRAY)
	require.NoError(t, err)
	require.Equal(t, h1, h2)

	// BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY for the same string should produce the same hash
	// (since we strip the 4-byte prefix for BYTE_ARRAY)
	h3, err := HashValue("test", format.Type_FIXED_LEN_BYTE_ARRAY)
	require.NoError(t, err)
	require.Equal(t, h1, h3)
}

func TestHashValueByteSlice(t *testing.T) {
	for _, pType := range []format.Type{format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_INT96} {
		t.Run(pType.String(), func(t *testing.T) {
			raw := "abcdefghijkl"
			want, err := HashValue(raw, pType)
			require.NoError(t, err)
			got, err := HashValue([]byte(raw), pType)
			require.NoError(t, err)
			require.Equal(t, want, got)

			_, err = HashValue(int32(1), pType)
			require.ErrorContains(t, err, "encode value for bloom filter hash")
		})
	}
}

func TestHashValueInt96Width(t *testing.T) {
	for _, v := range []any{"abcdefghijk", []byte("abcdefghijklm")} {
		_, err := HashValue(v, format.Type_INT96)
		require.ErrorContains(t, err, "is not 12 bytes")
	}
}

func TestHashValueRoundTrip(t *testing.T) {
	// Test that hashed values can be found in a bloom filter
	f := New(1024)

	values := []struct {
		val   any
		pType format.Type
	}{
		{int32(42), format.Type_INT32},
		{int64(12345), format.Type_INT64},
		{float32(3.14), format.Type_FLOAT},
		{float64(2.718), format.Type_DOUBLE},
		{"hello world", format.Type_BYTE_ARRAY},
		{true, format.Type_BOOLEAN},
	}

	// Insert all values
	for _, v := range values {
		h, err := HashValue(v.val, v.pType)
		require.NoError(t, err)
		f.Insert(h)
	}

	// Check all values
	for _, v := range values {
		h, err := HashValue(v.val, v.pType)
		require.NoError(t, err)
		require.True(t, f.Check(h))
	}
}
