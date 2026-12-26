package reader

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestDecodeDictionaryPage(t *testing.T) {
	t.Run("decode BYTE_ARRAY dictionary", func(t *testing.T) {
		// Create dictionary values: ["apple", "banana", "cherry"]
		dictValues := []string{"apple", "banana", "cherry"}
		var dictData bytes.Buffer

		// Encode as PLAIN BYTE_ARRAY
		for _, val := range dictValues {
			// Write length prefix (4 bytes)
			length := int32(len(val))
			dictData.WriteByte(byte(length))
			dictData.WriteByte(byte(length >> 8))
			dictData.WriteByte(byte(length >> 16))
			dictData.WriteByte(byte(length >> 24))
			// Write string data
			dictData.WriteString(val)
		}

		// Create page header
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = int32(len(dictValues))
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		// Decode
		values, err := decodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_BYTE_ARRAY, 0)
		require.NoError(t, err)
		require.Len(t, values, 3)

		// Verify values
		require.Equal(t, "apple", values[0])
		require.Equal(t, "banana", values[1])
		require.Equal(t, "cherry", values[2])
	})

	t.Run("decode INT32 dictionary", func(t *testing.T) {
		// Create dictionary values: [100, 200, 300]
		dictValues := []int32{100, 200, 300}
		var dictData bytes.Buffer

		// Encode as PLAIN INT32 (little-endian)
		for _, val := range dictValues {
			dictData.WriteByte(byte(val))
			dictData.WriteByte(byte(val >> 8))
			dictData.WriteByte(byte(val >> 16))
			dictData.WriteByte(byte(val >> 24))
		}

		// Create page header
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = int32(len(dictValues))
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		// Decode
		values, err := decodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_INT32, 0)
		require.NoError(t, err)
		require.Len(t, values, 3)

		// Verify values
		require.Equal(t, int32(100), values[0])
		require.Equal(t, int32(200), values[1])
		require.Equal(t, int32(300), values[2])
	})

	t.Run("decode INT64 dictionary", func(t *testing.T) {
		// Create dictionary values: [1000, 2000, 3000]
		dictValues := []int64{1000, 2000, 3000}
		var dictData bytes.Buffer

		// Encode as PLAIN INT64 (little-endian)
		for _, val := range dictValues {
			dictData.WriteByte(byte(val))
			dictData.WriteByte(byte(val >> 8))
			dictData.WriteByte(byte(val >> 16))
			dictData.WriteByte(byte(val >> 24))
			dictData.WriteByte(byte(val >> 32))
			dictData.WriteByte(byte(val >> 40))
			dictData.WriteByte(byte(val >> 48))
			dictData.WriteByte(byte(val >> 56))
		}

		// Create page header
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = int32(len(dictValues))
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		// Decode
		values, err := decodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_INT64, 0)
		require.NoError(t, err)
		require.Len(t, values, 3)

		// Verify values
		require.Equal(t, int64(1000), values[0])
		require.Equal(t, int64(2000), values[1])
		require.Equal(t, int64(3000), values[2])
	})

	t.Run("error - missing dictionary page header", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		// DictionaryPageHeader is nil

		_, err := decodeDictionaryPage([]byte{}, pageHeader, format.Type_BYTE_ARRAY, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing dictionary page header")
	})

	t.Run("error - unsupported encoding", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 3
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_RLE // Unsupported for dictionary

		_, err := decodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT32, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported encoding for dictionary")
	})

	t.Run("error - invalid data", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 10 // Expect 10 values
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		// Provide insufficient data
		_, err := decodeDictionaryPage([]byte{1, 2}, pageHeader, format.Type_INT64, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode dictionary values")
	})

	// hangxie/parquet-go#769: a declared count is checked against the data before any allocation.
	t.Run("error - count past the data", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = math.MaxInt32
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		_, err := decodeDictionaryPage([]byte{1, 2, 3, 4}, pageHeader, format.Type_INT32, 0)
		require.ErrorContains(t, err, "dictionary values need at least 8589934588 bytes but 4 remain")
	})

	t.Run("PLAIN_DICTIONARY encoding", func(t *testing.T) {
		// PLAIN_DICTIONARY should also be accepted
		dictValues := []int32{42}
		var dictData bytes.Buffer

		// Encode as PLAIN INT32
		for _, val := range dictValues {
			dictData.WriteByte(byte(val))
			dictData.WriteByte(byte(val >> 8))
			dictData.WriteByte(byte(val >> 16))
			dictData.WriteByte(byte(val >> 24))
		}

		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 1
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN_DICTIONARY

		values, err := decodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_INT32, 0)
		require.NoError(t, err)
		require.Len(t, values, 1)
		require.Equal(t, int32(42), values[0])
	})

	t.Run("empty dictionary", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 0
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		values, err := decodeDictionaryPage([]byte{}, pageHeader, format.Type_INT32, 0)
		require.NoError(t, err)
		require.Empty(t, values)
	})
}

func TestDecodeDictionaryPage_NegativeCases(t *testing.T) {
	t.Run("nil page header", func(t *testing.T) {
		// This would panic in real code, but testing the validation
		pageHeader := format.NewPageHeader()
		// DictionaryPageHeader is nil by default

		_, err := decodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT32, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing dictionary page header")
	})

	t.Run("unsupported encoding - RLE", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 5
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_RLE

		_, err := decodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT32, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported encoding for dictionary")
	})

	t.Run("unsupported encoding - DELTA_BINARY_PACKED", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 5
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_DELTA_BINARY_PACKED

		_, err := decodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT64, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported encoding for dictionary")
	})

	t.Run("corrupt data - truncated", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 100 // Expect 100 values
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		// Provide only 2 bytes of data (not enough for 100 INT32 values)
		_, err := decodeDictionaryPage([]byte{1, 2}, pageHeader, format.Type_INT32, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode dictionary values")
	})

	t.Run("corrupt data - invalid BYTE_ARRAY length", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 1
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		// Create invalid BYTE_ARRAY data with huge length prefix but no actual data
		var data bytes.Buffer
		length := int32(999999) // Claim 999999 bytes
		data.WriteByte(byte(length))
		data.WriteByte(byte(length >> 8))
		data.WriteByte(byte(length >> 16))
		data.WriteByte(byte(length >> 24))
		// No actual string data follows

		_, err := decodeDictionaryPage(data.Bytes(), pageHeader, format.Type_BYTE_ARRAY, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode dictionary values")
	})
}

func TestCRCValidation_ValidFile(t *testing.T) {
	testCases := map[string]struct {
		mode CRCMode
	}{
		"ignore": {CRCIgnore},
		"auto":   {CRCAuto},
		"strict": {CRCStrict},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := OpenFile(context.Background(), validCRCFile, nil,
				WithNP(1), WithCRCMode(tc.mode))
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()

			values, _, _, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), pr.GetNumRows())
			require.NoError(t, err)
			require.NotEmpty(t, values)
		})
	}
}

func TestCRCValidation_CorruptFile(t *testing.T) {
	testCases := map[string]struct {
		mode   CRCMode
		errMsg string
	}{
		"ignore": {CRCIgnore, ""},
		"auto":   {CRCAuto, "CRC mismatch"},
		"strict": {CRCStrict, "CRC mismatch"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := OpenFile(context.Background(), corruptCRCFile, nil,
				WithNP(1), WithCRCMode(tc.mode))
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()

			_, _, _, err = pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), pr.GetNumRows())
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errMsg)
			}
		})
	}
}

func TestFixedWidthDictionary(t *testing.T) {
	header := &format.PageHeader{DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: 2, Encoding: format.Encoding_PLAIN}}
	values, err := decodeDictionaryPage([]byte("abcdef"), header, format.Type_FIXED_LEN_BYTE_ARRAY, 0)
	require.NoError(t, err)
	require.Equal(t, []any{"abc", "def"}, values)
	_, err = decodeDictionaryPage([]byte("abcdef"), header, format.Type_FIXED_LEN_BYTE_ARRAY, 2)
	require.ErrorContains(t, err, "fixed-width dictionary")
	_, err = decodeDictionaryPage([]byte("abcde"), header, format.Type_FIXED_LEN_BYTE_ARRAY, 0)
	require.ErrorContains(t, err, "fixed-width dictionary")

	header.DictionaryPageHeader.NumValues = 0
	values, err = decodeDictionaryPage(nil, header, format.Type_FIXED_LEN_BYTE_ARRAY, 0)
	require.NoError(t, err)
	require.Empty(t, values)
	_, err = decodeDictionaryPage([]byte("abc"), header, format.Type_FIXED_LEN_BYTE_ARRAY, 0)
	require.ErrorContains(t, err, "fixed-width dictionary")
}
