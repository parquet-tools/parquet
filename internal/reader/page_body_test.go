package reader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/writer"
)

func TestReadPageData(t *testing.T) {
	testFile := getTestParquetFile(t)
	pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	require.NotEmpty(t, pr.Footer.RowGroups)
	require.NotEmpty(t, pr.Footer.RowGroups[0].Columns)

	// Get headers via public API
	headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
	require.NoError(t, err)
	require.NotEmpty(t, headers)

	col := pr.Footer.RowGroups[0].Columns[0]

	// Read data from the first page
	firstPage := headers[0]

	// For testing, we'll create a minimal page header
	pageHeader := format.NewPageHeader()
	pageHeader.Type = firstPage.PageType
	pageHeader.CompressedPageSize = firstPage.CompressedSize
	pageHeader.UncompressedPageSize = firstPage.UncompressedSize

	pageData, err := ReadPageData(io.NewSectionReader(pr.r, 0, pr.fileSize), firstPage.Offset, pageHeader, col.MetaData.Codec, nil)
	require.NoError(t, err)
	require.NotEmpty(t, pageData)
	require.Equal(t, firstPage.UncompressedSize, int32(len(pageData)))
}

func TestReadPageData_V2(t *testing.T) {
	// Use an optional field so V2 pages have non-zero definition level bytes
	type Record struct {
		Name *string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	}

	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(
		context.Background(), &buf, new(Record),
		writer.WithNP(1),
		writer.WithDataPageVersion(2),
		writer.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	require.NoError(t, err)

	for i := range 100 {
		s := fmt.Sprintf("name_%d", i)
		require.NoError(t, pw.Write(context.Background(), Record{Name: &s}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))

	// Read back and verify ReadPageData handles V2 pages with level data
	data := buf.Bytes()
	pf := bytes.NewReader(data)
	pr, err := NewParquetReader(context.Background(), pf, pf.Size(), new(Record), WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
	require.NoError(t, err)
	require.NotEmpty(t, headers)

	col := pr.Footer.RowGroups[0].Columns[0]

	// Verify we actually have V2 pages with non-zero level bytes
	hasV2WithLevels := false
	for _, h := range headers {
		if h.PageType == format.PageType_DATA_PAGE_V2 && h.DefLevelBytes > 0 {
			hasV2WithLevels = true
		}
	}
	require.True(t, hasV2WithLevels, "test must produce V2 pages with non-zero definition level bytes")

	for _, h := range headers {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = h.PageType
		pageHeader.CompressedPageSize = h.CompressedSize
		pageHeader.UncompressedPageSize = h.UncompressedSize
		if h.PageType == format.PageType_DATA_PAGE_V2 {
			pageHeader.DataPageHeaderV2 = &format.DataPageHeaderV2{
				NumValues:                  h.NumValues,
				NumNulls:                   h.NumNulls,
				NumRows:                    h.NumRows,
				Encoding:                   h.Encoding,
				DefinitionLevelsByteLength: h.DefLevelBytes,
				RepetitionLevelsByteLength: h.RepLevelBytes,
				IsCompressed:               true,
			}
		}

		pageData, err := ReadPageData(io.NewSectionReader(pr.r, 0, pr.fileSize), h.Offset, pageHeader, col.MetaData.Codec, nil)
		require.NoError(t, err)
		require.NotEmpty(t, pageData)
		require.Equal(t, h.UncompressedSize, int32(len(pageData)),
			"page %d (type %v): uncompressed size mismatch", h.Index, h.PageType)

		if h.PageType == format.PageType_DATA_PAGE_V2 && h.DefLevelBytes > 0 {
			// The values fit; the level bytes push the decoded page one byte over.
			opts := &layout.PageReadOptions{Compressor: compress.DefaultCompressor().WithMaxDecompressedSize(int64(h.UncompressedSize) - 1)}
			_, err := ReadPageData(io.NewSectionReader(pr.r, 0, pr.fileSize), h.Offset, pageHeader, col.MetaData.Codec, opts)
			require.ErrorIs(t, err, compress.ErrDecompressedSizeExceeded)
		}
	}
}

func TestDecodeDictionaryPage(t *testing.T) {
	t.Run("decode from real parquet file", func(t *testing.T) {
		testFile := getTestParquetFile(t)
		pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
		require.NoError(t, err)
		defer func() {
			_ = pr.ReadStop(context.Background())
		}()

		dictCol := pr.Footer.RowGroups[0].Columns[0]
		headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
		require.NoError(t, err)

		dictPageHeader := headers[0]

		// Create a minimal page header for testing
		pageHeader := format.NewPageHeader()
		pageHeader.Type = dictPageHeader.PageType
		pageHeader.CompressedPageSize = dictPageHeader.CompressedSize
		pageHeader.UncompressedPageSize = dictPageHeader.UncompressedSize
		dictHeader := format.NewDictionaryPageHeader()
		dictHeader.NumValues = dictPageHeader.NumValues
		dictHeader.Encoding = dictPageHeader.Encoding
		pageHeader.DictionaryPageHeader = dictHeader

		// Read and decode the dictionary page using the building block functions
		pageData, err := ReadPageData(io.NewSectionReader(pr.r, 0, pr.fileSize), dictPageHeader.Offset, pageHeader, dictCol.MetaData.Codec, nil)
		require.NoError(t, err)
		require.NotEmpty(t, pageData)

		values, err := DecodeDictionaryPage(pageData, pageHeader, dictCol.MetaData.Type)
		require.NoError(t, err)
		require.NotEmpty(t, values)
		require.Equal(t, dictPageHeader.NumValues, int32(len(values)))
	})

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
		values, err := DecodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_BYTE_ARRAY)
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
		values, err := DecodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_INT32)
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
		values, err := DecodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_INT64)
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

		_, err := DecodeDictionaryPage([]byte{}, pageHeader, format.Type_BYTE_ARRAY)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing dictionary page header")
	})

	t.Run("error - unsupported encoding", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 3
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_RLE // Unsupported for dictionary

		_, err := DecodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT32)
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
		_, err := DecodeDictionaryPage([]byte{1, 2}, pageHeader, format.Type_INT64)
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode dictionary values")
	})

	// hangxie/parquet-go#769: a declared count is checked against the data before any allocation.
	t.Run("error - count past the data", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = math.MaxInt32
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		_, err := DecodeDictionaryPage([]byte{1, 2, 3, 4}, pageHeader, format.Type_INT32)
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

		values, err := DecodeDictionaryPage(dictData.Bytes(), pageHeader, format.Type_INT32)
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

		values, err := DecodeDictionaryPage([]byte{}, pageHeader, format.Type_INT32)
		require.NoError(t, err)
		require.Empty(t, values)
	})
}

func TestReadPageData_NegativeCases(t *testing.T) {
	t.Run("invalid offset - cannot seek", func(t *testing.T) {
		data := []byte{0x00}
		buf := bytes.NewReader(data)

		pageHeader := format.NewPageHeader()
		pageHeader.CompressedPageSize = 100
		pageHeader.UncompressedPageSize = 200

		_, err := ReadPageData(buf, 99999, pageHeader, format.CompressionCodec_UNCOMPRESSED, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "read page header")
	})

	t.Run("cannot read compressed data - EOF", func(t *testing.T) {
		// Create valid parquet file
		testFile := getTestParquetFile(t)
		pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
		require.NoError(t, err)
		defer func() {
			_ = pr.ReadStop(context.Background())
		}()

		// Get a valid offset
		col := pr.Footer.RowGroups[0].Columns[0]
		headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
		require.NoError(t, err)
		require.NotEmpty(t, headers)

		firstPage := headers[0]

		// Create a page header with size larger than available data
		pageHeader := format.NewPageHeader()
		pageHeader.Type = firstPage.PageType
		pageHeader.CompressedPageSize = 999
		pageHeader.UncompressedPageSize = 999

		_, err = ReadPageData(io.NewSectionReader(pr.r, 0, pr.fileSize), firstPage.Offset, pageHeader, col.MetaData.Codec, nil)
		require.ErrorContains(t, err, "decompress page data")
	})

	t.Run("compressed size out of range", func(t *testing.T) {
		buf := bytes.NewReader(serializeThrift(t, &format.PageHeader{Type: format.PageType_DATA_PAGE}))
		for size, limit := range map[int32]int64{-1: 0, 17: 16} {
			pageHeader := &format.PageHeader{Type: format.PageType_DATA_PAGE, CompressedPageSize: size}
			_, err := ReadPageData(buf, 0, pageHeader, format.CompressionCodec_UNCOMPRESSED, &layout.PageReadOptions{MaxPageSize: limit})
			require.ErrorContains(t, err, "page size")
		}
	})

	t.Run("invalid size limit", func(t *testing.T) {
		pageHeader := &format.PageHeader{Type: format.PageType_DATA_PAGE}
		_, err := ReadPageData(bytes.NewReader(nil), 0, pageHeader, format.CompressionCodec_UNCOMPRESSED, &layout.PageReadOptions{MaxPageSize: -2})
		require.ErrorContains(t, err, "MaxPageSize: value must be positive, 0 or -1, got -2")
	})

	t.Run("decompressed size mismatch", func(t *testing.T) {
		testFile := getTestParquetFile(t)
		pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
		require.NoError(t, err)
		defer func() {
			_ = pr.ReadStop(context.Background())
		}()

		col := pr.Footer.RowGroups[0].Columns[0]
		headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
		require.NoError(t, err)
		require.NotEmpty(t, headers)

		firstPage := headers[0]

		// Set a wrong uncompressed page size to trigger size validation
		pageHeader := format.NewPageHeader()
		pageHeader.Type = firstPage.PageType
		pageHeader.CompressedPageSize = firstPage.CompressedSize
		pageHeader.UncompressedPageSize = firstPage.UncompressedSize + 10

		_, err = ReadPageData(io.NewSectionReader(pr.r, 0, pr.fileSize), firstPage.Offset, pageHeader, col.MetaData.Codec, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "decompress page data")
	})

	t.Run("decompression failure - invalid compressed data", func(t *testing.T) {
		// Create minimal mock data that looks like a page but isn't valid GZIP
		mockData := []byte{
			// Minimal Thrift compact protocol header for PageHeader
			0x15, 0x00, // field id=0, type=struct (PageType)
			0x16, 0x00, // field id=1, type=i32 (UncompressedPageSize)
			0x80, 0x80, 0x01, // varint = 16384
			0x16, 0x02, // field id=2, type=i32 (CompressedPageSize)
			0x10, // varint = 8 (8 bytes of "compressed" data)
			0x00, // stop field
			// 8 bytes of invalid "compressed" data
			0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE, 0xBA, 0xBE,
		}
		buf := bytes.NewReader(mockData)

		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE
		pageHeader.CompressedPageSize = 8
		pageHeader.UncompressedPageSize = 16384

		// Try to decompress with GZIP (will fail on invalid data)
		_, err := ReadPageData(buf, 0, pageHeader, format.CompressionCodec_GZIP, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Required field")
		// Should fail during reading header or page data
		require.True(t, err != nil)
	})
}

func TestDecodeDictionaryPage_NegativeCases(t *testing.T) {
	t.Run("nil page header", func(t *testing.T) {
		// This would panic in real code, but testing the validation
		pageHeader := format.NewPageHeader()
		// DictionaryPageHeader is nil by default

		_, err := DecodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT32)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing dictionary page header")
	})

	t.Run("unsupported encoding - RLE", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 5
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_RLE

		_, err := DecodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT32)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported encoding for dictionary")
	})

	t.Run("unsupported encoding - DELTA_BINARY_PACKED", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 5
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_DELTA_BINARY_PACKED

		_, err := DecodeDictionaryPage([]byte{1, 2, 3}, pageHeader, format.Type_INT64)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported encoding for dictionary")
	})

	t.Run("corrupt data - truncated", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 100 // Expect 100 values
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

		// Provide only 2 bytes of data (not enough for 100 INT32 values)
		_, err := DecodeDictionaryPage([]byte{1, 2}, pageHeader, format.Type_INT32)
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

		_, err := DecodeDictionaryPage(data.Bytes(), pageHeader, format.Type_BYTE_ARRAY)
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

			values, _, _, err := pr.ReadColumnByIndex(context.Background(), 0, pr.GetNumRows())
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

			_, _, _, err = pr.ReadColumnByIndex(context.Background(), 0, pr.GetNumRows())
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
	values, err := DecodeDictionaryPage([]byte("abcdef"), header, format.Type_FIXED_LEN_BYTE_ARRAY)
	require.NoError(t, err)
	require.Equal(t, []any{"abc", "def"}, values)
	_, err = decodeDictionaryPage([]byte("abcdef"), header, format.Type_FIXED_LEN_BYTE_ARRAY, 2)
	require.ErrorContains(t, err, "fixed-width dictionary")
	_, err = DecodeDictionaryPage([]byte("abcde"), header, format.Type_FIXED_LEN_BYTE_ARRAY)
	require.ErrorContains(t, err, "fixed-width dictionary")

	header.DictionaryPageHeader.NumValues = 0
	values, err = DecodeDictionaryPage(nil, header, format.Type_FIXED_LEN_BYTE_ARRAY)
	require.NoError(t, err)
	require.Empty(t, values)
	_, err = DecodeDictionaryPage([]byte("abc"), header, format.Type_FIXED_LEN_BYTE_ARRAY)
	require.ErrorContains(t, err, "fixed-width dictionary")
}
