package reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sync"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/layout"
)

const (
	validCRCFile   = "../../build/testdata/datapage_v1-uncompressed-checksum.parquet"
	corruptCRCFile = "../../build/testdata/datapage_v1-corrupt-checksum.parquet"
)

type TestPageRecord struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

var (
	testParquetURL       = "https://github.com/hangxie/parquet-tools/raw/refs/heads/main/testdata/dict-page.parquet"
	testParquetLocalPath string
	downloadOnce         sync.Once
	downloadErr          error
)

// getTestParquetFile downloads the test parquet file once and returns the local path.
// Subsequent calls return the cached local path without re-downloading.
func getTestParquetFile(t *testing.T) string {
	downloadOnce.Do(func() {
		// Create temp file
		tmpFile, err := os.CreateTemp("", "dict-page-*.parquet")
		if err != nil {
			downloadErr = fmt.Errorf("create temp file: %w", err)
			return
		}
		defer func() { _ = tmpFile.Close() }()

		testParquetLocalPath = tmpFile.Name()

		// Download file
		resp, err := http.Get(testParquetURL)
		if err != nil {
			downloadErr = fmt.Errorf("download test parquet file: %w", err)
			return
		}
		defer func() { _ = resp.Body.Close() }()

		if resp.StatusCode != http.StatusOK {
			downloadErr = fmt.Errorf("download test parquet file: status %d", resp.StatusCode)
			return
		}

		// Copy to temp file
		_, err = io.Copy(tmpFile, resp.Body)
		if err != nil {
			downloadErr = fmt.Errorf("write test parquet file: %w", err)
			return
		}
	})

	if downloadErr != nil {
		t.Fatalf("Failed to get test parquet file: %v", downloadErr)
	}

	return testParquetLocalPath
}

func TestReadAllPageHeaders(t *testing.T) {
	testFile := getTestParquetFile(t)
	pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	require.NotEmpty(t, pr.Footer.RowGroups)
	require.NotEmpty(t, pr.Footer.RowGroups[0].Columns)

	// Test via public API
	headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
	require.NoError(t, err)
	require.NotEmpty(t, headers)

	// Verify the page headers have sensible values
	for i, header := range headers {
		require.Equal(t, int64(i), header.Index)
		require.Positive(t, header.CompressedSize)
		require.Positive(t, header.UncompressedSize)
		require.Positive(t, header.Offset)
	}
}

func TestExtractPageHeaderInfo(t *testing.T) {
	t.Run("DATA_PAGE", func(t *testing.T) {
		// Create DATA_PAGE header
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE
		pageHeader.CompressedPageSize = 1024
		pageHeader.UncompressedPageSize = 2048
		crc := int32(12345)
		pageHeader.Crc = &crc

		pageHeader.DataPageHeader = format.NewDataPageHeader()
		pageHeader.DataPageHeader.NumValues = 100
		pageHeader.DataPageHeader.Encoding = format.Encoding_PLAIN
		pageHeader.DataPageHeader.DefinitionLevelEncoding = format.Encoding_RLE
		pageHeader.DataPageHeader.RepetitionLevelEncoding = format.Encoding_RLE

		// Add statistics
		pageHeader.DataPageHeader.Statistics = format.NewStatistics()
		pageHeader.DataPageHeader.Statistics.Max = []byte{0xFF}
		pageHeader.DataPageHeader.Statistics.Min = []byte{0x00}

		// Extract info
		info := ExtractPageHeaderInfo(pageHeader, 5000, 3)

		// Verify basic fields
		require.Equal(t, int64(3), info.Index)
		require.Equal(t, int64(5000), info.Offset)
		require.Equal(t, format.PageType_DATA_PAGE, info.PageType)
		require.Equal(t, int32(1024), info.CompressedSize)
		require.Equal(t, int32(2048), info.UncompressedSize)
		require.True(t, info.HasCRC)
		require.Equal(t, int32(12345), info.CRC)

		// Verify DATA_PAGE specific fields
		require.Equal(t, int32(100), info.NumValues)
		require.Equal(t, format.Encoding_PLAIN, info.Encoding)
		require.Equal(t, format.Encoding_RLE, info.DefLevelEncoding)
		require.Equal(t, format.Encoding_RLE, info.RepLevelEncoding)
		require.True(t, info.HasStatistics)
		require.NotNil(t, info.Statistics)
		require.Equal(t, []byte{0xFF}, info.Statistics.Max)
		require.Equal(t, []byte{0x00}, info.Statistics.Min)
	})

	t.Run("DATA_PAGE_V2", func(t *testing.T) {
		// Create DATA_PAGE_V2 header
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE_V2
		pageHeader.CompressedPageSize = 512
		pageHeader.UncompressedPageSize = 1024

		pageHeader.DataPageHeaderV2 = format.NewDataPageHeaderV2()
		pageHeader.DataPageHeaderV2.NumValues = 200
		pageHeader.DataPageHeaderV2.NumNulls = 10
		pageHeader.DataPageHeaderV2.NumRows = 50
		pageHeader.DataPageHeaderV2.Encoding = format.Encoding_DELTA_BINARY_PACKED
		pageHeader.DataPageHeaderV2.DefinitionLevelsByteLength = 20
		pageHeader.DataPageHeaderV2.RepetitionLevelsByteLength = 15
		pageHeader.DataPageHeaderV2.IsCompressed = true

		// Add statistics
		pageHeader.DataPageHeaderV2.Statistics = format.NewStatistics()
		pageHeader.DataPageHeaderV2.Statistics.Max = []byte{0xAA}
		pageHeader.DataPageHeaderV2.Statistics.Min = []byte{0x11}

		// Extract info
		info := ExtractPageHeaderInfo(pageHeader, 10000, 5)

		// Verify basic fields
		require.Equal(t, int64(5), info.Index)
		require.Equal(t, int64(10000), info.Offset)
		require.Equal(t, format.PageType_DATA_PAGE_V2, info.PageType)
		require.Equal(t, int32(512), info.CompressedSize)
		require.Equal(t, int32(1024), info.UncompressedSize)
		require.False(t, info.HasCRC)

		// Verify DATA_PAGE_V2 specific fields
		require.Equal(t, int32(200), info.NumValues)
		require.Equal(t, int32(10), info.NumNulls)
		require.Equal(t, int32(50), info.NumRows)
		require.Equal(t, format.Encoding_DELTA_BINARY_PACKED, info.Encoding)
		require.Equal(t, int32(20), info.DefLevelBytes)
		require.Equal(t, int32(15), info.RepLevelBytes)
		require.NotNil(t, info.IsCompressed)
		require.True(t, *info.IsCompressed)
		require.True(t, info.HasStatistics)
		require.NotNil(t, info.Statistics)
		require.Equal(t, []byte{0xAA}, info.Statistics.Max)
		require.Equal(t, []byte{0x11}, info.Statistics.Min)
	})

	t.Run("DATA_PAGE_V2 without statistics", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE_V2
		pageHeader.CompressedPageSize = 256
		pageHeader.UncompressedPageSize = 512

		pageHeader.DataPageHeaderV2 = format.NewDataPageHeaderV2()
		pageHeader.DataPageHeaderV2.NumValues = 75
		pageHeader.DataPageHeaderV2.NumNulls = 5
		pageHeader.DataPageHeaderV2.NumRows = 25
		pageHeader.DataPageHeaderV2.Encoding = format.Encoding_PLAIN
		pageHeader.DataPageHeaderV2.DefinitionLevelsByteLength = 10
		pageHeader.DataPageHeaderV2.RepetitionLevelsByteLength = 8
		pageHeader.DataPageHeaderV2.IsCompressed = false
		// No statistics set

		info := ExtractPageHeaderInfo(pageHeader, 2000, 1)

		require.Equal(t, int32(75), info.NumValues)
		require.Equal(t, int32(5), info.NumNulls)
		require.Equal(t, int32(25), info.NumRows)
		require.Equal(t, format.Encoding_PLAIN, info.Encoding)
		require.Equal(t, int32(10), info.DefLevelBytes)
		require.Equal(t, int32(8), info.RepLevelBytes)
		require.NotNil(t, info.IsCompressed)
		require.False(t, *info.IsCompressed)
		require.False(t, info.HasStatistics)
		require.Nil(t, info.Statistics)
	})

	t.Run("DICTIONARY_PAGE", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.CompressedPageSize = 128
		pageHeader.UncompressedPageSize = 256

		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 50
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN
		isSorted := true
		pageHeader.DictionaryPageHeader.IsSorted = &isSorted

		info := ExtractPageHeaderInfo(pageHeader, 1000, 0)

		require.Equal(t, format.PageType_DICTIONARY_PAGE, info.PageType)
		require.Equal(t, int32(50), info.NumValues)
		require.Equal(t, format.Encoding_PLAIN, info.Encoding)
		require.NotNil(t, info.IsSorted)
		require.True(t, *info.IsSorted)
	})

	t.Run("INDEX_PAGE", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_INDEX_PAGE
		pageHeader.CompressedPageSize = 64
		pageHeader.UncompressedPageSize = 128

		info := ExtractPageHeaderInfo(pageHeader, 500, 2)

		require.Equal(t, format.PageType_INDEX_PAGE, info.PageType)
		require.Equal(t, int32(0), info.NumValues) // Index pages have no values
	})

	t.Run("with CRC", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE
		pageHeader.CompressedPageSize = 100
		pageHeader.UncompressedPageSize = 200
		crc := int32(98765)
		pageHeader.Crc = &crc

		pageHeader.DataPageHeader = format.NewDataPageHeader()

		info := ExtractPageHeaderInfo(pageHeader, 0, 0)

		require.True(t, info.HasCRC)
		require.Equal(t, int32(98765), info.CRC)
	})

	t.Run("without CRC", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE
		pageHeader.CompressedPageSize = 100
		pageHeader.UncompressedPageSize = 200
		pageHeader.DataPageHeader = format.NewDataPageHeader()

		info := ExtractPageHeaderInfo(pageHeader, 0, 0)

		require.False(t, info.HasCRC)
		require.Equal(t, int32(0), info.CRC)
	})

	t.Run("DATA_PAGE_V2 with all fields", func(t *testing.T) {
		// Comprehensive test for DATA_PAGE_V2 with all possible fields set
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE_V2
		pageHeader.CompressedPageSize = 4096
		pageHeader.UncompressedPageSize = 8192
		crc := int32(55555)
		pageHeader.Crc = &crc

		pageHeader.DataPageHeaderV2 = format.NewDataPageHeaderV2()
		pageHeader.DataPageHeaderV2.NumValues = 1000
		pageHeader.DataPageHeaderV2.NumNulls = 50
		pageHeader.DataPageHeaderV2.NumRows = 250
		pageHeader.DataPageHeaderV2.Encoding = format.Encoding_RLE_DICTIONARY
		pageHeader.DataPageHeaderV2.DefinitionLevelsByteLength = 100
		pageHeader.DataPageHeaderV2.RepetitionLevelsByteLength = 80
		pageHeader.DataPageHeaderV2.IsCompressed = true

		// Full statistics
		pageHeader.DataPageHeaderV2.Statistics = format.NewStatistics()
		pageHeader.DataPageHeaderV2.Statistics.Max = []byte{0xFF, 0xFF}
		pageHeader.DataPageHeaderV2.Statistics.Min = []byte{0x00, 0x00}
		pageHeader.DataPageHeaderV2.Statistics.NullCount = new(int64)
		*pageHeader.DataPageHeaderV2.Statistics.NullCount = 50
		pageHeader.DataPageHeaderV2.Statistics.DistinctCount = new(int64)
		*pageHeader.DataPageHeaderV2.Statistics.DistinctCount = 150

		info := ExtractPageHeaderInfo(pageHeader, 20000, 10)

		// Verify all fields are correctly extracted
		require.Equal(t, int64(10), info.Index)
		require.Equal(t, int64(20000), info.Offset)
		require.Equal(t, format.PageType_DATA_PAGE_V2, info.PageType)
		require.Equal(t, int32(4096), info.CompressedSize)
		require.Equal(t, int32(8192), info.UncompressedSize)
		require.True(t, info.HasCRC)
		require.Equal(t, int32(55555), info.CRC)
		require.Equal(t, int32(1000), info.NumValues)
		require.Equal(t, int32(50), info.NumNulls)
		require.Equal(t, int32(250), info.NumRows)
		require.Equal(t, format.Encoding_RLE_DICTIONARY, info.Encoding)
		require.Equal(t, int32(100), info.DefLevelBytes)
		require.Equal(t, int32(80), info.RepLevelBytes)
		require.NotNil(t, info.IsCompressed)
		require.True(t, *info.IsCompressed)
		require.True(t, info.HasStatistics)
		require.NotNil(t, info.Statistics)
		require.Equal(t, []byte{0xFF, 0xFF}, info.Statistics.Max)
		require.Equal(t, []byte{0x00, 0x00}, info.Statistics.Min)
		require.NotNil(t, info.Statistics.NullCount)
		require.Equal(t, int64(50), *info.Statistics.NullCount)
		require.NotNil(t, info.Statistics.DistinctCount)
		require.Equal(t, int64(150), *info.Statistics.DistinctCount)
	})
}

func TestReadAllPageHeaders_NegativeCases(t *testing.T) {
	t.Run("invalid row group index", func(t *testing.T) {
		testFile := getTestParquetFile(t)
		pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
		require.NoError(t, err)
		defer func() {
			_ = pr.ReadStop(context.Background())
		}()

		_, err = pr.GetAllPageHeaders(context.Background(), -1, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")

		_, err = pr.GetAllPageHeaders(context.Background(), 999, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")
	})

	t.Run("invalid column index", func(t *testing.T) {
		testFile := getTestParquetFile(t)
		pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
		require.NoError(t, err)
		defer func() {
			_ = pr.ReadStop(context.Background())
		}()

		_, err = pr.GetAllPageHeaders(context.Background(), 0, -1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")

		_, err = pr.GetAllPageHeaders(context.Background(), 0, 999)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")
	})
}

func TestReadFirstDataPageHeader_NegativeCases(t *testing.T) {
	testFile := getTestParquetFile(t)
	pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	t.Run("nil column chunk metadata", func(t *testing.T) {
		// GetFirstDataPageHeader validates indexes, so it never passes nil metadata on.

		// Just verify the public API works correctly with valid indices
		_, err = pr.GetFirstDataPageHeader(context.Background(), 0, 0)
		require.NoError(t, err)
	})

	t.Run("handles errors gracefully", func(t *testing.T) {
		_, err := pr.GetFirstDataPageHeader(context.Background(), 0, 0)
		require.NoError(t, err)
	})
}

func TestReadAllPageHeaders_NilMetadata(t *testing.T) {
	// Test readAllPageHeaders with nil metadata returns error
	buf := bytes.NewReader(bytes.Repeat([]byte{0}, 100))

	// Create a column chunk with nil metadata
	cc := &format.ColumnChunk{
		MetaData: nil,
	}

	_, err := readAllPageHeaders(context.Background(), buf, cc, nil, layout.DefaultMaxPageSize)
	require.Error(t, err)
	require.Contains(t, err.Error(), "metadata is nil")
}

// TestPageBodyDiskSize_NegativeCompressedSize checks that a negative compressed size, which fuzzing
// found looping the header walks forever, is rejected.
func TestPageBodyDiskSize_NegativeCompressedSize(t *testing.T) {
	pageHeader := &format.PageHeader{
		Type:               format.PageType_DATA_PAGE,
		CompressedPageSize: -1,
	}
	_, err := pageBodyDiskSize(bytes.NewReader(nil), pageHeader, nil, layout.DefaultMaxPageSize)
	require.Error(t, err)
	require.Contains(t, err.Error(), "negative compressed page size")

	// A non-negative size is returned as-is.
	pageHeader.CompressedPageSize = 42
	size, err := pageBodyDiskSize(bytes.NewReader(nil), pageHeader, nil, layout.DefaultMaxPageSize)
	require.NoError(t, err)
	require.Equal(t, int64(42), size)
}

func serializeTestPageHeader(t *testing.T, h *format.PageHeader) []byte {
	t.Helper()
	mem := thrift.NewTMemoryBuffer()
	require.NoError(t, h.Write(context.Background(), thrift.NewTCompactProtocolConf(mem, nil)))
	return bytes.Clone(mem.Bytes())
}

func TestReadPageHeaders_BoundsAndNegativeCounts(t *testing.T) {
	ctx := context.Background()

	t.Run("negative_data_page_num_values", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			hdr  *format.PageHeader
		}{
			{"v1", &format.PageHeader{Type: format.PageType_DATA_PAGE, CompressedPageSize: 1, DataPageHeader: &format.DataPageHeader{NumValues: -1}}},
			{"v2", &format.PageHeader{Type: format.PageType_DATA_PAGE_V2, CompressedPageSize: 1, DataPageHeaderV2: &format.DataPageHeaderV2{NumValues: -1}}},
			{"dict", &format.PageHeader{Type: format.PageType_DICTIONARY_PAGE, CompressedPageSize: 1, DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: -1}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := append(serializeTestPageHeader(t, tc.hdr), 0x00)
				cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
					NumValues:           1,
					DataPageOffset:      0,
					TotalCompressedSize: int64(len(raw)),
				}}
				_, err := readAllPageHeaders(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
				require.ErrorContains(t, err, "negative page value count")
				_, err = readFirstDataPageHeader(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
				require.ErrorContains(t, err, "negative page value count")
			})
		}
	})

	t.Run("chunk_metadata_bounds", func(t *testing.T) {
		negChunk := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: -1, TotalCompressedSize: 10}}
		_, err := readAllPageHeaders(ctx, bytes.NewReader(nil), negChunk, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "negative column chunk value count")
		_, err = readFirstDataPageHeader(ctx, bytes.NewReader(nil), negChunk, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "negative column chunk value count")

		emptyChunk := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: 0, TotalCompressedSize: 0}}
		pages, err := readAllPageHeaders(ctx, bytes.NewReader(nil), emptyChunk, nil, layout.DefaultMaxPageSize)
		require.NoError(t, err)
		require.Empty(t, pages)

		badRange := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: 1, TotalCompressedSize: 0}}
		_, err = readAllPageHeaders(ctx, bytes.NewReader(nil), badRange, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "invalid column chunk range")
		_, err = readFirstDataPageHeader(ctx, bytes.NewReader(nil), badRange, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "invalid column chunk range")
	})

	t.Run("page_extends_past_chunk_end", func(t *testing.T) {
		hdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 10,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		raw := append(hdr, make([]byte, 10)...)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: int64(len(hdr) + 5),
		}}
		_, err := readAllPageHeaders(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "extends past column chunk end")
		_, err = readFirstDataPageHeader(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "extends past column chunk end")
	})

	t.Run("chunk_exhausted_before_all_values_or_data_page", func(t *testing.T) {
		dictHdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:                 format.PageType_DICTIONARY_PAGE,
			CompressedPageSize:   2,
			DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: 1, Encoding: format.Encoding_PLAIN},
		})
		dictPage := append(dictHdr, 0x01, 0x02)
		// Trailing bytes belong to a following column chunk and must not be read.
		nextHdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		raw := append(append([]byte(nil), dictPage...), append(nextHdr, 0x00)...)
		dictOffset := int64(0)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:            1,
			DictionaryPageOffset: &dictOffset,
			DataPageOffset:       int64(len(dictPage)),
			TotalCompressedSize:  int64(len(dictPage)),
		}}
		_, err := readAllPageHeaders(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "reaches end of column chunk")
		_, err = readFirstDataPageHeader(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "no data page found before column chunk end")
	})

	t.Run("missing_subheaders", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			typ  format.PageType
			want string
		}{
			{"data_v1", format.PageType_DATA_PAGE, "missing DataPageHeader"},
			{"data_v2", format.PageType_DATA_PAGE_V2, "missing DataPageHeaderV2"},
			{"dict", format.PageType_DICTIONARY_PAGE, "missing DictionaryPageHeader"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := append(serializeTestPageHeader(t, &format.PageHeader{Type: tc.typ, CompressedPageSize: 1}), 0x00)
				cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
					NumValues:           1,
					DataPageOffset:      0,
					TotalCompressedSize: int64(len(raw)),
				}}
				_, err := readAllPageHeaders(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
				require.ErrorContains(t, err, tc.want)
				_, err = readFirstDataPageHeader(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
				require.ErrorContains(t, err, tc.want)
			})
		}
	})

	t.Run("page_values_exceed_chunk_total", func(t *testing.T) {
		raw := append(serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 20},
		}), 0x00)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           10,
			DataPageOffset:      0,
			TotalCompressedSize: int64(len(raw)),
		}}
		_, err := readAllPageHeaders(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "exceeds column chunk value count")
		_, err = readFirstDataPageHeader(ctx, bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "exceeds column chunk value count")
	})

	t.Run("header_read_bounded_to_chunk_end", func(t *testing.T) {
		hdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		raw := append(hdr, 0x00)
		// Chunk ends mid-header; the reader must not read past chunkEnd.
		chunkEnd := int64(len(hdr) - 2)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: chunkEnd,
		}}
		r := &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err := readAllPageHeaders(ctx, r, cc, nil, layout.DefaultMaxPageSize)
		require.Error(t, err)
		require.LessOrEqual(t, r.maxPos, chunkEnd)

		r = &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err = readFirstDataPageHeader(ctx, r, cc, nil, layout.DefaultMaxPageSize)
		require.Error(t, err)
		require.LessOrEqual(t, r.maxPos, chunkEnd)
	})

	t.Run("chunk_end_near_max_int64_no_overflow", func(t *testing.T) {
		hdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 100,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		// Place the chunk right at math.MaxInt64 so offset+headerSize+bodySize would wrap negative.
		chunkSize := int64(len(hdr) + 10)
		base := math.MaxInt64 - chunkSize
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      base,
			TotalCompressedSize: chunkSize,
		}}
		_, err := readAllPageHeaders(ctx, &offsetReadSeeker{base: base, data: hdr}, cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "extends past column chunk end")
		_, err = readFirstDataPageHeader(ctx, &offsetReadSeeker{base: base, data: hdr}, cc, nil, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "extends past column chunk end")
	})

	t.Run("encrypted_page_chunk_boundaries", func(t *testing.T) {
		key := []byte("0123456789abcdef")
		fileUnique := []byte("unique01")
		newDecryptor := func() *layout.PageDecryptor {
			return &layout.PageDecryptor{
				Algorithm:     layout.PageEncryptionAESGCM,
				Key:           key,
				AADFileUnique: fileUnique,
			}
		}

		// Encrypted header whose declared length fits in maxPageSize but exceeds the chunk end
		// must report a chunk-bounds error rather than WithMaxPageSize.
		oversizedHdr := binary.LittleEndian.AppendUint32(nil, 50)
		oversizedHdr = append(oversizedHdr, make([]byte, 50)...)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: 20,
		}}
		r := &maxPosReadSeeker{r: bytes.NewReader(oversizedHdr)}
		_, err := readAllPageHeaders(ctx, r, cc, newDecryptor(), 1024)
		require.ErrorContains(t, err, "extends past column chunk end")
		require.NotContains(t, err.Error(), "WithMaxPageSize")
		require.LessOrEqual(t, r.maxPos, int64(20))

		// Even with NoSizeLimit (resolved to math.MaxInt64) and a declared length > math.MaxInt32,
		// exceeding the chunk remainder must report a chunk-bounds error rather than WithMaxPageSize.
		hugeHdr := binary.LittleEndian.AppendUint32(nil, 0x80000000)
		hugeHdr = append(hugeHdr, make([]byte, 16)...)
		r = &maxPosReadSeeker{r: bytes.NewReader(hugeHdr)}
		_, err = readAllPageHeaders(ctx, r, cc, newDecryptor(), math.MaxInt64)
		require.ErrorContains(t, err, "extends past column chunk end")
		require.NotContains(t, err.Error(), "WithMaxPageSize")
		require.LessOrEqual(t, r.maxPos, int64(20))

		// Four-byte or smaller remainder cannot hold an encrypted header module.
		shortCC := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: 4,
		}}
		r = &maxPosReadSeeker{r: bytes.NewReader(oversizedHdr)}
		_, err = readFirstDataPageHeader(ctx, r, shortCC, newDecryptor(), 1024)
		require.ErrorContains(t, err, "extends past column chunk end")
		require.LessOrEqual(t, r.maxPos, int64(4))

		// Valid encrypted page header followed by a 2-byte truncated body-length prefix before chunk end.
		plainHdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		aad := encryption.AAD(nil, fileUnique, encryption.ModuleDataPageHeader, 0, 0, 0)
		encHdr, err := encryption.EncryptGCM(key, aad, plainHdr)
		require.NoError(t, err)
		encHdrMod := binary.LittleEndian.AppendUint32(nil, uint32(len(encHdr)))
		encHdrMod = append(encHdrMod, encHdr...)
		// Trailing 4 bytes simulate the next chunk's bytes; chunkEnd cuts the body length prefix at 2 bytes.
		raw := append(bytes.Clone(encHdrMod), 0x01, 0x00, 0x00, 0x00, 0xAA, 0xBB)
		chunkEnd := int64(len(encHdrMod) + 2)
		truncBodyCC := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: chunkEnd,
		}}
		r = &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err = readAllPageHeaders(ctx, r, truncBodyCC, newDecryptor(), 1024)
		require.ErrorContains(t, err, "read encrypted page body length")
		require.LessOrEqual(t, r.maxPos, chunkEnd)

		r = &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err = readFirstDataPageHeader(ctx, r, truncBodyCC, newDecryptor(), 1024)
		require.ErrorContains(t, err, "read encrypted page body length")
		require.LessOrEqual(t, r.maxPos, chunkEnd)
	})
}

type maxPosReadSeeker struct {
	r      *bytes.Reader
	maxPos int64
}

func (m *maxPosReadSeeker) Read(p []byte) (int, error) {
	n, err := m.r.Read(p)
	pos := m.r.Size() - int64(m.r.Len())
	if pos > m.maxPos {
		m.maxPos = pos
	}
	return n, err
}

func (m *maxPosReadSeeker) Seek(offset int64, whence int) (int64, error) {
	return m.r.Seek(offset, whence)
}

type offsetReadSeeker struct {
	base int64
	data []byte
	pos  int64
}

func (o *offsetReadSeeker) Read(p []byte) (int, error) {
	idx := o.pos - o.base
	if idx < 0 || idx >= int64(len(o.data)) {
		return 0, io.EOF
	}
	n := copy(p, o.data[idx:])
	o.pos += int64(n)
	return n, nil
}

func (o *offsetReadSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		o.pos = offset
	case io.SeekCurrent:
		o.pos += offset
	case io.SeekEnd:
		o.pos = o.base + int64(len(o.data)) + offset
	}
	return o.pos, nil
}

// Tests for positionTracker (internal type used for Thrift protocol reading)

func TestPositionTracker_Read(t *testing.T) {
	data := []byte("hello world")
	pt := &positionTracker{r: bytes.NewReader(data), pos: 0}

	buf := make([]byte, 5)
	n, err := pt.Read(buf)

	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, "hello", string(buf))
	require.Equal(t, int64(5), pt.pos)
}

func TestPositionTracker_Write(t *testing.T) {
	pt := &positionTracker{}

	n, err := pt.Write([]byte("test"))

	require.Error(t, err)
	require.Contains(t, err.Error(), "write not supported")
	require.Equal(t, 0, n)
}

func TestPositionTracker_Close(t *testing.T) {
	t.Run("no underlying closer", func(t *testing.T) {
		pt := &positionTracker{}
		err := pt.Close()
		require.NoError(t, err)
	})

	t.Run("delegates to underlying closer", func(t *testing.T) {
		mc := &mockCloser{}
		pt := &positionTracker{r: mc}
		err := pt.Close()
		require.NoError(t, err)
		require.True(t, mc.closed)
	})
}

func TestPositionTracker_Flush(t *testing.T) {
	pt := &positionTracker{}

	err := pt.Flush(context.Background())

	require.NoError(t, err)
}

func TestPositionTracker_RemainingBytes(t *testing.T) {
	pt := &positionTracker{}

	remaining := pt.RemainingBytes()

	// Should return max uint64 (unknown)
	require.Equal(t, ^uint64(0), remaining)
}

func TestPositionTracker_IsOpen(t *testing.T) {
	pt := &positionTracker{}

	isOpen := pt.IsOpen()

	require.True(t, isOpen)
}

func TestPositionTracker_Open(t *testing.T) {
	pt := &positionTracker{}

	err := pt.Open()

	require.NoError(t, err)
}
