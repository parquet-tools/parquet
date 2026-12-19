package writer

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/encoding"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/internal/schema"
)

func TestExtractPageStats(t *testing.T) {
	nullCount := int64(3)

	tests := []struct {
		name string
		page *layout.Page
		want pageStats
	}{
		{
			name: "data_page_v1",
			page: &layout.Page{
				Header: &format.PageHeader{
					DataPageHeader: &format.DataPageHeader{
						Statistics: &format.Statistics{
							MinValue:  []byte("a"),
							MaxValue:  []byte("z"),
							NullCount: &nullCount,
						},
					},
				},
			},
			want: pageStats{minVal: []byte("a"), maxVal: []byte("z"), nullCount: &nullCount},
		},
		{
			name: "data_page_v2",
			page: &layout.Page{
				Header: &format.PageHeader{
					DataPageHeaderV2: &format.DataPageHeaderV2{
						Statistics: &format.Statistics{
							MinValue:  []byte("b"),
							MaxValue:  []byte("y"),
							NullCount: &nullCount,
						},
					},
				},
			},
			want: pageStats{minVal: []byte("b"), maxVal: []byte("y"), nullCount: &nullCount},
		},
		{
			name: "no_stats",
			page: &layout.Page{Header: &format.PageHeader{}},
			want: pageStats{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := extractPageStats(tt.page)
			require.Equal(t, tt.want.minVal, got.minVal)
			require.Equal(t, tt.want.maxVal, got.maxVal)
			if tt.want.nullCount == nil {
				require.Nil(t, got.nullCount)
			} else {
				require.NotNil(t, got.nullCount)
				require.Equal(t, *tt.want.nullCount, *got.nullCount)
			}
		})
	}
}

func TestColumnIndexBoundaryOrderCalculation(t *testing.T) {
	tests := []struct {
		name   string
		schema *format.SchemaElement
		bounds []pageBounds
		want   format.BoundaryOrder
	}{
		{
			name:   "ascending",
			schema: &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)},
			bounds: []pageBounds{{minVal: int32(1), maxVal: int32(2)}, {minVal: int32(3), maxVal: int32(4)}, {minVal: int32(3), maxVal: int32(5)}},
			want:   format.BoundaryOrder_ASCENDING,
		},
		{
			name:   "descending",
			schema: &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)},
			bounds: []pageBounds{{minVal: int32(5), maxVal: int32(6)}, {minVal: int32(3), maxVal: int32(4)}, {minVal: int32(1), maxVal: int32(2)}},
			want:   format.BoundaryOrder_DESCENDING,
		},
		{
			name:   "unordered_when_only_minima_are_monotonic",
			schema: &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)},
			bounds: []pageBounds{{minVal: int32(1), maxVal: int32(4)}, {minVal: int32(2), maxVal: int32(6)}, {minVal: int32(3), maxVal: int32(5)}},
			want:   format.BoundaryOrder_UNORDERED,
		},
		{
			name:   "equal_bounds_prefer_ascending",
			schema: &format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY)},
			bounds: []pageBounds{{minVal: "same", maxVal: "same"}, {minVal: "same", maxVal: "same"}},
			want:   format.BoundaryOrder_ASCENDING,
		},
		{
			name:   "null_pages_do_not_break_ordering",
			schema: &format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY)},
			bounds: []pageBounds{{minVal: "a", maxVal: "b"}, {}, {minVal: "c", maxVal: "d"}},
			want:   format.BoundaryOrder_ASCENDING,
		},
		{
			name:   "all_null_pages_are_ascending",
			schema: &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)},
			bounds: []pageBounds{{}, {}},
			want:   format.BoundaryOrder_ASCENDING,
		},
		{
			name: "unsigned_logical_integer",
			schema: &format.SchemaElement{
				Type:        common.ToPtr(format.Type_INT32),
				LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: false}},
			},
			bounds: []pageBounds{
				{minVal: int32(-2147483648), maxVal: int32(-2147483647)},
				{minVal: int32(-1), maxVal: int32(-1)},
			},
			want: format.BoundaryOrder_ASCENDING,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, columnIndexBoundaryOrder(tt.schema, tt.bounds))
		})
	}
}

func TestColumnIndexBoundaryOrder(t *testing.T) {
	type Entry struct {
		Value int32 `parquet:"name=value, type=INT32"`
	}

	tests := []struct {
		name   string
		values []int32
		want   format.BoundaryOrder
	}{
		{name: "ascending", values: []int32{1, 2, 3, 4, 5, 6, 7, 8}, want: format.BoundaryOrder_ASCENDING},
		{name: "descending", values: []int32{8, 7, 6, 5, 4, 3, 2, 1}, want: format.BoundaryOrder_DESCENDING},
		{name: "unordered", values: []int32{1, 2, 7, 8, 3, 4, 5, 6}, want: format.BoundaryOrder_UNORDERED},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1), WithPageSize(8))
			require.NoError(t, err)
			for _, value := range tt.values {
				require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
			}
			require.NoError(t, pw.WriteStop(context.Background()))

			pr, _, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
			require.NoError(t, err)

			chunk := pr.Footer.RowGroups[0].Columns[0]
			index, err := readColumnIndex(buf.Bytes(), *chunk.ColumnIndexOffset)
			require.NoError(t, err)
			require.Greater(t, len(index.MinValues), 1)
			require.Equal(t, tt.want, index.BoundaryOrder)
		})
	}
}

func TestDictionaryColumnIndexBoundaryOrder(t *testing.T) {
	t.Run("utf8", func(t *testing.T) {
		type Entry struct {
			Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1), WithPageSize(8))
		require.NoError(t, err)
		for _, value := range []string{"azzz", "azzz", "baaa", "baaa", "czzz", "czzz", "daaa", "daaa"} {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		pr, _, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		chunk := pr.Footer.RowGroups[0].Columns[0]
		index, err := readColumnIndex(buf.Bytes(), *chunk.ColumnIndexOffset)
		require.NoError(t, err)
		require.Greater(t, len(index.MinValues), 1)
		require.Equal(t, format.BoundaryOrder_ASCENDING, index.BoundaryOrder)
	})

	t.Run("unsigned_int32", func(t *testing.T) {
		type Entry struct {
			Value uint32 `parquet:"name=value, type=INT32, convertedtype=UINT_32, encoding=PLAIN_DICTIONARY"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1), WithPageSize(8))
		require.NoError(t, err)
		values := []uint32{0x7ffffffe, 0x7ffffffe, 0x7fffffff, 0x7fffffff, 0x80000000, 0x80000000, 0xffffffff, 0xffffffff}
		for _, value := range values {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		pr, _, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		chunk := pr.Footer.RowGroups[0].Columns[0]
		index, err := readColumnIndex(buf.Bytes(), *chunk.ColumnIndexOffset)
		require.NoError(t, err)
		require.Greater(t, len(index.MinValues), 1)
		require.Equal(t, format.BoundaryOrder_ASCENDING, index.BoundaryOrder)
	})
}

// TestINT96ColumnHasNoBounds covers #776: INT96 bounds under TYPE_ORDER are ones readers must
// ignore, so no page, chunk statistic or column index carries them.
func TestINT96ColumnHasNoBounds(t *testing.T) {
	type plainEntry struct {
		V *[]byte `parquet:"name=v, type=INT96, repetitiontype=OPTIONAL"`
	}
	type dictEntry struct {
		V *[]byte `parquet:"name=v, type=INT96, repetitiontype=OPTIONAL, encoding=PLAIN_DICTIONARY"`
	}
	encodings := map[string]struct {
		schema any
		row    func(v *[]byte) any
	}{
		"plain":      {new(plainEntry), func(v *[]byte) any { return plainEntry{V: v} }},
		"dictionary": {new(dictEntry), func(v *[]byte) any { return dictEntry{V: v} }},
	}
	// Day 0 with nanos 0, then day 0 with all nanos bits set, which compared unsigned.
	zero := make([]byte, 12)
	allNanos := append(bytes.Repeat([]byte{0xff}, 8), 0, 0, 0, 0)
	testCases := map[string]struct {
		values    []*[]byte
		nulls     int64
		wantIndex bool
	}{
		// A page holding a value has no bounds to give, which drops the column index.
		"with_values": {[]*[]byte{&zero, nil, &allNanos}, 1, false},
		// All-null pages need no bounds, so the index stays with each page marked null.
		"all_null": {[]*[]byte{nil, nil, nil}, 3, true},
	}
	for encName, enc := range encodings {
		for name, tc := range testCases {
			t.Run(encName+"/"+name, func(t *testing.T) {
				pw, buf, err := createTestParquetWriter(enc.schema, WithNP(1))
				require.NoError(t, err)
				for _, v := range tc.values {
					require.NoError(t, pw.Write(context.Background(), enc.row(v)))
				}
				require.NoError(t, pw.WriteStop(context.Background()))

				pr, _, err := createTestParquetReader(buf.Bytes(), enc.schema, reader.WithNP(1))
				require.NoError(t, err)
				chunk := pr.Footer.RowGroups[0].Columns[0]
				stats := chunk.MetaData.Statistics
				require.NotNil(t, stats)
				require.Equal(t, tc.nulls, stats.GetNullCount())
				require.Nil(t, stats.MinValue)
				require.Nil(t, stats.MaxValue)
				require.Nil(t, stats.Min)
				require.Nil(t, stats.Max)
				require.NotNil(t, chunk.OffsetIndexOffset)
				if tc.wantIndex {
					require.NotNil(t, chunk.ColumnIndexOffset)
					index, err := readColumnIndex(buf.Bytes(), *chunk.ColumnIndexOffset)
					require.NoError(t, err)
					require.NotEmpty(t, index.NullPages)
					for i := range index.NullPages {
						require.True(t, index.NullPages[i])
						require.Empty(t, index.MinValues[i])
						require.Empty(t, index.MaxValues[i])
					}
				} else {
					require.Nil(t, chunk.ColumnIndexOffset, "a column index needs bounds")
				}

				header, _ := rawPageHeaderAt(t, buf.Bytes(), chunk.MetaData.DataPageOffset)
				pageStats := header.GetDataPageHeader().GetStatistics()
				require.NotNil(t, pageStats)
				require.Equal(t, tc.nulls, pageStats.GetNullCount())
				require.Nil(t, pageStats.MinValue)
				require.Nil(t, pageStats.MaxValue)
			})
		}
	}
}

// TestChunkOmitsStats pins that the tag is read from a data page. A dictionary chunk leads
// with a dictionary page the writer builds itself, which carries no tag of its own.
func TestChunkOmitsStats(t *testing.T) {
	newPage := func(pageType format.PageType, omitStats bool) *layout.Page {
		page := layout.NewDataPage()
		page.Header.Type = pageType
		info := &schema.Tag{}
		info.OmitStats = omitStats
		page.Info = info
		return page
	}
	dictionaryPage := layout.NewDataPage()
	dictionaryPage.Header.Type = format.PageType_DICTIONARY_PAGE

	testCases := []struct {
		name  string
		pages []*layout.Page
		want  bool
	}{
		{"data page alone", []*layout.Page{newPage(format.PageType_DATA_PAGE, true)}, true},
		{"untagged data page", []*layout.Page{newPage(format.PageType_DATA_PAGE, false)}, false},
		{"behind an untagged dictionary page", []*layout.Page{dictionaryPage, newPage(format.PageType_DATA_PAGE, true)}, true},
		{"no pages", nil, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, chunkOmitsStats(tc.pages))
		})
	}
}

func TestRecordDataPageLocationOverflow(t *testing.T) {
	defer func(limit int) { encoding.MaxInt32Length = limit }(encoding.MaxInt32Length)

	// The location covers the serialized header as well as the body.
	page := &layout.Page{Header: format.NewPageHeader(), RawData: make([]byte, 10)}
	page.Header.DataPageHeader = format.NewDataPageHeader()
	page.Header.CompressedPageSize = 4
	pw := &ParquetWriter{}
	newColumnIndex := func() *format.ColumnIndex {
		columnIndex := format.NewColumnIndex()
		columnIndex.NullPages = make([]bool, 1)
		columnIndex.MinValues = make([][]byte, 1)
		columnIndex.MaxValues = make([][]byte, 1)
		return columnIndex
	}

	encoding.MaxInt32Length = 10
	offsetIndex := format.NewOffsetIndex()
	var firstRowIndex int64
	_, _, err := pw.recordDataPage(page, newColumnIndex(), offsetIndex, 0, 1, &firstRowIndex)
	require.NoError(t, err)
	require.Equal(t, int32(10), offsetIndex.PageLocations[0].CompressedPageSize)

	encoding.MaxInt32Length = 9
	_, _, err = pw.recordDataPage(page, newColumnIndex(), format.NewOffsetIndex(), 0, 1, &firstRowIndex)
	require.EqualError(t, err, "offset index page size 10 exceeds the 32-bit limit of 9")
}
