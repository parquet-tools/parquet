package layout

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
)

func TestDictPageCompress_ReturnsCompressedData(t *testing.T) {
	page := NewDataPage()
	page.DataTable = &Table{
		Values: []any{int32(1), int32(2), int32(3)},
	}
	page.Schema = &format.SchemaElement{
		Type: common.ToPtr(format.Type_INT32),
	}

	compressedData, err := page.dictPageCompress(format.CompressionCodec_UNCOMPRESSED, format.Type_INT32, nil)
	require.NoError(t, err)
	require.NotEmpty(t, compressedData)

	// Header populated, RawData NOT set
	require.Equal(t, format.PageType_DICTIONARY_PAGE, page.Header.Type)
	require.Positive(t, page.Header.CompressedPageSize)
	require.Empty(t, page.RawData)
}

func TestNewDictRec(t *testing.T) {
	dictRec := NewDictRec(format.Type_INT32)
	require.NotNil(t, dictRec)
	require.NotNil(t, dictRec.DictMap)
	// DictSlice is not initialized by NewDictRec - it's nil initially
	require.Equal(t, format.Type_INT32, dictRec.Type)
}

func TestDictRecToDictPageWithOption(t *testing.T) {
	dictRec := NewDictRec(format.Type_INT32)
	dictRec.DictSlice = []any{int32(1), int32(2), int32(3)}
	dictRec.DictMap = map[any]int32{int32(1): 0, int32(2): 1, int32(3): 2}

	testCases := []struct {
		name      string
		writeCRC  bool
		expectCRC bool
	}{
		{"without_crc", false, false},
		{"with_crc", true, true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opt := PageWriteOption{
				PageSize:     1024,
				CompressType: format.CompressionCodec_UNCOMPRESSED,
				WriteCRC:     tc.writeCRC,
			}
			page, totalSize, err := DictRecToDictPageWithOption(dictRec, opt)
			require.NoError(t, err)
			require.NotNil(t, page)
			require.Positive(t, totalSize)
			require.NotEmpty(t, page.RawData)

			if tc.expectCRC {
				require.True(t, page.Header.IsSetCrc())
			} else {
				require.False(t, page.Header.IsSetCrc())
			}
		})
	}
}

func TestDictRecToDictPageWithOption_EncodeError(t *testing.T) {
	dictRec := NewDictRec(format.Type_INT32)
	dictRec.DictSlice = []any{"wrong type"}

	_, _, err := DictRecToDictPageWithOption(dictRec, PageWriteOption{
		CompressType: format.CompressionCodec_UNCOMPRESSED,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "compress dictionary page")
}

func TestScanDictPageValues_RequiredNil(t *testing.T) {
	table := &Table{
		Schema: &format.SchemaElement{
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		Values:             []any{nil},
		DefinitionLevels:   []int32{0},
		MaxDefinitionLevel: 0,
	}
	dictRec := NewDictRec(format.Type_INT32)
	funcTable, _ := common.FindFuncTable(common.ToPtr(format.Type_INT32), nil, nil)

	_, err := scanDictPageValues(table, dictRec, 0, 1024, false, funcTable)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil value encountered for REQUIRED field")

	optTable := &Table{
		Schema: &format.SchemaElement{
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
		},
		Values:             []any{nil},
		DefinitionLevels:   []int32{1},
		MaxDefinitionLevel: 1,
	}
	_, err = scanDictPageValues(optTable, NewDictRec(format.Type_INT32), 0, 1024, false, funcTable)
	require.ErrorContains(t, err, "nil value encountered at max definition level")

	belowMaxDL := &Table{
		Schema: &format.SchemaElement{
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
		},
		Values:             []any{int32(-999), int32(10), int32(20)},
		DefinitionLevels:   []int32{0, 1, 1},
		RepetitionLevels:   []int32{0, 0, 0},
		MaxDefinitionLevel: 1,
	}
	res, err := scanDictPageValues(belowMaxDL, NewDictRec(format.Type_INT32), 0, 1024, false, funcTable)
	require.NoError(t, err)
	require.Equal(t, int32(10), res.minVal)
	require.Equal(t, int32(20), res.maxVal)
	require.Equal(t, int64(1), res.nullCount)
}

func TestFloatDictionaryLookupAllocations(t *testing.T) {
	for _, tc := range []struct {
		typ   format.Type
		value any
	}{
		{format.Type_FLOAT, float32(1.5)},
		{format.Type_DOUBLE, 1.5},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			dict := NewDictRec(tc.typ)
			_, ok, err := dict.tryLookupOrInsert(tc.value)
			require.NoError(t, err)
			require.True(t, ok)
			allocs := testing.AllocsPerRun(100, func() {
				_, _, _ = dict.tryLookupOrInsert(tc.value)
			})
			require.Zero(t, allocs)
		})
	}
}

func TestFloatDictionaryRollback(t *testing.T) {
	for _, tc := range []struct {
		typ                               format.Type
		zero, negativeZero, nan, otherNaN any
	}{
		{format.Type_FLOAT, float32(0), float32(math.Copysign(0, -1)), math.Float32frombits(0x7fc00001), math.Float32frombits(0x7fc00002)},
		{format.Type_DOUBLE, 0.0, math.Copysign(0, -1), math.Float64frombits(0x7ff8000000000001), math.Float64frombits(0x7ff8000000000002)},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			dict := NewDictRec(tc.typ)
			insert := func(value any, want int32) {
				t.Helper()
				index, ok, err := dict.tryLookupOrInsert(value)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, want, index)
			}
			insert(tc.zero, 0)
			size := dict.size
			insert(tc.negativeZero, 1)
			insert(tc.nan, 2)
			insert(tc.nan, 2)
			insert(tc.otherNaN, 3)
			dict.rollback(1, size)
			require.Len(t, dict.DictMap, 1)
			insert(tc.zero, 0)
			insert(tc.nan, 1)
			insert(tc.negativeZero, 2)
		})
	}
}

func TestTryLookupOrInsert_ExistingValue(t *testing.T) {
	dictRec := NewDictRec(format.Type_INT32)
	idx1, ok, err := dictRec.tryLookupOrInsert(int32(42))
	require.NoError(t, err)
	require.True(t, ok)
	idx2, ok, err := dictRec.tryLookupOrInsert(int32(42))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, idx1, idx2)
	require.Len(t, dictRec.DictSlice, 1)

	_, ok, err = NewDictRec(format.Type_INT32).tryLookupOrInsert("wrong type")
	require.Error(t, err)
	require.False(t, ok)
}

func TestScanDictPageValues_OptionalNull(t *testing.T) {
	table := &Table{
		Schema: &format.SchemaElement{
			RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
		},
		Values:             []any{int32(1), nil, int32(1)},
		DefinitionLevels:   []int32{1, 0, 1},
		MaxDefinitionLevel: 1,
	}
	dictRec := NewDictRec(format.Type_INT32)
	funcTable, _ := common.FindFuncTable(common.ToPtr(format.Type_INT32), nil, nil)

	res, err := scanDictPageValues(table, dictRec, 0, 1024, false, funcTable)
	require.NoError(t, err)
	require.Equal(t, int32(2), res.numValues)
	require.Equal(t, int64(1), res.nullCount)
	// The repeated value 1 must reuse the same dictionary index.
	require.Len(t, dictRec.DictSlice, 1)
}

func TestScanDictPageValues_SizePastInt32(t *testing.T) {
	table := &Table{
		Schema:           &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)},
		Values:           []any{int32(1), int32(2), int32(3)},
		DefinitionLevels: []int32{0, 0, 0},
		RepetitionLevels: []int32{0, 0, 0},
	}
	// An int32 running size would wrap negative after the second value and never end the page.
	funcTable := &sizeFuncTable{sizes: []int64{math.MaxInt32 - 1, 2, 1}}

	res, err := scanDictPageValues(table, NewDictRec(format.Type_INT32), 0, math.MaxInt32, false, funcTable)
	require.NoError(t, err)
	require.Equal(t, 2, res.endIdx)
	require.Equal(t, int64(math.MaxInt32)+1, res.size)
}

func TestDictPageCompress_CompressError(t *testing.T) {
	page := NewDataPage()
	page.DataTable = &Table{Values: []any{int32(1)}}
	page.Schema = &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)}

	_, err := page.dictPageCompress(format.CompressionCodec(9999), format.Type_INT32, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "compress dictionary buffer")
}

func TestScanDictPageValues_OmitStats(t *testing.T) {
	table := &Table{
		Schema: &format.SchemaElement{
			RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
		},
		Values:             []any{int32(1), int32(2)},
		DefinitionLevels:   []int32{1, 1},
		MaxDefinitionLevel: 1,
	}
	dictRec := NewDictRec(format.Type_INT32)
	funcTable, _ := common.FindFuncTable(common.ToPtr(format.Type_INT32), nil, nil)

	res, err := scanDictPageValues(table, dictRec, 0, 1024, true, funcTable)
	require.NoError(t, err)
	require.Equal(t, int32(2), res.numValues)
}

// wkbPointAt spells a little-endian 2D WKB point.
func wkbPointAt(x, y float64) string {
	b := []byte{0x01}
	b = binary.LittleEndian.AppendUint32(b, 1)
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
	return string(binary.LittleEndian.AppendUint64(b, math.Float64bits(y)))
}

func geospatialTable(values []any) *Table {
	defLevels := make([]int32, len(values))
	repLevels := make([]int32, len(values))
	for i := range defLevels {
		defLevels[i] = 1
	}
	return &Table{
		Schema: &format.SchemaElement{
			Type:        common.ToPtr(format.Type_BYTE_ARRAY),
			Name:        "geo",
			LogicalType: &format.LogicalType{GEOMETRY: format.NewGeometryType()},
		},
		Values:             values,
		DefinitionLevels:   defLevels,
		RepetitionLevels:   repLevels,
		MaxDefinitionLevel: 1,
		Info:               &schema.Tag{},
	}
}

// TestDictPageGeospatialStatisticsMatchPlain pins that statistics do not depend on encoding.
func TestDictPageGeospatialStatisticsMatchPlain(t *testing.T) {
	// A dictionary page left DataTable.Values nil and never measured them, so this column
	// carried no box and no type list, and min/max the plain path withholds.
	values := []any{wkbPointAt(-170, -80), wkbPointAt(10.5, 20.3), wkbPointAt(30, 40)}
	opt := PageWriteOption{PageSize: 1024, CompressType: format.CompressionCodec_UNCOMPRESSED}

	dictPages, _, err := TableToDictDataPagesWithOption(NewDictRec(format.Type_BYTE_ARRAY), geospatialTable(values), opt)
	require.NoError(t, err)
	require.NotEmpty(t, dictPages)

	plainPages, _, err := TableToDataPagesWithOption(geospatialTable(values), opt)
	require.NoError(t, err)
	require.NotEmpty(t, plainPages)

	dictBBox, dictTypes := aggregateGeospatialStatistics(dictPages)
	plainBBox, plainTypes := aggregateGeospatialStatistics(plainPages)

	require.NotNil(t, dictBBox)
	require.Equal(t, plainBBox, dictBBox)
	require.Equal(t, plainTypes, dictTypes)
	require.Equal(t, -170.0, dictBBox.Xmin)
	require.Equal(t, 30.0, dictBBox.Xmax)

	// A geospatial column carries no min/max, whichever encoding wrote it.
	for _, page := range dictPages {
		require.Nil(t, page.MinVal)
		require.Nil(t, page.MaxVal)
	}
}

// TestDictPageGeospatialUnreadableWithdrawsBounds checks that an unreadable value withdraws a
// dictionary page's box, as #437 does for plain pages.
func TestDictPageGeospatialUnreadableWithdrawsBounds(t *testing.T) {
	values := []any{wkbPointAt(-170, -80), "not-wkb-at-all"}
	opt := PageWriteOption{PageSize: 1024, CompressType: format.CompressionCodec_UNCOMPRESSED}

	pages, _, err := TableToDictDataPagesWithOption(NewDictRec(format.Type_BYTE_ARRAY), geospatialTable(values), opt)
	require.NoError(t, err)
	require.NotEmpty(t, pages)

	bbox, _ := aggregateGeospatialStatistics(pages)
	require.Nil(t, bbox)
	for _, page := range pages {
		require.True(t, page.GeospatialBoundsUnknown)
	}
}

// TestDictPageGeospatialAcrossDictionaryFallback covers the transition #438 describes.
func TestDictPageGeospatialAcrossDictionaryFallback(t *testing.T) {
	// The dictionary fills part way, so plain pages follow the dictionary ones; the far-away
	// first point shows whether a box excludes it.
	values := []any{wkbPointAt(-170, -80), wkbPointAt(10.5, 20.3), wkbPointAt(30, 40)}

	// One encoded value is 25 bytes, so the limit admits the first and refuses the second,
	// and a one-byte page budget ends the page before that happens.
	dictRec := NewDictRecWithLimit(format.Type_BYTE_ARRAY, 30)
	opt := PageWriteOption{PageSize: 1, CompressType: format.CompressionCodec_UNCOMPRESSED}

	pages, _, err := TableToDictDataPagesWithOption(dictRec, geospatialTable(values), opt)
	require.NoError(t, err)
	require.Greater(t, len(pages), 1, "expected a dictionary page and plain fallback pages")
	require.True(t, dictRec.full, "the dictionary should have filled part way through")

	bbox, geoTypes := aggregateGeospatialStatistics(pages)
	require.NotNil(t, bbox)
	require.Equal(t, []int32{1}, geoTypes)
	require.Equal(t, -170.0, bbox.Xmin, "the box must cover the value on the dictionary page")
	require.Equal(t, -80.0, bbox.Ymin)
	require.Equal(t, 30.0, bbox.Xmax)
	require.Equal(t, 40.0, bbox.Ymax)
}

// TestDictPageIntervalHasNoMinMax checks that dictionary pages, like plain ones, write no bounds
// for INTERVAL, whose sort order is undefined.
func TestDictPageIntervalHasNoMinMax(t *testing.T) {
	interval := func(b ...byte) string {
		v := make([]byte, 12)
		copy(v, b)
		return string(v)
	}
	table := &Table{
		Schema: &format.SchemaElement{
			Type:          common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
			TypeLength:    common.ToPtr(int32(12)),
			Name:          "iv",
			ConvertedType: common.ToPtr(format.ConvertedType_INTERVAL),
		},
		Values:             []any{interval(1), interval(2), interval(3)},
		DefinitionLevels:   []int32{1, 1, 1},
		RepetitionLevels:   []int32{0, 0, 0},
		MaxDefinitionLevel: 1,
		Info:               &schema.Tag{},
	}
	opt := PageWriteOption{PageSize: 1024, CompressType: format.CompressionCodec_UNCOMPRESSED}

	dictPages, _, err := TableToDictDataPagesWithOption(NewDictRec(format.Type_FIXED_LEN_BYTE_ARRAY), table, opt)
	require.NoError(t, err)
	require.NotEmpty(t, dictPages)
	for _, page := range dictPages {
		require.Nil(t, page.MinVal)
		require.Nil(t, page.MaxVal)
		require.NotNil(t, page.NullCount)
	}
}

// byteArrayTable builds a flat BYTE_ARRAY column over values.
func dictByteArrayTable(values []any) *Table {
	defLevels := make([]int32, len(values))
	for i, v := range values {
		if v != nil {
			defLevels[i] = 1
		}
	}
	return &Table{
		Schema:             &format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY), Name: "s"},
		Values:             values,
		DefinitionLevels:   defLevels,
		RepetitionLevels:   make([]int32, len(values)),
		MaxDefinitionLevel: 1,
		Info:               &schema.Tag{},
	}
}

func sumPageByteArrayBytes(t *testing.T, pages []*Page) int64 {
	t.Helper()
	var sum int64
	for _, page := range pages {
		require.NotNil(t, page.UnencodedByteArrayDataBytes, "every data page reports its own total")
		sum += *page.UnencodedByteArrayDataBytes
	}
	return sum
}

// TestDictPageUnencodedByteArrayDataBytes covers the statistic a dictionary page used to
// measure over a nil DataTable.Values and publish as a confident zero.
func TestDictPageUnencodedByteArrayDataBytes(t *testing.T) {
	tests := []struct {
		name      string
		values    []any
		pageSize  int32
		pageVer   int32
		wantTotal int64
	}{
		// The spec's own example: the count is per occurrence, not per dictionary entry,
		// so a repeated value is counted each time it appears.
		{"repeated value", []any{"a", "a", "bc", "cde"}, 1024, 0, 7},
		{"distinct values", []any{"aaaa", "bbbb", "cccc"}, 1024, 0, 12},
		{"nulls are not counted", []any{"aaaa", nil, "bb"}, 1024, 0, 6},
		// A one-byte budget ends every page after a value, so the slice offsets that
		// attribute bytes to a page are exercised rather than assumed.
		{"one value per page", []any{"a", "a", "bc", "cde"}, 1, 0, 7},
		{"data page v2", []any{"a", "a", "bc", "cde"}, 1, 2, 7},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opt := PageWriteOption{PageSize: tt.pageSize, CompressType: format.CompressionCodec_UNCOMPRESSED, DataPageVersion: tt.pageVer}

			dictPages, _, err := TableToDictDataPagesWithOption(NewDictRec(format.Type_BYTE_ARRAY), dictByteArrayTable(tt.values), opt)
			require.NoError(t, err)
			plainPages, _, err := TableToDataPagesWithOption(dictByteArrayTable(tt.values), opt)
			require.NoError(t, err)

			require.Equal(t, tt.wantTotal, sumPageByteArrayBytes(t, plainPages))
			require.Equal(t, tt.wantTotal, sumPageByteArrayBytes(t, dictPages))
			// Only the chunk total reaches the file, but agreeing page by page is what
			// shows the bytes are attributed to the page that holds them.
			require.Equal(t, len(plainPages), len(dictPages))
			for i := range dictPages {
				require.Equal(t, *plainPages[i].UnencodedByteArrayDataBytes, *dictPages[i].UnencodedByteArrayDataBytes, "page %d", i)
			}
		})
	}
}

// TestDictPageUnencodedByteArrayDataBytesInChunk asserts the field the reader actually sees,
// which aggregateSizeStatistics builds a step after the per-page totals.
func TestDictPageUnencodedByteArrayDataBytesInChunk(t *testing.T) {
	values := []any{"a", "a", "bc", "cde"}
	opt := PageWriteOption{PageSize: 1, CompressType: format.CompressionCodec_UNCOMPRESSED}

	dictRec := NewDictRec(format.Type_BYTE_ARRAY)
	dataPages, _, err := TableToDictDataPagesWithOption(dictRec, dictByteArrayTable(values), opt)
	require.NoError(t, err)
	require.Greater(t, len(dataPages), 1, "the page budget should have split the column")

	dictPage, _, err := DictRecToDictPageWithOption(dictRec, opt)
	require.NoError(t, err)

	// The dictionary page carries no total of its own and sits outside the window the
	// aggregation reads, so the chunk counts each value's bytes once, not the entries too.
	require.Nil(t, dictPage.UnencodedByteArrayDataBytes)

	chunk, err := PagesToDictChunk(append([]*Page{dictPage}, dataPages...))
	require.NoError(t, err)

	size := chunk.ChunkHeader.MetaData.SizeStatistics
	require.NotNil(t, size)
	require.NotNil(t, size.UnencodedByteArrayDataBytes)
	require.Equal(t, int64(7), *size.UnencodedByteArrayDataBytes)
}

// TestDictPageUnencodedByteArrayDataBytesAcrossFallback covers the seam where the dictionary
// fills part way through, so the chunk holds dictionary pages and then plain ones.
func TestDictPageUnencodedByteArrayDataBytesAcrossFallback(t *testing.T) {
	values := []any{"aaaa", "bbbb", "cccc"}
	opt := PageWriteOption{PageSize: 1, CompressType: format.CompressionCodec_UNCOMPRESSED}

	// One encoded value is 8 bytes, so the limit admits the first and refuses the second.
	dictRec := NewDictRecWithLimit(format.Type_BYTE_ARRAY, 10)
	pages, _, err := TableToDictDataPagesWithOption(dictRec, dictByteArrayTable(values), opt)
	require.NoError(t, err)
	require.True(t, dictRec.full, "the dictionary should have filled part way through")

	require.Equal(t, int64(12), sumPageByteArrayBytes(t, pages))
}

// TestDictPageUnencodedByteArrayDataBytesRepeated covers a repeated column, whose pages run to
// row boundaries in uneven ranges that the histogram's slice must follow.
func TestDictPageUnencodedByteArrayDataBytesRepeated(t *testing.T) {
	// Two rows: ["a", "bc"] and ["cde"].
	table := func() *Table {
		return &Table{
			Schema:             &format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY), Name: "s"},
			Values:             []any{"a", "bc", "cde"},
			DefinitionLevels:   []int32{1, 1, 1},
			RepetitionLevels:   []int32{0, 1, 0},
			MaxDefinitionLevel: 1,
			MaxRepetitionLevel: 1,
			Info:               &schema.Tag{},
		}
	}
	opt := PageWriteOption{PageSize: 1, CompressType: format.CompressionCodec_UNCOMPRESSED}

	dictPages, _, err := TableToDictDataPagesWithOption(NewDictRec(format.Type_BYTE_ARRAY), table(), opt)
	require.NoError(t, err)
	plainPages, _, err := TableToDataPagesWithOption(table(), opt)
	require.NoError(t, err)

	require.Equal(t, int64(6), sumPageByteArrayBytes(t, plainPages))
	require.Equal(t, int64(6), sumPageByteArrayBytes(t, dictPages))
	require.Equal(t, len(plainPages), len(dictPages))
	for i := range dictPages {
		require.Equal(t, *plainPages[i].UnencodedByteArrayDataBytes, *dictPages[i].UnencodedByteArrayDataBytes, "page %d", i)
		require.Equal(t, plainPages[i].NumRows, dictPages[i].NumRows, "page %d rows", i)
	}
}

func TestScanDictPageValues_LargeElement(t *testing.T) {
	for _, omitStats := range []bool{false, true} {
		name := "with-stats"
		if omitStats {
			name = "omit-stats"
		}
		t.Run(name, func(t *testing.T) {
			table := &Table{
				Schema:           &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)},
				Values:           []any{int32(1), int32(2)},
				DefinitionLevels: []int32{0, 0},
				RepetitionLevels: []int32{0, 0},
			}
			// Simulate an oversized element without allocating a multi-gigabyte value.
			funcTable := &sizeFuncTable{sizes: []int64{int64(math.MaxInt32) + 1, 1}}
			res, err := scanDictPageValues(table, NewDictRec(format.Type_INT32), 0, math.MaxInt32, omitStats, funcTable)
			require.NoError(t, err)
			require.Equal(t, 1, res.endIdx)
			require.Equal(t, int64(math.MaxInt32)+1, res.size)
		})
	}
}

func TestDictRecSnapshotAndRestore(t *testing.T) {
	d := NewDictRecWithLimit(format.Type_BYTE_ARRAY, 1024)
	_, ok, err := d.tryLookupOrInsert("alpha")
	require.NoError(t, err)
	require.True(t, ok)

	snap := d.Snapshot()
	_, ok, err = d.tryLookupOrInsert("beta")
	require.NoError(t, err)
	require.True(t, ok)
	d.full = true
	require.Len(t, d.DictSlice, 2)

	d.Restore(snap)
	require.Equal(t, []any{"alpha"}, d.DictSlice)
	require.False(t, d.full)
	_, exists := d.DictMap["beta"]
	require.False(t, exists)
}
