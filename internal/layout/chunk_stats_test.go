package layout

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/types"
)

// TestPopulateStatistics_EncodeErrors covers the min and max encoding errors for a value whose Go
// type does not match the column.
func TestPopulateStatistics_EncodeErrors(t *testing.T) {
	schema := &format.SchemaElement{Type: common.ToPtr(format.Type_INT32)}

	t.Run("max_encode_error", func(t *testing.T) {
		meta := format.NewColumnMetaData()
		// maxVal is a string but the type is INT32, so WritePlain fails.
		err := populateStatistics(meta, schema, int32(1), "not-an-int", 0, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "encode chunk max statistic")
	})

	t.Run("min_encode_error", func(t *testing.T) {
		meta := format.NewColumnMetaData()
		// maxVal is valid INT32, but minVal is a string, so the min encode fails.
		err := populateStatistics(meta, schema, "not-an-int", int32(1), 0, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "encode chunk min statistic")
	})
}

// TestAggregatePageMetrics_EncodingsSorted checks that Encodings, gathered through a map, comes out
// sorted every time, so identical input writes identical files.
func TestAggregatePageMetrics_EncodingsSorted(t *testing.T) {
	makePages := func() []*Page {
		dictPage := NewDictPage()
		dictPage.Header.DictionaryPageHeader = &format.DictionaryPageHeader{
			Encoding: format.Encoding_PLAIN,
		}

		dataPage := NewDataPage()
		dataPage.Header.DataPageHeader = &format.DataPageHeader{
			NumValues:               1,
			Encoding:                format.Encoding_RLE_DICTIONARY,
			DefinitionLevelEncoding: format.Encoding_RLE,
			RepetitionLevelEncoding: format.Encoding_BIT_PACKED,
		}

		return []*Page{dictPage, dataPage}
	}

	want := []format.Encoding{
		format.Encoding_PLAIN,
		format.Encoding_RLE,
		format.Encoding_BIT_PACKED,
		format.Encoding_RLE_DICTIONARY,
	}

	// Run repeatedly so randomized map iteration order is exercised; the result
	// must be identical and sorted every time.
	for range 100 {
		_, _, _, _, _, _, encodings := aggregatePageMetrics(makePages(), 0, nil, true)
		require.Equal(t, want, encodings)
	}
}

// pageBounds is a page's bounds spanning x [xmin, xmax] and y [ymin, ymax].
func pageBounds(xmin, xmax, ymin, ymax float64) *types.BoundingBoxCalculator {
	bounds := types.NewBoundingBoxCalculator()
	bounds.AddPoint(xmin, ymin)
	bounds.AddPoint(xmax, ymax)
	return bounds
}

func TestAggregateGeospatialStatistics(t *testing.T) {
	t.Run("single_page_with_stats", func(t *testing.T) {
		page := &Page{
			GeospatialBounds: pageBounds(0.0, 10.0, 5.0, 15.0),
			GeospatialTypes:  []int32{1, 2}, // Point, LineString
		}
		pages := []*Page{page}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.NotNil(t, bbox)
		require.Equal(t, 0.0, bbox.Xmin)
		require.Equal(t, 10.0, bbox.Xmax)
		require.Equal(t, 5.0, bbox.Ymin)
		require.Equal(t, 15.0, bbox.Ymax)
		require.Len(t, geoTypes, 2)
		require.Contains(t, geoTypes, int32(1)) // Point
		require.Contains(t, geoTypes, int32(2)) // LineString
	})

	t.Run("multiple_pages_with_stats", func(t *testing.T) {
		page1 := &Page{
			GeospatialBounds: pageBounds(0.0, 10.0, 0.0, 10.0),
			GeospatialTypes:  []int32{1}, // Point
		}
		page2 := &Page{
			GeospatialBounds: pageBounds(5.0, 20.0, -5.0, 5.0),
			GeospatialTypes:  []int32{2, 3}, // LineString, Polygon
		}
		pages := []*Page{page1, page2}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.NotNil(t, bbox)
		require.Equal(t, 0.0, bbox.Xmin)  // Min from page1
		require.Equal(t, 20.0, bbox.Xmax) // Max from page2
		require.Equal(t, -5.0, bbox.Ymin) // Min from page2
		require.Equal(t, 10.0, bbox.Ymax) // Max from page1
		require.Len(t, geoTypes, 3)
		require.Contains(t, geoTypes, int32(1)) // Point from page1
		require.Contains(t, geoTypes, int32(2)) // LineString from page2
		require.Contains(t, geoTypes, int32(3)) // Polygon from page2
	})

	t.Run("pages_with_overlapping_geometry_types", func(t *testing.T) {
		page1 := &Page{
			GeospatialBounds: pageBounds(0.0, 10.0, 0.0, 10.0),
			GeospatialTypes:  []int32{1, 2}, // Point, LineString
		}
		page2 := &Page{
			GeospatialBounds: pageBounds(5.0, 15.0, 5.0, 15.0),
			GeospatialTypes:  []int32{1, 3}, // Point (duplicate), Polygon
		}
		pages := []*Page{page1, page2}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.NotNil(t, bbox)
		require.Equal(t, 0.0, bbox.Xmin)
		require.Equal(t, 15.0, bbox.Xmax)
		require.Equal(t, 0.0, bbox.Ymin)
		require.Equal(t, 15.0, bbox.Ymax)
		require.Len(t, geoTypes, 3)             // Should deduplicate Point type
		require.Contains(t, geoTypes, int32(1)) // Point
		require.Contains(t, geoTypes, int32(2)) // LineString
		require.Contains(t, geoTypes, int32(3)) // Polygon
	})

	t.Run("empty_pages_list", func(t *testing.T) {
		pages := []*Page{}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.Nil(t, bbox)
		require.Nil(t, geoTypes)
	})

	t.Run("pages_without_geospatial_stats", func(t *testing.T) {
		page1 := &Page{} // No geospatial stats
		page2 := &Page{
			GeospatialBounds: nil, // Explicitly nil bbox
		}
		pages := []*Page{page1, page2}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.Nil(t, bbox)
		require.Nil(t, geoTypes)
	})

	t.Run("mixed_pages_some_with_stats", func(t *testing.T) {
		page1 := &Page{} // No geospatial stats
		page2 := &Page{
			GeospatialBounds: pageBounds(10.0, 20.0, 10.0, 20.0),
			GeospatialTypes:  []int32{3}, // Polygon
		}
		page3 := &Page{
			GeospatialBounds: nil, // Nil bbox
		}
		pages := []*Page{page1, page2, page3}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.NotNil(t, bbox)
		require.Equal(t, 10.0, bbox.Xmin)
		require.Equal(t, 20.0, bbox.Xmax)
		require.Equal(t, 10.0, bbox.Ymin)
		require.Equal(t, 20.0, bbox.Ymax)
		require.Equal(t, []int32{3}, geoTypes)
	})

	t.Run("pages_with_nil_pointers", func(t *testing.T) {
		page1 := &Page{
			GeospatialBounds: pageBounds(0.0, 5.0, 0.0, 5.0),
			GeospatialTypes:  []int32{1},
		}
		pages := []*Page{nil, page1, nil}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.NotNil(t, bbox)
		require.Equal(t, 0.0, bbox.Xmin)
		require.Equal(t, 5.0, bbox.Xmax)
		require.Equal(t, 0.0, bbox.Ymin)
		require.Equal(t, 5.0, bbox.Ymax)
		require.Equal(t, []int32{1}, geoTypes)
	})

	t.Run("negative_coordinates", func(t *testing.T) {
		page := &Page{
			GeospatialBounds: pageBounds(-180.0, -170.0, -90.0, -80.0),
			GeospatialTypes:  []int32{1},
		}
		pages := []*Page{page}

		bbox, geoTypes := aggregateGeospatialStatistics(pages)

		require.NotNil(t, bbox)
		require.Equal(t, -180.0, bbox.Xmin)
		require.Equal(t, -170.0, bbox.Xmax)
		require.Equal(t, -90.0, bbox.Ymin)
		require.Equal(t, -80.0, bbox.Ymax)
		require.Equal(t, []int32{1}, geoTypes)
	})
}

func TestAggregateGeospatialStatisticsAcrossPages(t *testing.T) {
	nan := math.NaN()
	tests := map[string]struct {
		values []any
		want   *format.BoundingBox
	}{
		"x_only_page":         {values: []any{wkbPointAt(100, nan), wkbPointAt(1, 2)}, want: &format.BoundingBox{Xmin: 1, Xmax: 100, Ymin: 2, Ymax: 2}},
		"y_only_page":         {values: []any{wkbPointAt(1, 2), wkbPointAt(nan, -50)}, want: &format.BoundingBox{Xmin: 1, Xmax: 1, Ymin: -50, Ymax: 2}},
		"complementary_pages": {values: []any{wkbPointAt(1, nan), wkbPointAt(nan, 2)}, want: &format.BoundingBox{Xmin: 1, Xmax: 1, Ymin: 2, Ymax: 2}},
		"empty_point_pages":   {values: []any{wkbPointAt(nan, nan), wkbPointAt(1, 2), wkbPointAt(nan, nan)}, want: &format.BoundingBox{Xmin: 1, Xmax: 1, Ymin: 2, Ymax: 2}},
		"only_empty_points":   {values: []any{wkbPointAt(nan, nan), wkbPointAt(nan, nan)}},
		"only_x":              {values: []any{wkbPointAt(1, nan), wkbPointAt(3, nan)}},
	}
	// A one-byte page size puts every value on a page of its own.
	opt := PageWriteOption{PageSize: 1, CompressType: format.CompressionCodec_UNCOMPRESSED}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			plain, _, err := TableToDataPagesWithOption(geospatialTable(tc.values), opt)
			require.NoError(t, err)
			dict, _, err := TableToDictDataPagesWithOption(NewDictRec(format.Type_BYTE_ARRAY), geospatialTable(tc.values), opt)
			require.NoError(t, err)
			for encoding, pages := range map[string][]*Page{"plain": plain, "dictionary": dict} {
				require.Len(t, pages, len(tc.values), encoding)
				bbox, geoTypes := aggregateGeospatialStatistics(pages)
				require.Equal(t, tc.want, bbox, encoding)
				require.Equal(t, []int32{1}, geoTypes, encoding)
			}
		})
	}
}

func TestAggregateSizeStatistics(t *testing.T) {
	tests := map[string]struct {
		pages         []*Page
		statsStartIdx int
		wantNil       bool
		wantDefHist   []int64
		wantRepHist   []int64
		wantByteBytes *int64
	}{
		"all_nil_returns_nil": {
			pages:         []*Page{{}, {}},
			statsStartIdx: 0,
			wantNil:       true,
		},
		"nil_page_skipped": {
			pages: []*Page{
				nil,
				{DefinitionLevelHistogram: []int64{2, 3}},
			},
			statsStartIdx: 0,
			wantDefHist:   []int64{2, 3},
		},
		"definition_histogram_aggregated": {
			pages: []*Page{
				{DefinitionLevelHistogram: []int64{1, 4}},
				{DefinitionLevelHistogram: []int64{2, 3}},
			},
			statsStartIdx: 0,
			wantDefHist:   []int64{3, 7},
		},
		"repetition_histogram_aggregated": {
			pages: []*Page{
				{RepetitionLevelHistogram: []int64{5, 2}},
				{RepetitionLevelHistogram: []int64{3, 1}},
			},
			statsStartIdx: 0,
			wantRepHist:   []int64{8, 3},
		},
		"byte_array_bytes_aggregated": {
			pages: []*Page{
				{UnencodedByteArrayDataBytes: common.ToPtr(int64(100))},
				{UnencodedByteArrayDataBytes: common.ToPtr(int64(200))},
			},
			statsStartIdx: 0,
			wantByteBytes: common.ToPtr(int64(300)),
		},
		"stats_start_idx_skips_dict_page": {
			pages: []*Page{
				{DefinitionLevelHistogram: []int64{99, 99}}, // dict page, should be skipped
				{DefinitionLevelHistogram: []int64{1, 2}},
			},
			statsStartIdx: 1,
			wantDefHist:   []int64{1, 2},
		},
		"all_three_combined": {
			pages: []*Page{
				{
					DefinitionLevelHistogram:    []int64{1, 4},
					RepetitionLevelHistogram:    []int64{3, 2},
					UnencodedByteArrayDataBytes: common.ToPtr(int64(50)),
				},
				{
					DefinitionLevelHistogram:    []int64{2, 3},
					RepetitionLevelHistogram:    []int64{4, 1},
					UnencodedByteArrayDataBytes: common.ToPtr(int64(75)),
				},
			},
			statsStartIdx: 0,
			wantDefHist:   []int64{3, 7},
			wantRepHist:   []int64{7, 3},
			wantByteBytes: common.ToPtr(int64(125)),
		},
		"empty_pages_slice": {
			pages:         []*Page{},
			statsStartIdx: 0,
			wantNil:       true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			result := aggregateSizeStatistics(tt.pages, tt.statsStartIdx)
			if tt.wantNil {
				require.Nil(t, result)
				return
			}
			require.NotNil(t, result)
			require.Equal(t, tt.wantDefHist, result.DefinitionLevelHistogram)
			require.Equal(t, tt.wantRepHist, result.RepetitionLevelHistogram)
			if tt.wantByteBytes == nil {
				require.Nil(t, result.UnencodedByteArrayDataBytes)
			} else {
				require.NotNil(t, result.UnencodedByteArrayDataBytes)
				require.Equal(t, *tt.wantByteBytes, *result.UnencodedByteArrayDataBytes)
			}
		})
	}
}

// TestAggregateGeospatialStatisticsUnknownBounds checks that a page with unreadable bounds drops
// the chunk's box, which would skip matching rows, but keeps its types.
func TestAggregateGeospatialStatisticsUnknownBounds(t *testing.T) {
	measured := &Page{
		GeospatialBounds: pageBounds(0, 10, 0, 10),
		GeospatialTypes:  []int32{1},
	}
	unreadable := &Page{GeospatialTypes: []int32{1001}, GeospatialBoundsUnknown: true}
	allNull := &Page{}

	bbox, geoTypes := aggregateGeospatialStatistics([]*Page{measured, unreadable, allNull})
	require.Nil(t, bbox)
	require.Equal(t, []int32{1, 1001}, geoTypes)

	// A page with unreadable types withholds the chunk's list too, which the format
	// spells as an empty list.
	unknownTypes := &Page{
		GeospatialBounds:        pageBounds(0, 1, 0, 1),
		GeospatialBoundsUnknown: true,
		GeospatialTypesUnknown:  true,
	}
	bbox, geoTypes = aggregateGeospatialStatistics([]*Page{measured, unknownTypes})
	require.Nil(t, bbox)
	require.Empty(t, geoTypes)
	require.NotNil(t, geoTypes)

	// Without that page the box comes back, and the page with nothing to measure does
	// not withhold it.
	bbox, geoTypes = aggregateGeospatialStatistics([]*Page{measured, allNull})
	require.NotNil(t, bbox)
	require.Equal(t, []float64{0, 10, 0, 10}, []float64{bbox.Xmin, bbox.Xmax, bbox.Ymin, bbox.Ymax})
	require.Equal(t, []int32{1}, geoTypes)
}

// TestAggregateSizeStatisticsWithholdsPartialByteArrayTotal pins that a chunk reports a byte-array
// total only when every page has one, rather than an understated sum.
func TestAggregateSizeStatisticsWithholdsPartialByteArrayTotal(t *testing.T) {
	page := func(bytes *int64) *Page {
		p := NewDataPage()
		p.Schema = &format.SchemaElement{Type: common.ToPtr(format.Type_BYTE_ARRAY), Name: "s"}
		p.UnencodedByteArrayDataBytes = bytes
		return p
	}
	n := func(v int64) *int64 { return &v }

	t.Run("every page measured", func(t *testing.T) {
		stats := aggregateSizeStatistics([]*Page{page(n(10)), page(n(20))}, 0)
		require.NotNil(t, stats.UnencodedByteArrayDataBytes)
		require.Equal(t, int64(30), *stats.UnencodedByteArrayDataBytes)
	})

	// These pages carry no histograms either, so withholding the total leaves nothing to
	// report and the whole SizeStatistics is omitted.
	t.Run("one page unmeasured", func(t *testing.T) {
		require.Nil(t, aggregateSizeStatistics([]*Page{page(n(10)), page(nil), page(n(20))}, 0))
	})

	// What a column of any other physical type looks like here: the aggregation never reads
	// the schema, so a type that has no byte-array total is simply every page reporting none.
	t.Run("no page measured", func(t *testing.T) {
		require.Nil(t, aggregateSizeStatistics([]*Page{page(nil), page(nil)}, 0))
	})

	t.Run("a nil page", func(t *testing.T) {
		require.Nil(t, aggregateSizeStatistics([]*Page{page(n(10)), nil, page(n(20))}, 0))
	})
}
