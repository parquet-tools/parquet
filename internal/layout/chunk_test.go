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

func TestDecodeDictChunk(t *testing.T) {
	// Create a chunk with dictionary and data pages
	dictPage := NewDictPage()
	dictPage.Schema = &format.SchemaElement{
		Type: common.ToPtr(format.Type_INT32),
		Name: "test_col",
	}
	dictPage.Info = &schema.Tag{}
	dictPage.DataTable = &Table{
		Values: []any{int32(10), int32(20), int32(30)},
	}

	dataPage := NewDataPage()
	dataPage.Schema = dictPage.Schema
	dataPage.Info = &schema.Tag{}
	dataPage.DataTable = &Table{
		Values: []any{int64(0), int64(2), int64(1)}, // indices into dictionary
	}

	chunk := &Chunk{
		Pages: []*Page{dictPage, dataPage},
	}

	// This should decode the dictionary indices to actual values
	DecodeDictChunk(chunk)

	require.Equal(t, 1, len(chunk.Pages))
	require.Equal(t, 3, len(chunk.Pages[0].DataTable.Values))
	require.Equal(t, int32(10), chunk.Pages[0].DataTable.Values[0])
}

func TestPagesToChunk(t *testing.T) {
	tests := []struct {
		name          string
		setupPages    func() []*Page
		errMsg        string
		expectedPages int
		checkChunk    func(t *testing.T, chunk *Chunk)
	}{
		{
			name: "multiple_data_pages",
			setupPages: func() []*Page {
				// Create test pages
				page1 := NewDataPage()
				page1.Schema = &format.SchemaElement{
					Type: common.ToPtr(format.Type_INT32),
					Name: "test_col",
				}
				page1.Info = &schema.Tag{}
				page1.MaxVal = int32(10)
				page1.MinVal = int32(1)
				nullCount := int64(0)
				page1.NullCount = &nullCount

				// Set up page header for DataPage
				page1.Header.DataPageHeader = &format.DataPageHeader{
					NumValues: 5,
				}
				page1.Header.UncompressedPageSize = 100
				page1.Header.CompressedPageSize = 80
				page1.RawData = make([]byte, 80)

				page2 := NewDataPage()
				page2.Schema = page1.Schema
				page2.Info = &schema.Tag{}
				page2.MaxVal = int32(20)
				page2.MinVal = int32(5)
				nullCount2 := int64(1)
				page2.NullCount = &nullCount2

				page2.Header.DataPageHeader = &format.DataPageHeader{
					NumValues: 3,
				}
				page2.Header.UncompressedPageSize = 60
				page2.Header.CompressedPageSize = 50
				page2.RawData = make([]byte, 50)

				return []*Page{page1, page2}
			},
			expectedPages: 2,
			checkChunk: func(t *testing.T, chunk *Chunk) {
				require.NotNil(t, chunk.ChunkHeader)
			},
		},
		{
			name: "data_page_v2",
			setupPages: func() []*Page {
				// Create test page with DataPageV2 header
				page := NewDataPage()
				page.Schema = &format.SchemaElement{
					Type: common.ToPtr(format.Type_INT32),
					Name: "test_col",
				}
				page.Info = &schema.Tag{}
				page.MaxVal = int32(10)
				page.MinVal = int32(1)
				nullCount := int64(0)
				page.NullCount = &nullCount

				// Set up page header for DataPageV2
				page.Header.DataPageHeaderV2 = &format.DataPageHeaderV2{
					NumValues: 5,
				}
				page.Header.UncompressedPageSize = 100
				page.Header.CompressedPageSize = 80
				page.RawData = make([]byte, 80)

				return []*Page{page}
			},
			expectedPages: 1,
		},
		{
			name: "invalid_schema_no_type",
			setupPages: func() []*Page {
				// Create page with invalid schema (no type)
				page := NewDataPage()
				page.Schema = &format.SchemaElement{
					Name: "test_col",
					// No Type set
				}
				page.Info = &schema.Tag{}
				page.MaxVal = int32(10)
				page.MinVal = int32(1)
				nullCount := int64(0)
				page.NullCount = &nullCount

				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues: 5,
				}

				return []*Page{page}
			},
			errMsg: "schema type is nil",
		},
		{
			name: "omit_stats_enabled",
			setupPages: func() []*Page {
				// Create page with omit stats enabled
				page := NewDataPage()
				page.Schema = &format.SchemaElement{
					Type: common.ToPtr(format.Type_INT32),
					Name: "test_col",
				}
				page.Info = &schema.Tag{}
				page.Info.OmitStats = true // Enable omit stats
				page.MaxVal = int32(10)
				page.MinVal = int32(1)
				nullCount := int64(0)
				page.NullCount = &nullCount

				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues: 5,
				}
				page.Header.UncompressedPageSize = 100
				page.Header.CompressedPageSize = 80
				page.RawData = make([]byte, 80)

				return []*Page{page}
			},
			expectedPages: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pages := tt.setupPages()
			chunk, err := PagesToChunk(pages)

			if tt.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
				return
			}

			require.NoError(t, err)

			require.NotNil(t, chunk)

			require.Equal(t, tt.expectedPages, len(chunk.Pages))

			if tt.checkChunk != nil {
				tt.checkChunk(t, chunk)
			}
		})
	}
}

func TestPagesToDictChunk(t *testing.T) {
	// Create dictionary page
	dictPage := NewDictPage()
	dictPage.Schema = &format.SchemaElement{
		Type: common.ToPtr(format.Type_INT32),
		Name: "test_col",
	}
	dictPage.Info = &schema.Tag{}
	dictPage.MaxVal = int32(10)
	dictPage.MinVal = int32(1)
	nullCount := int64(0)
	dictPage.NullCount = &nullCount

	dictPage.Header.DictionaryPageHeader = &format.DictionaryPageHeader{
		NumValues: 3,
	}
	dictPage.Header.UncompressedPageSize = 50
	dictPage.Header.CompressedPageSize = 40
	dictPage.RawData = make([]byte, 40)

	// Create data page
	dataPage := NewDataPage()
	dataPage.Schema = dictPage.Schema
	dataPage.Info = &schema.Tag{}
	dataPage.MaxVal = int32(10)
	dataPage.MinVal = int32(1)
	nullCount2 := int64(0)
	dataPage.NullCount = &nullCount2

	dataPage.Header.DataPageHeader = &format.DataPageHeader{
		NumValues: 5,
	}
	dataPage.Header.UncompressedPageSize = 100
	dataPage.Header.CompressedPageSize = 80
	dataPage.RawData = make([]byte, 80)

	pages := []*Page{dictPage, dataPage}
	chunk, err := PagesToDictChunk(pages)
	require.NoError(t, err)
	require.NotNil(t, chunk)
	require.Equal(t, 2, len(chunk.Pages))
}

func TestPagesToDictChunkWithInvalidSchema(t *testing.T) {
	// Create dictionary page
	dictPage := NewDictPage()
	dictPage.Schema = &format.SchemaElement{
		Name: "dict_col",
	}
	dictPage.Info = &schema.Tag{}

	// Create data page with invalid schema (no Type set)
	dataPage := NewDataPage()
	dataPage.Schema = &format.SchemaElement{
		Name: "test_col",
		// No Type set
	}
	dataPage.Info = &schema.Tag{}

	pages := []*Page{dictPage, dataPage}
	_, err := PagesToDictChunk(pages)
	require.Error(t, err)
	require.Contains(t, err.Error(), "schema type is nil")
}

func TestPagesToChunk_NilChecks(t *testing.T) {
	tests := []struct {
		name     string
		pages    []*Page
		errorMsg string
	}{
		{
			name:     "empty_pages_slice",
			pages:    []*Page{},
			errorMsg: "pages slice empty",
		},
		{
			name:     "nil_pages_slice",
			pages:    nil,
			errorMsg: "pages slice empty",
		},
		{
			name:     "first_page_nil",
			pages:    []*Page{nil},
			errorMsg: "page #0 is nil",
		},
		{
			name: "first_page_schema_nil",
			pages: []*Page{
				{
					Schema: nil,
				},
			},
			errorMsg: "page #0 schema is nil",
		},
		{
			name: "first_page_schema_type_nil",
			pages: []*Page{
				{
					Schema: &format.SchemaElement{
						Type: nil,
					},
				},
			},
			errorMsg: "page #0 schema type is nil",
		},
		{
			name: "first_page_info_nil",
			pages: []*Page{
				{
					Schema: &format.SchemaElement{
						Type: &[]format.Type{format.Type_INT32}[0],
					},
					Info: nil,
				},
			},
			errorMsg: "page #0 info is nil",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := PagesToChunk(tt.pages)
			if tt.errorMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errorMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPagesToDictChunk_NilChecks(t *testing.T) {
	tests := []struct {
		name      string
		pages     []*Page
		expectNil bool
		errorMsg  string
	}{
		{
			name:      "less_than_two_pages",
			pages:     []*Page{{}},
			expectNil: true,
		},
		{
			name:     "second_page_nil",
			pages:    []*Page{{}, nil},
			errorMsg: "page #1 is nil",
		},
		{
			name: "second_page_schema_nil",
			pages: []*Page{
				{},
				{Schema: nil},
			},
			errorMsg: "page #1 schema is nil",
		},
		{
			name: "second_page_schema_type_nil",
			pages: []*Page{
				{},
				{
					Schema: &format.SchemaElement{
						Type: nil,
					},
				},
			},
			errorMsg: "page #1 schema type is nil",
		},
		{
			name: "second_page_info_nil",
			pages: []*Page{
				{},
				{
					Schema: &format.SchemaElement{
						Type: &[]format.Type{format.Type_INT32}[0],
					},
					Info: nil,
				},
			},
			errorMsg: "page #1 info is nil",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := PagesToDictChunk(tt.pages)
			if tt.errorMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errorMsg)
			} else if tt.expectNil {
				require.NoError(t, err)
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestDecodeDictChunk_NilChecks(t *testing.T) {
	tests := []struct {
		name  string
		chunk *Chunk
	}{
		{
			name:  "nil_chunk",
			chunk: nil,
		},
		{
			name: "empty_pages",
			chunk: &Chunk{
				Pages: []*Page{},
			},
		},
		{
			name: "nil_pages",
			chunk: &Chunk{
				Pages: nil,
			},
		},
		{
			name: "nil_dict_page",
			chunk: &Chunk{
				Pages: []*Page{nil, {}},
			},
		},
		{
			name: "nil_dict_page_data_table",
			chunk: &Chunk{
				Pages: []*Page{
					{DataTable: nil},
					{},
				},
			},
		},
		{
			name: "nil_data_page",
			chunk: &Chunk{
				Pages: []*Page{
					{DataTable: &Table{}},
					nil,
				},
			},
		},
		{
			name: "nil_data_page_data_table",
			chunk: &Chunk{
				Pages: []*Page{
					{DataTable: &Table{}},
					{DataTable: nil},
				},
			},
		},
		{
			name: "valid_chunk_with_safe_indices",
			chunk: &Chunk{
				Pages: []*Page{
					{
						DataTable: &Table{
							Values: []any{"value1", "value2"},
						},
					},
					{
						DataTable: &Table{
							Values: []any{int64(0), int64(1), int64(2)}, // Index 2 is out of bounds
						},
					},
				},
			},
		},
		{
			name: "invalid_type_assertion",
			chunk: &Chunk{
				Pages: []*Page{
					{
						DataTable: &Table{
							Values: []any{"value1", "value2"},
						},
					},
					{
						DataTable: &Table{
							Values: []any{"not_an_int64"}, // Wrong type
						},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			DecodeDictChunk(tt.chunk)
		})
	}
}

func TestPagesToChunk_NullCountNilChecks(t *testing.T) {
	// Test the specific case where NullCount might be nil
	pageType := format.Type_INT32
	info := &schema.Tag{}
	info.OmitStats = false

	tests := []struct {
		name  string
		pages []*Page
	}{
		{
			name: "nil_null_count",
			pages: []*Page{
				{
					Schema: &format.SchemaElement{
						Type: &pageType,
					},
					Info:      info,
					NullCount: nil, // This should be handled gracefully
				},
			},
		},
		{
			name: "valid_null_count",
			pages: []*Page{
				{
					Schema: &format.SchemaElement{
						Type: &pageType,
					},
					Info:      info,
					NullCount: &[]int64{5}[0],
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := PagesToChunk(tt.pages)
			// We expect this to work or fail gracefully, but not panic
			if err != nil {
				// It's okay if there are other errors, as long as it doesn't panic
				t.Logf("Function returned error (expected): %v", err)
			}
		})
	}
}

func TestPagesToDictChunk_NullCountNilChecks(t *testing.T) {
	// Test the specific case where NullCount might be nil in dict chunks
	pageType := format.Type_INT32
	info := &schema.Tag{}
	info.OmitStats = false

	pages := []*Page{
		{}, // Dict page
		{
			Schema: &format.SchemaElement{
				Type: &pageType,
			},
			Info:      info,
			NullCount: nil, // This should be handled gracefully
		},
	}

	_, err := PagesToDictChunk(pages)
	// We expect this to work or fail gracefully, but not panic
	if err != nil {
		// It's okay if there are other errors, as long as it doesn't panic
		t.Logf("Function returned error (expected): %v", err)
	}
}

func TestPagesToChunk_GeospatialStatistics(t *testing.T) {
	t.Run("geometry_logical_type_with_stats", func(t *testing.T) {
		// Create pages with geospatial statistics
		page1 := createTestPage(0, 10, 0, 10, []int32{1})
		page2 := createTestPage(5, 15, 5, 15, []int32{2})
		pages := []*Page{page1, page2}

		// Set up pages with GEOMETRY logical type
		geometryLogicalType := &format.LogicalType{
			GEOMETRY: &format.GeometryType{},
		}
		for _, page := range pages {
			page.Schema = &format.SchemaElement{
				Type:        format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: geometryLogicalType,
			}
			page.Info = &schema.Tag{}
		}

		chunk, err := PagesToChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk)
		require.NotNil(t, chunk.ChunkHeader.MetaData)
		require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)

		geoStats := chunk.ChunkHeader.MetaData.GeospatialStatistics
		require.NotNil(t, geoStats.Bbox)
		require.Equal(t, 0.0, geoStats.Bbox.Xmin)  // Min from page1
		require.Equal(t, 15.0, geoStats.Bbox.Xmax) // Max from page2
		require.Equal(t, 0.0, geoStats.Bbox.Ymin)  // Min from page1
		require.Equal(t, 15.0, geoStats.Bbox.Ymax) // Max from page2

		require.Len(t, geoStats.GeospatialTypes, 2)
		require.Contains(t, geoStats.GeospatialTypes, int32(1)) // Point from page1
		require.Contains(t, geoStats.GeospatialTypes, int32(2)) // LineString from page2
	})

	t.Run("geography_logical_type_with_stats", func(t *testing.T) {
		// Create pages with geospatial statistics
		page := createTestPage(-180, 180, -90, 90, []int32{1, 3})
		pages := []*Page{page}

		// Set up page with GEOGRAPHY logical type
		geographyLogicalType := &format.LogicalType{
			GEOGRAPHY: &format.GeographyType{},
		}
		page.Schema = &format.SchemaElement{
			Type:        format.TypePtr(format.Type_BYTE_ARRAY),
			LogicalType: geographyLogicalType,
		}
		page.Info = &schema.Tag{}

		chunk, err := PagesToChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)

		geoStats := chunk.ChunkHeader.MetaData.GeospatialStatistics
		require.NotNil(t, geoStats.Bbox)
		require.Equal(t, -180.0, geoStats.Bbox.Xmin)
		require.Equal(t, 180.0, geoStats.Bbox.Xmax)
		require.Equal(t, -90.0, geoStats.Bbox.Ymin)
		require.Equal(t, 90.0, geoStats.Bbox.Ymax)

		require.Len(t, geoStats.GeospatialTypes, 2)
		require.Contains(t, geoStats.GeospatialTypes, int32(1)) // Point
		require.Contains(t, geoStats.GeospatialTypes, int32(3)) // Polygon
	})

	t.Run("non_geospatial_logical_type", func(t *testing.T) {
		// Create page with geospatial statistics but non-geospatial logical type
		page := createTestPage(0, 10, 0, 10, []int32{1})
		pages := []*Page{page}

		// Set up page with STRING logical type (not geospatial)
		stringLogicalType := &format.LogicalType{
			STRING: &format.StringType{},
		}
		page.Schema = &format.SchemaElement{
			Type:        format.TypePtr(format.Type_BYTE_ARRAY),
			LogicalType: stringLogicalType,
		}
		page.Info = &schema.Tag{}

		chunk, err := PagesToChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData)
		// Should not have geospatial statistics for non-geospatial logical type
		require.Nil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
	})

	t.Run("nil_logical_type", func(t *testing.T) {
		// Create page with geospatial statistics but nil logical type
		page := createTestPage(0, 10, 0, 10, []int32{1})
		pages := []*Page{page}

		// Set up page with nil logical type
		page.Schema = &format.SchemaElement{
			Type:        format.TypePtr(format.Type_BYTE_ARRAY),
			LogicalType: nil,
		}
		page.Info = &schema.Tag{}

		chunk, err := PagesToChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData)
		// Should not have geospatial statistics when logical type is nil
		require.Nil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
	})

	t.Run("pages_without_geospatial_bbox", func(t *testing.T) {
		// Create pages without geospatial statistics
		page1 := &Page{
			Schema: &format.SchemaElement{
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{
					GEOMETRY: &format.GeometryType{},
				},
			},
			Info:            &schema.Tag{},
			GeospatialBBox:  nil, // No geospatial stats
			GeospatialTypes: nil,
		}
		pages := []*Page{page1}

		chunk, err := PagesToChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData)
		// Should not have geospatial statistics when pages have no geospatial data
		require.Nil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
	})

	t.Run("mixed_pages_some_with_stats", func(t *testing.T) {
		// Mix of pages with and without geospatial statistics
		page1 := &Page{
			Schema: &format.SchemaElement{
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{
					GEOMETRY: &format.GeometryType{},
				},
			},
			Info:            &schema.Tag{},
			GeospatialBBox:  nil, // No stats
			GeospatialTypes: nil,
		}
		page2 := createTestPage(10, 20, 10, 20, []int32{3})
		page2.Schema = &format.SchemaElement{
			Type: format.TypePtr(format.Type_BYTE_ARRAY),
			LogicalType: &format.LogicalType{
				GEOMETRY: &format.GeometryType{},
			},
		}
		page2.Info = &schema.Tag{}

		pages := []*Page{page1, page2}

		chunk, err := PagesToChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)

		geoStats := chunk.ChunkHeader.MetaData.GeospatialStatistics
		require.NotNil(t, geoStats.Bbox)
		require.Equal(t, 10.0, geoStats.Bbox.Xmin)
		require.Equal(t, 20.0, geoStats.Bbox.Xmax)
		require.Equal(t, 10.0, geoStats.Bbox.Ymin)
		require.Equal(t, 20.0, geoStats.Bbox.Ymax)
		require.Equal(t, []int32{3}, geoStats.GeospatialTypes)
	})
}

// Test the integration of geospatial statistics aggregation in PagesToDictChunk
func TestPagesToDictChunk_GeospatialStatistics(t *testing.T) {
	t.Run("dict_chunk_with_geometry_stats", func(t *testing.T) {
		// Create dictionary page (first page)
		dictPage := &Page{
			Header: &format.PageHeader{
				Type: format.PageType_DICTIONARY_PAGE,
			},
			Schema: &format.SchemaElement{
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{
					GEOMETRY: &format.GeometryType{},
				},
			},
			Info: &schema.Tag{},
		}

		// Create data page with geospatial statistics (second page)
		dataPage := createTestPage(0, 15, 0, 25, []int32{1, 4})
		dataPage.Schema = &format.SchemaElement{
			Type: format.TypePtr(format.Type_BYTE_ARRAY),
			LogicalType: &format.LogicalType{
				GEOMETRY: &format.GeometryType{},
			},
		}
		dataPage.Info = &schema.Tag{}

		pages := []*Page{dictPage, dataPage}

		chunk, err := PagesToDictChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk)
		require.NotNil(t, chunk.ChunkHeader.MetaData)
		require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)

		geoStats := chunk.ChunkHeader.MetaData.GeospatialStatistics
		require.NotNil(t, geoStats.Bbox)
		require.Equal(t, 0.0, geoStats.Bbox.Xmin)
		require.Equal(t, 15.0, geoStats.Bbox.Xmax)
		require.Equal(t, 0.0, geoStats.Bbox.Ymin)
		require.Equal(t, 25.0, geoStats.Bbox.Ymax)

		require.Len(t, geoStats.GeospatialTypes, 2)
		require.Contains(t, geoStats.GeospatialTypes, int32(1)) // Point
		require.Contains(t, geoStats.GeospatialTypes, int32(4)) // MultiPoint
	})

	t.Run("dict_chunk_with_geography_stats", func(t *testing.T) {
		// Create dictionary page
		dictPage := &Page{
			Header: &format.PageHeader{
				Type: format.PageType_DICTIONARY_PAGE,
			},
			Schema: &format.SchemaElement{
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{
					GEOGRAPHY: &format.GeographyType{},
				},
			},
			Info: &schema.Tag{},
		}

		// Create data page with geography statistics
		dataPage := createTestPage(-122.5, -122.0, 37.5, 38.0, []int32{2})
		dataPage.Schema = &format.SchemaElement{
			Type: format.TypePtr(format.Type_BYTE_ARRAY),
			LogicalType: &format.LogicalType{
				GEOGRAPHY: &format.GeographyType{},
			},
		}
		dataPage.Info = &schema.Tag{}

		pages := []*Page{dictPage, dataPage}

		chunk, err := PagesToDictChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)

		geoStats := chunk.ChunkHeader.MetaData.GeospatialStatistics
		require.Equal(t, -122.5, geoStats.Bbox.Xmin)
		require.Equal(t, -122.0, geoStats.Bbox.Xmax)
		require.Equal(t, 37.5, geoStats.Bbox.Ymin)
		require.Equal(t, 38.0, geoStats.Bbox.Ymax)
		require.Equal(t, []int32{2}, geoStats.GeospatialTypes)
	})

	t.Run("dict_chunk_without_geospatial_logical_type", func(t *testing.T) {
		// Create dictionary page with non-geospatial logical type
		dictPage := &Page{
			Header: &format.PageHeader{
				Type: format.PageType_DICTIONARY_PAGE,
			},
			Schema: &format.SchemaElement{
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{
					STRING: &format.StringType{},
				},
			},
			Info: &schema.Tag{},
		}

		// Create data page (even with geospatial stats, should be ignored)
		dataPage := createTestPage(0, 10, 0, 10, []int32{1})
		dataPage.Schema = &format.SchemaElement{
			Type: format.TypePtr(format.Type_BYTE_ARRAY),
			LogicalType: &format.LogicalType{
				STRING: &format.StringType{},
			},
		}
		dataPage.Info = &schema.Tag{}

		pages := []*Page{dictPage, dataPage}

		chunk, err := PagesToDictChunk(pages)

		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData)
		// Should not have geospatial statistics for non-geospatial logical type
		require.Nil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
	})

	t.Run("dict_chunk_empty_pages", func(t *testing.T) {
		// Test with less than 2 pages (should return nil)
		pages := []*Page{}

		chunk, err := PagesToDictChunk(pages)

		require.NoError(t, err)
		require.Nil(t, chunk) // PagesToDictChunk returns nil for < 2 pages
	})

	t.Run("dict_chunk_single_page", func(t *testing.T) {
		// Test with exactly 1 page (should return nil)
		page := createTestPage(0, 10, 0, 10, []int32{1})
		pages := []*Page{page}

		chunk, err := PagesToDictChunk(pages)

		require.NoError(t, err)
		require.Nil(t, chunk) // PagesToDictChunk returns nil for < 2 pages
	})
}

//nolint:gocognit
func TestChunkLevel_SkipMinMaxStatistics_ForGeospatialTypes(t *testing.T) {
	// Create WKB point data for testing
	wkbPoint := []byte{
		0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x25, 0x40, 0xcd, 0xcc, 0xcc,
		0xcc, 0xcc, 0x4c, 0x34, 0x40,
	}

	tests := []struct {
		name              string
		logicalType       *format.LogicalType
		convertedType     *format.ConvertedType
		expectMinMaxStats bool
	}{
		{
			name:              "regular_byte_array_chunk",
			logicalType:       nil,
			convertedType:     nil,
			expectMinMaxStats: true,
		},
		{
			name: "geometry_chunk",
			logicalType: &format.LogicalType{
				GEOMETRY: &format.GeometryType{},
			},
			convertedType:     nil,
			expectMinMaxStats: false,
		},
		{
			name: "geography_chunk",
			logicalType: &format.LogicalType{
				GEOGRAPHY: &format.GeographyType{},
			},
			convertedType:     nil,
			expectMinMaxStats: false,
		},
		{
			name:              "interval_chunk",
			logicalType:       nil,
			convertedType:     common.ToPtr(format.ConvertedType_INTERVAL),
			expectMinMaxStats: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("PagesToChunk", func(t *testing.T) {
				// Create test pages
				page1 := &Page{
					Header: &format.PageHeader{
						Type: format.PageType_DATA_PAGE,
						DataPageHeader: &format.DataPageHeader{
							NumValues: 1,
						},
					},
					Schema: &format.SchemaElement{
						Type:          format.TypePtr(format.Type_BYTE_ARRAY),
						LogicalType:   tt.logicalType,
						ConvertedType: tt.convertedType,
					},
					Info:      &schema.Tag{},
					NullCount: common.ToPtr(int64(0)),
					RawData:   []byte{0x01, 0x02, 0x03, 0x04}, // dummy data
				}

				// Only set min/max values for types that should have them
				isGeospatial := tt.logicalType != nil && (tt.logicalType.IsSetGEOMETRY() || tt.logicalType.IsSetGEOGRAPHY())
				isInterval := tt.convertedType != nil && *tt.convertedType == format.ConvertedType_INTERVAL

				if !isGeospatial && !isInterval {
					page1.MaxVal = string(wkbPoint)
					page1.MinVal = string(wkbPoint)
				}

				page2 := &Page{
					Header: &format.PageHeader{
						Type: format.PageType_DATA_PAGE,
						DataPageHeader: &format.DataPageHeader{
							NumValues: 1,
						},
					},
					Schema: &format.SchemaElement{
						Type:          format.TypePtr(format.Type_BYTE_ARRAY),
						LogicalType:   tt.logicalType,
						ConvertedType: tt.convertedType,
					},
					Info:      &schema.Tag{},
					NullCount: common.ToPtr(int64(0)),
					RawData:   []byte{0x05, 0x06, 0x07, 0x08}, // dummy data
				}

				// Only set min/max values for types that should have them
				if !isGeospatial && !isInterval {
					page2.MaxVal = string(wkbPoint)
					page2.MinVal = string(wkbPoint)
				}

				// Add geospatial statistics if it's a geospatial type
				if isGeospatial {
					page1.GeospatialBBox = &format.BoundingBox{Xmin: 10.5, Xmax: 10.5, Ymin: 20.3, Ymax: 20.3}
					page1.GeospatialTypes = []int32{1}
					page2.GeospatialBBox = &format.BoundingBox{Xmin: 10.5, Xmax: 10.5, Ymin: 20.3, Ymax: 20.3}
					page2.GeospatialTypes = []int32{1}
				}

				pages := []*Page{page1, page2}

				chunk, err := PagesToChunk(pages)
				require.NoError(t, err)
				require.NotNil(t, chunk)
				require.NotNil(t, chunk.ChunkHeader)
				require.NotNil(t, chunk.ChunkHeader.MetaData)
				require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics)

				// Check min/max statistics based on expectation
				if tt.expectMinMaxStats {
					require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics.MaxValue)
					require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics.MinValue)
				} else {
					require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.MaxValue)
					require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.MinValue)
				}
				// These columns are UNSIGNED (BYTE_ARRAY) or UNKNOWN-ordered
				// (GEOMETRY/GEOGRAPHY/INTERVAL), so the deprecated signed Min/Max
				// are never written (PARQUET-251).
				require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.Max)
				require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.Min)

				// Null count should always be present
				require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics.NullCount)

				// Verify geospatial statistics are present for geospatial types only
				if isGeospatial {
					require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
					require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics.Bbox)
					require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics.GeospatialTypes)
				} else {
					require.Nil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
				}
			})

			t.Run("PagesToDictChunk", func(t *testing.T) {
				// Create dictionary page (first page)
				dictPage := &Page{
					Header: &format.PageHeader{
						Type: format.PageType_DICTIONARY_PAGE,
					},
					Schema: &format.SchemaElement{
						Type:          format.TypePtr(format.Type_BYTE_ARRAY),
						LogicalType:   tt.logicalType,
						ConvertedType: tt.convertedType,
					},
					Info:    &schema.Tag{},
					RawData: []byte{0x01, 0x02, 0x03, 0x04}, // dummy data
				}

				// Create data page with geospatial statistics (second page)
				dataPage := &Page{
					Header: &format.PageHeader{
						Type: format.PageType_DATA_PAGE,
						DataPageHeader: &format.DataPageHeader{
							NumValues: 1,
						},
					},
					Schema: &format.SchemaElement{
						Type:          format.TypePtr(format.Type_BYTE_ARRAY),
						LogicalType:   tt.logicalType,
						ConvertedType: tt.convertedType,
					},
					Info:      &schema.Tag{},
					NullCount: common.ToPtr(int64(0)),
					RawData:   []byte{0x05, 0x06, 0x07, 0x08}, // dummy data
				}

				// Only set min/max values for types that should have them
				isGeospatial := tt.logicalType != nil && (tt.logicalType.IsSetGEOMETRY() || tt.logicalType.IsSetGEOGRAPHY())
				isInterval := tt.convertedType != nil && *tt.convertedType == format.ConvertedType_INTERVAL

				if !isGeospatial && !isInterval {
					dataPage.MaxVal = string(wkbPoint)
					dataPage.MinVal = string(wkbPoint)
				}

				// Add geospatial statistics if it's a geospatial type
				if isGeospatial {
					dataPage.GeospatialBBox = &format.BoundingBox{Xmin: 10.5, Xmax: 10.5, Ymin: 20.3, Ymax: 20.3}
					dataPage.GeospatialTypes = []int32{1}
				}

				pages := []*Page{dictPage, dataPage}

				chunk, err := PagesToDictChunk(pages)
				require.NoError(t, err)
				require.NotNil(t, chunk)
				require.NotNil(t, chunk.ChunkHeader)
				require.NotNil(t, chunk.ChunkHeader.MetaData)
				require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics)

				// Check min/max statistics based on expectation
				if tt.expectMinMaxStats {
					require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics.MaxValue)
					require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics.MinValue)
				} else {
					require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.MaxValue)
					require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.MinValue)
				}
				// These columns are UNSIGNED (BYTE_ARRAY) or UNKNOWN-ordered
				// (GEOMETRY/GEOGRAPHY/INTERVAL), so the deprecated signed Min/Max
				// are never written (PARQUET-251).
				require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.Max)
				require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.Min)

				// Null count should always be present
				require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics.NullCount)

				// Verify geospatial statistics are present for geospatial types only
				if isGeospatial {
					require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
					require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics.Bbox)
					require.NotNil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics.GeospatialTypes)
				} else {
					require.Nil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
				}
			})
		})
	}
}

// Helper function to create a test page with geospatial statistics
func createTestPage(xmin, xmax, ymin, ymax float64, geoTypes []int32) *Page {
	return &Page{
		Header: &format.PageHeader{
			Type: format.PageType_DATA_PAGE,
		},
		GeospatialBBox: &format.BoundingBox{
			Xmin: xmin,
			Xmax: xmax,
			Ymin: ymin,
			Ymax: ymax,
		},
		GeospatialTypes: geoTypes,
	}
}

func TestPagesToDictChunk_DistinctCount(t *testing.T) {
	newPages := func(dataPageEncoding format.Encoding, omitStats bool) []*Page {
		elem := &format.SchemaElement{
			Type: common.ToPtr(format.Type_INT32),
			Name: "test_col",
		}
		info := &schema.Tag{}
		info.OmitStats = omitStats

		dictPage := NewDictPage()
		dictPage.Schema = elem
		dictPage.Info = info
		dictPage.Header.DictionaryPageHeader.NumValues = 4

		dataPage := NewDataPage()
		dataPage.Schema = elem
		dataPage.Info = info
		dataPage.MinVal, dataPage.MaxVal = int32(1), int32(10)
		dataPage.NullCount = common.ToPtr(int64(0))
		dataPage.Header.DataPageHeader.NumValues = 6
		dataPage.Header.DataPageHeader.Encoding = dataPageEncoding

		return []*Page{dictPage, dataPage}
	}

	tests := []struct {
		name     string
		pages    []*Page
		expected *int64
	}{
		{
			name:     "dictionary-encoded-chunk",
			pages:    newPages(format.Encoding_RLE_DICTIONARY, false),
			expected: common.ToPtr(int64(4)),
		},
		{
			name:     "plain-fallback-chunk",
			pages:    newPages(format.Encoding_PLAIN, false),
			expected: nil,
		},
		{
			name:     "omit-stats",
			pages:    newPages(format.Encoding_RLE_DICTIONARY, true),
			expected: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			chunk, err := PagesToDictChunk(tt.pages)
			require.NoError(t, err)
			require.NotNil(t, chunk)
			stats := chunk.ChunkHeader.MetaData.Statistics
			if stats == nil {
				// omitstats leaves the whole statistic off, distinct count included.
				require.Nil(t, tt.expected)
				return
			}
			require.Equal(t, tt.expected, stats.DistinctCount)
		})
	}
}

func TestPagesToChunk_NoDistinctCount(t *testing.T) {
	page := NewDataPage()
	page.Schema = &format.SchemaElement{
		Type: common.ToPtr(format.Type_INT32),
		Name: "test_col",
	}
	page.Info = &schema.Tag{}
	page.MinVal, page.MaxVal = int32(1), int32(10)
	page.NullCount = common.ToPtr(int64(0))
	page.Header.DataPageHeader.NumValues = 6

	chunk, err := PagesToChunk([]*Page{page})
	require.NoError(t, err)
	require.Nil(t, chunk.ChunkHeader.MetaData.Statistics.DistinctCount)
}

// TestChunkGeospatialStatisticsUnknownBounds covers the same through PagesToChunk, which is
// where the statistics reach the file.
func TestChunkGeospatialStatisticsUnknownBounds(t *testing.T) {
	point := func(x, y float64) string {
		b := binary.LittleEndian.AppendUint32([]byte{1}, 1)
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
		return string(binary.LittleEndian.AppendUint64(b, math.Float64bits(y)))
	}
	pointZ := func(x, y, z float64) string {
		b := binary.LittleEndian.AppendUint32([]byte{1}, 1001)
		for _, ordinate := range []float64{x, y, z} {
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(ordinate))
		}
		return string(b)
	}

	geospatialPage := func(values ...string) *Page {
		table := &Table{
			Schema: &format.SchemaElement{
				Name:        "geom",
				Type:        format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{GEOMETRY: format.NewGeometryType()},
			},
			Path:             []string{"parquet_go_root", "geom"},
			Values:           make([]any, 0, len(values)),
			DefinitionLevels: make([]int32, len(values)),
			RepetitionLevels: make([]int32, len(values)),
			Info:             &schema.Tag{},
		}
		for _, v := range values {
			table.Values = append(table.Values, v)
		}
		pages, _, err := TableToDataPagesWithOption(table, PageWriteOption{
			PageSize:        1024,
			CompressType:    format.CompressionCodec_UNCOMPRESSED,
			DataPageVersion: 1,
		})
		require.NoError(t, err)
		require.Len(t, pages, 1)
		return pages[0]
	}

	twoD := geospatialPage(point(0, 0), point(10, 10))
	withZ := geospatialPage(pointZ(100, 200, 9))

	// The box is x and y at any dimension, so a Z geometry widens it like any other.
	chunk, err := PagesToChunk([]*Page{twoD, withZ})
	require.NoError(t, err)
	stats := chunk.ChunkHeader.MetaData.GeospatialStatistics
	require.NotNil(t, stats)
	require.NotNil(t, stats.Bbox)
	require.Equal(t, 100.0, stats.Bbox.Xmax)
	require.Equal(t, 200.0, stats.Bbox.Ymax)
	require.Equal(t, []int32{1, 1001}, stats.GeospatialTypes)

	chunk, err = PagesToChunk([]*Page{twoD})
	require.NoError(t, err)
	stats = chunk.ChunkHeader.MetaData.GeospatialStatistics
	require.NotNil(t, stats)
	require.NotNil(t, stats.Bbox)
	require.Equal(t, 10.0, stats.Bbox.Xmax)

	// Bytes that are not WKB read as a geometry type no reader recognises, so that page
	// leaves the chunk with neither half and no statistics at all.
	notWKB := geospatialPage(point(0, 0), "not-wkb")
	chunk, err = PagesToChunk([]*Page{twoD, notWKB})
	require.NoError(t, err)
	require.Nil(t, chunk.ChunkHeader.MetaData.GeospatialStatistics)
}

// TestAggregateGeospatialTypesAreSorted pins the same order in the chunk, whose own map is
// what reaches the file.
func TestAggregateGeospatialTypesAreSorted(t *testing.T) {
	pageWithTypes := func(types ...int32) *Page {
		p := NewDataPage()
		p.GeospatialTypes = types
		return p
	}
	pages := []*Page{pageWithTypes(7, 3), pageWithTypes(1, 6), pageWithTypes(2, 4)}

	for i := 0; i < 64; i++ {
		_, geoTypes := aggregateGeospatialStatistics(pages)
		require.Equal(t, []int32{1, 2, 3, 4, 6, 7}, geoTypes, "run %d", i)
	}
}

// TestPagesToChunk_OmitStats pins what the tag suppresses on a column chunk: min/max and
// counts, and the size statistics whose byte-array total is the cost it exists to avoid.
func TestPagesToChunk_OmitStats(t *testing.T) {
	newPages := func(omitStats bool) []*Page {
		elem := &format.SchemaElement{
			Type: common.ToPtr(format.Type_BYTE_ARRAY),
			Name: "test_col",
		}
		info := &schema.Tag{}
		info.OmitStats = omitStats

		page := NewDataPage()
		page.Schema = elem
		page.Info = info
		page.MinVal, page.MaxVal = "a", "z"
		page.NullCount = common.ToPtr(int64(0))
		page.Header.DataPageHeader.NumValues = 2
		page.DefinitionLevelHistogram = []int64{0, 2}
		page.UnencodedByteArrayDataBytes = common.ToPtr(int64(12))
		return []*Page{page}
	}

	t.Run("kept without the tag", func(t *testing.T) {
		chunk, err := pagesToChunk(newPages(false), false)
		require.NoError(t, err)
		require.NotNil(t, chunk.ChunkHeader.MetaData.Statistics)
		require.NotNil(t, chunk.ChunkHeader.MetaData.SizeStatistics)
		require.Equal(t, int64(12), chunk.ChunkHeader.MetaData.SizeStatistics.GetUnencodedByteArrayDataBytes())
	})

	t.Run("suppressed by the tag", func(t *testing.T) {
		chunk, err := pagesToChunk(newPages(true), false)
		require.NoError(t, err)
		require.Nil(t, chunk.ChunkHeader.MetaData.Statistics)
		require.Nil(t, chunk.ChunkHeader.MetaData.SizeStatistics)
	})
}
