package layout

import (
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/encoding"
	"github.com/parquet-tools/parquet/internal/schema"
)

func TestGetRLDLFromRawData(t *testing.T) {
	// Create schema handler
	schemaElements := []*format.SchemaElement{
		{
			Name:           "parquet_go_root",
			NumChildren:    common.ToPtr(int32(3)),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "required_field",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "optional_field",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
		},
		{
			Name:           "repeated_field",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED),
		},
	}
	schemaHandler, schemaHandlerErr := schema.NewSchemaHandlerFromSchemaList(schemaElements)
	require.NoError(t, schemaHandlerErr)
	// V2 level sections are RLE runs without a length prefix.
	repLevels := encoding.WriteRLEInt32([]int32{0, 1, 0}, 1)
	defLevels := encoding.WriteRLEInt32([]int32{1, 1, 1}, 1)

	tests := []struct {
		name           string
		setupPage      func() *Page
		expectedValues int64
		expectedRows   int64
		errorMessage   string
	}{
		{
			name: "data_page_v2_required_field",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE_V2
				page.Header.DataPageHeaderV2 = &format.DataPageHeaderV2{
					NumValues:                  2,
					NumNulls:                   0,
					NumRows:                    2,
					Encoding:                   format.Encoding_PLAIN,
					DefinitionLevelsByteLength: 0,
					RepetitionLevelsByteLength: 0,
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// Create raw data for DATA_PAGE_V2 (empty RL and DL, then data)
				page.RawData = []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
				return page
			},
			expectedValues: 2,
			expectedRows:   2,
		},
		{
			name: "data_page_v2_with_repetition_and_definition_levels",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE_V2
				page.Header.DataPageHeaderV2 = &format.DataPageHeaderV2{
					NumValues:                  3,
					NumNulls:                   0,
					NumRows:                    2,
					Encoding:                   format.Encoding_PLAIN,
					DefinitionLevelsByteLength: int32(len(defLevels)),
					RepetitionLevelsByteLength: int32(len(repLevels)),
				}
				page.Path = []string{"Parquet_go_root", "Repeated_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// Rows [1, 2] and [3]: repetition levels, then definition levels, then values.
				page.RawData = slices.Concat(repLevels, defLevels, []byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0})
				return page
			},
			expectedValues: 3,
			expectedRows:   2,
		},
		{
			name: "data_page_v2_with_levels",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE_V2
				page.Header.DataPageHeaderV2 = &format.DataPageHeaderV2{
					NumValues:                  1,
					NumNulls:                   0,
					NumRows:                    1,
					Encoding:                   format.Encoding_PLAIN,
					DefinitionLevelsByteLength: 1,
					RepetitionLevelsByteLength: 2,
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// A required column has no levels, so the level bytes some writers still declare are skipped.
				page.RawData = []byte{0x01, 0x02, 0x03, 0x04}
				return page
			},
			expectedValues: 1,
			expectedRows:   1,
		},
		{
			name: "data_page_uncompressed",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE
				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues:               2,
					Encoding:                format.Encoding_PLAIN,
					DefinitionLevelEncoding: format.Encoding_RLE,
					RepetitionLevelEncoding: format.Encoding_RLE,
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// Simple data that should pass through uncompressed
				page.RawData = []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
				return page
			},
			expectedValues: 2,
			expectedRows:   2,
		},
		{
			name: "dictionary_page",
			setupPage: func() *Page {
				page := NewDictPage()
				page.Header.Type = format.PageType_DICTIONARY_PAGE
				page.Header.DictionaryPageHeader = &format.DictionaryPageHeader{
					NumValues: 2,
					Encoding:  format.Encoding_PLAIN,
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				page.RawData = []byte{0x01, 0x02, 0x03, 0x04}
				return page
			},
			expectedValues: 0,
			expectedRows:   0,
		},
		{
			name: "unsupported_page_type",
			setupPage: func() *Page {
				page := NewPage()
				page.Header.Type = format.PageType_INDEX_PAGE
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				page.RawData = []byte{0x01, 0x02, 0x03, 0x04}
				return page
			},
			errorMessage: "unsupported page type",
		},
		{
			name: "data_page_compressed_valid_expected_size",
			setupPage: func() *Page {
				// Compress known data and set matching UncompressedPageSize
				rawData := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
				compressedData, err := compress.Compress(rawData, format.CompressionCodec_SNAPPY)
				if err != nil {
					t.Fatalf("compress test data: %v", err)
				}

				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE
				page.Header.UncompressedPageSize = int32(len(rawData))
				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues:               2,
					Encoding:                format.Encoding_PLAIN,
					DefinitionLevelEncoding: format.Encoding_RLE,
					RepetitionLevelEncoding: format.Encoding_RLE,
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_SNAPPY
				page.RawData = compressedData
				return page
			},
			expectedValues: 2,
			expectedRows:   2,
		},
		{
			name: "data_page_compressed_size_mismatch",
			setupPage: func() *Page {
				// Compress data but set wrong UncompressedPageSize
				rawData := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
				compressedData, err := compress.Compress(rawData, format.CompressionCodec_SNAPPY)
				if err != nil {
					t.Fatalf("compress test data: %v", err)
				}

				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE
				page.Header.UncompressedPageSize = int32(len(rawData)) + 10 // wrong size
				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues:               2,
					Encoding:                format.Encoding_PLAIN,
					DefinitionLevelEncoding: format.Encoding_RLE,
					RepetitionLevelEncoding: format.Encoding_RLE,
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_SNAPPY
				page.RawData = compressedData
				return page
			},
			errorMessage: "uncompress data page",
		},
		{
			name: "data_page_compressed_invalid",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE
				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues:               1,
					Encoding:                format.Encoding_PLAIN,
					DefinitionLevelEncoding: format.Encoding_RLE,
					RepetitionLevelEncoding: format.Encoding_RLE,
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_SNAPPY // Use compression with invalid data

				// Invalid compressed data
				page.RawData = []byte{0xFF, 0xFF, 0xFF, 0xFF}
				return page
			},
			errorMessage: "uncompress data page",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			page := tt.setupPage()
			numValues, numRows, err := page.GetRLDLFromRawData(schemaHandler)

			if tt.errorMessage != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errorMessage)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expectedValues, numValues)
			require.Equal(t, tt.expectedRows, numRows)

			// Verify page was properly modified
			require.NotNil(t, page.DataTable)
		})
	}
}

func TestGetRLDLFromRawDataComplexScenarios(t *testing.T) {
	// Create schema handler with nested/repeated fields
	schemaElements := []*format.SchemaElement{
		{
			Name:           "parquet_go_root",
			NumChildren:    common.ToPtr(int32(3)),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "required_field",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "optional_field",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
		},
		{
			Name:           "repeated_field",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED),
		},
	}
	schemaHandler, schemaHandlerErr := schema.NewSchemaHandlerFromSchemaList(schemaElements)
	require.NoError(t, schemaHandlerErr)

	levels := func(vals []int32) []byte {
		buf, err := encoding.WriteRLEBitPackedHybridInt32(vals, 1)
		require.NoError(t, err)
		return buf
	}
	tests := []struct {
		name           string
		setupPage      func() *Page
		expectError    bool
		expectedValues int64
		expectedRows   int64
	}{
		{
			name: "optional_field_with_nulls",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE
				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues:               3,
					Encoding:                format.Encoding_PLAIN,
					DefinitionLevelEncoding: format.Encoding_RLE,
					RepetitionLevelEncoding: format.Encoding_RLE,
				}
				page.Path = []string{"Parquet_go_root", "Optional_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// A field that is not repeated has no repetition levels; the middle value is null.
				page.RawData = append(levels([]int32{1, 0, 1}), 1, 0, 0, 0, 3, 0, 0, 0)
				return page
			},
			expectedValues: 3,
			expectedRows:   3,
		},
		{
			name: "repeated_field_with_multiple_repetition_levels",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE
				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues:               4,
					Encoding:                format.Encoding_PLAIN,
					DefinitionLevelEncoding: format.Encoding_RLE,
					RepetitionLevelEncoding: format.Encoding_RLE,
				}
				page.Path = []string{"Parquet_go_root", "Repeated_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// Two rows of two values each: repetition levels come first, then definition levels.
				page.RawData = append(levels([]int32{0, 1, 0, 1}), levels([]int32{1, 1, 1, 1})...)
				page.RawData = append(page.RawData, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0)
				return page
			},
			expectedValues: 4,
			expectedRows:   2,
		},
		{
			name: "data_page_v2_with_empty_levels",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE_V2
				page.Header.DataPageHeaderV2 = &format.DataPageHeaderV2{
					NumValues:                  2,
					NumNulls:                   0,
					NumRows:                    2,
					Encoding:                   format.Encoding_PLAIN,
					DefinitionLevelsByteLength: 0, // No definition levels
					RepetitionLevelsByteLength: 0, // No repetition levels
				}
				page.Path = []string{"Parquet_go_root", "Required_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// Only data, no level data
				page.RawData = []byte{0x01, 0x02, 0x03, 0x04}
				return page
			},
			expectedValues: 2,
			expectedRows:   2,
		},
		{
			name: "data_page_with_truncated_levels",
			setupPage: func() *Page {
				page := NewDataPage()
				page.Header.Type = format.PageType_DATA_PAGE
				page.Header.DataPageHeader = &format.DataPageHeader{
					NumValues:               3,
					Encoding:                format.Encoding_PLAIN,
					DefinitionLevelEncoding: format.Encoding_RLE,
					RepetitionLevelEncoding: format.Encoding_RLE,
				}
				page.Path = []string{"Parquet_go_root", "Optional_field"}
				page.CompressType = format.CompressionCodec_UNCOMPRESSED

				// The level stream holds five levels, but only the page's three values are read.
				page.RawData = append(levels([]int32{1, 1, 1, 1, 1}), 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0)
				return page
			},
			expectedValues: 3,
			expectedRows:   3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			page := tt.setupPage()
			numValues, numRows, err := page.GetRLDLFromRawData(schemaHandler)

			if tt.expectError {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expectedValues, numValues)
			require.Equal(t, tt.expectedRows, numRows)

			// Verify DataTable was created
			require.NotNil(t, page.DataTable)

			// Verify table structure
			table := page.DataTable
			require.NotNil(t, table.Path)
			require.Len(t, table.DefinitionLevels, len(table.Values))
			require.Len(t, table.RepetitionLevels, len(table.Values))

			// Verify numRows calculation (count where RepetitionLevel == 0)
			actualNumRows := int64(0)
			for _, rl := range table.RepetitionLevels {
				if rl == 0 {
					actualNumRows++
				}
			}
			require.Equal(t, actualNumRows, numRows)
		})
	}
}

func TestExtractV2LevelBuffers_Errors(t *testing.T) {
	testCases := map[string]struct {
		header  *format.DataPageHeaderV2
		rawData []byte
		wantErr string
	}{
		// A skip reads raw pages without the decoder's header check, so a missing subheader must fail here.
		"missing-subheader": {wantErr: "missing DataPageHeaderV2"},
		"negative-length":   {header: &format.DataPageHeaderV2{DefinitionLevelsByteLength: -1}, wantErr: "invalid level byte lengths"},
		"lengths-past-data": {
			header:  &format.DataPageHeaderV2{DefinitionLevelsByteLength: 10, RepetitionLevelsByteLength: 10},
			rawData: make([]byte, 15),
			wantErr: "exceed raw data size",
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			page := &Page{Header: &format.PageHeader{Type: format.PageType_DATA_PAGE_V2, DataPageHeaderV2: tc.header}, RawData: tc.rawData}
			_, _, err := page.extractV2LevelBuffers(1, 1)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestExtractV2LevelBuffers_LevelLengthSumOverflow covers level lengths that overflow when summed.
func TestExtractV2LevelBuffers_LevelLengthSumOverflow(t *testing.T) {
	// Two positive lengths whose int32 sum wraps negative, slipping under the raw
	// data size check and reaching make() with a negative length.
	for _, tt := range []struct {
		name     string
		dll, rll int32
	}{
		{"definition dominates", math.MaxInt32, 1},
		{"repetition dominates", 1, math.MaxInt32},
		{"both halfway", math.MaxInt32 / 2, math.MaxInt32/2 + 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			page := &Page{
				Header: &format.PageHeader{
					DataPageHeaderV2: &format.DataPageHeaderV2{
						NumValues:                  1,
						DefinitionLevelsByteLength: tt.dll,
						RepetitionLevelsByteLength: tt.rll,
					},
				},
				RawData: make([]byte, 64),
			}
			_, _, err := page.extractV2LevelBuffers(1, 1)
			require.Error(t, err)
			require.Contains(t, err.Error(), "level byte lengths exceed raw data size")
		})
	}
}

func TestExtractV2LevelBuffers(t *testing.T) {
	// 2 bytes of repetition levels, 1 of definition levels, 3 of values. Which
	// sections survive depends on the schema's max levels.
	newPage := func() *Page {
		return &Page{
			Header: &format.PageHeader{
				DataPageHeaderV2: &format.DataPageHeaderV2{
					NumValues:                  1,
					RepetitionLevelsByteLength: 2,
					DefinitionLevelsByteLength: 1,
				},
			},
			RawData: []byte{0x01, 0x02, 0x03, 0x0A, 0x0B, 0x0C},
		}
	}

	t.Run("repeated column keeps both sections", func(t *testing.T) {
		levels, values, err := newPage().extractV2LevelBuffers(1, 1)
		require.NoError(t, err)
		require.Equal(t, []byte{
			0x02, 0x00, 0x00, 0x00, 0x01, 0x02, // rll prefix + repetition levels
			0x01, 0x00, 0x00, 0x00, 0x03, // dll prefix + definition levels
		}, levels)
		require.Equal(t, []byte{0x0A, 0x0B, 0x0C}, values)
	})

	t.Run("repetition levels dropped when column cannot repeat", func(t *testing.T) {
		// Those 2 bytes hold no levels and must not reach the level decoder.
		levels, values, err := newPage().extractV2LevelBuffers(0, 1)
		require.NoError(t, err)
		require.Equal(t, []byte{0x01, 0x00, 0x00, 0x00, 0x03}, levels)
		require.Equal(t, []byte{0x0A, 0x0B, 0x0C}, values)
	})

	t.Run("both dropped when column is required and flat", func(t *testing.T) {
		levels, values, err := newPage().extractV2LevelBuffers(0, 0)
		require.NoError(t, err)
		require.Empty(t, levels)
		require.Equal(t, []byte{0x0A, 0x0B, 0x0C}, values)
	})

	t.Run("decoded size limit counts level bytes", func(t *testing.T) {
		page := newPage()
		page.compressor = compress.DefaultCompressor().WithMaxDecompressedSize(5)
		_, _, err := page.extractV2LevelBuffers(1, 1)
		require.ErrorIs(t, err, compress.ErrDecompressedSizeExceeded)
		page.compressor = compress.DefaultCompressor().WithMaxDecompressedSize(6)
		_, _, err = page.extractV2LevelBuffers(1, 1)
		require.NoError(t, err)
	})

	t.Run("page contradicting the schema is rejected", func(t *testing.T) {
		// Wires up validateV2LevelSections: no repetition levels on a column
		// that repeats would have the definition levels read as repetition ones.
		page := newPage()
		page.Header.DataPageHeaderV2.RepetitionLevelsByteLength = 0

		_, _, err := page.extractV2LevelBuffers(1, 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "carries no repetition levels")
	})
}

func TestGetRLDLFromRawData_V2InvalidLevels(t *testing.T) {
	schemaHandler, schemaHandlerErr := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{
			Name:           "parquet_go_root",
			NumChildren:    common.ToPtr(int32(1)),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "col",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
	})
	require.NoError(t, schemaHandlerErr)

	page := NewDataPage()
	page.Header.Type = format.PageType_DATA_PAGE_V2
	page.Header.DataPageHeaderV2 = &format.DataPageHeaderV2{
		NumValues:                  1,
		DefinitionLevelsByteLength: -1,
	}
	page.Path = []string{"Parquet_go_root", "Col"}
	page.CompressType = format.CompressionCodec_UNCOMPRESSED

	_, _, err := page.GetRLDLFromRawData(schemaHandler)
	require.ErrorContains(t, err, "extract v2 level buffers")

	page.Path = []string{"Parquet_go_root", "Missing"}
	_, _, err = page.GetRLDLFromRawData(schemaHandler)
	require.EqualError(t, err, "column Parquet_go_root.Missing is not in the schema")
}

func TestDecodeDataPageLevels_DefinitionLevelError(t *testing.T) {
	schemaHandler, schemaHandlerErr := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{
			Name:           "parquet_go_root",
			NumChildren:    common.ToPtr(int32(1)),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "opt_col",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL),
		},
	})
	require.NoError(t, schemaHandlerErr)

	page := NewDataPage()
	page.Header.Type = format.PageType_DATA_PAGE
	page.Header.DataPageHeader = &format.DataPageHeader{
		NumValues: 3,
		Encoding:  format.Encoding_PLAIN,
	}
	page.Path = []string{schemaHandler.GetRootInName(), "Opt_col"}
	page.CompressType = format.CompressionCodec_UNCOMPRESSED
	page.RawData = []byte{} // no definition-level bytes for an OPTIONAL column

	_, _, err := page.GetRLDLFromRawData(schemaHandler)
	require.Error(t, err)
	require.Contains(t, err.Error(), "definition levels")
}

func TestGetRLDLFromRawDataCompressedV2Batches(t *testing.T) {
	sh := testSchemaHandler(t)
	values := make([]any, PageBatchSize+1)
	for i := range values {
		values[i] = int32(7)
	}
	raw, err := encoding.WritePlainINT32(values)
	require.NoError(t, err)
	compressed, err := compress.DefaultCompressor().Compress(raw, format.CompressionCodec_SNAPPY)
	require.NoError(t, err)
	p := NewDataPage()
	p.Path = common.StrToPath(sh.IndexMap[1])
	p.Schema = sh.SchemaElements[1]
	p.CompressType = format.CompressionCodec_SNAPPY
	p.RawData = compressed
	p.Header = &format.PageHeader{Type: format.PageType_DATA_PAGE_V2, UncompressedPageSize: int32(len(raw)), DataPageHeaderV2: &format.DataPageHeaderV2{NumValues: int32(len(values)), Encoding: format.Encoding_PLAIN, IsCompressed: true}}
	n, _, err := p.GetRLDLFromRawData(sh)
	require.NoError(t, err)
	require.Equal(t, int64(PageBatchSize), n)
	n, _, err = p.GetRLDLFromRawData(sh)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.NoError(t, p.GetValueFromRawData())
	require.Equal(t, []any{int32(7)}, p.DataTable.Values)
	p.decoder = nil
	p.RawData = []byte{0xff}
	_, _, err = p.GetRLDLFromRawData(sh)
	require.ErrorContains(t, err, "uncompress data page v2")
}

func TestGetRLDLFromRawData_UncompressedSizeLimit(t *testing.T) {
	page := NewDataPage()
	page.CompressType = format.CompressionCodec_UNCOMPRESSED
	page.RawData = make([]byte, 8)
	page.compressor = compress.DefaultCompressor().WithMaxDecompressedSize(7)
	_, _, err := page.GetRLDLFromRawData(nil)
	require.ErrorIs(t, err, compress.ErrDecompressedSizeExceeded)
}
