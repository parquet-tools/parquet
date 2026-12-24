package reader

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/writer"
)

func (m *mockColumnBufferFileReader) SetShouldFail(shouldFail bool) {
	m.shouldFail = shouldFail
}

// Helper function to create a mock schema handler with basic setup
func newMockSchemaHandler() *schema.SchemaHandler {
	return &schema.SchemaHandler{
		SchemaElements: []*format.SchemaElement{
			{
				Name: "root",
			},
		},
		Infos: []*schema.Tag{
			{
				InName: "root",
				ExName: "root",
			},
		},
		MapIndex: make(map[string]int32),
		IndexMap: make(map[int32]string),
	}
}

// helper to build a minimal schema handler containing a root and one leaf at the given path
func newSchemaHandlerWithPath(path string) *schema.SchemaHandler {
	sh := &schema.SchemaHandler{
		SchemaElements: []*format.SchemaElement{
			{ // 0: root
				Name: "root",
			},
			{ // 1: leaf
				Name: path,
				Type: common.ToPtr(format.Type_INT64),
			},
		},
		Infos:    []*schema.Tag{{InName: "root", ExName: "root"}},
		MapIndex: make(map[string]int32),
		IndexMap: make(map[int32]string),
	}
	fq := common.PathToStr([]string{"root", path})
	sh.MapIndex[fq] = 1
	sh.IndexMap[1] = fq
	return sh
}

func TestNewColumnBuffer(t *testing.T) {
	tests := []struct {
		name           string
		setupFile      func() (io.ReaderAt, int64)
		setupFooter    func() *format.FileMetaData
		setupSchema    func() *schema.SchemaHandler
		pathStr        string
		expectError    bool
		expectedError  string
		validateResult func(t *testing.T, cb *ColumnBufferType)
	}{
		{
			name: "nil_file",
			setupFile: func() (io.ReaderAt, int64) {
				return nil, 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:       "test.field",
			expectError:   true,
			expectedError: "reader is nil",
		},
		{
			name: "typed_nil_file",
			setupFile: func() (io.ReaderAt, int64) {
				return (*bytes.Reader)(nil), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:       "test.field",
			expectError:   true,
			expectedError: "reader is nil",
		},
		{
			name: "negative_size",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), -1
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:       "test.field",
			expectError:   true,
			expectedError: "negative file size",
		},
		{
			name: "nil_footer",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return nil
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:       "test.field",
			expectError:   true,
			expectedError: "footer is nil",
		},
		{
			name: "nil_schema_handler",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{
					RowGroups: []*format.RowGroup{},
				}
			},
			setupSchema: func() *schema.SchemaHandler {
				return nil
			},
			pathStr:       "test.field",
			expectError:   true,
			expectedError: "schema handler is nil",
		},
		{
			name: "empty_path",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{
					RowGroups: []*format.RowGroup{},
				}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:     "",
			expectError: false, // Empty footer means NextRowGroup returns EOF which is handled
			validateResult: func(t *testing.T, cb *ColumnBufferType) {
				require.Empty(t, cb.PathStr)
				require.Equal(t, int64(-1), cb.DataTableNumRows)
				require.Equal(t, int64(0), cb.RowGroupIndex)
			},
		},
		{
			name: "empty_footer_success",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{
					RowGroups: []*format.RowGroup{}, // Empty row groups
				}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:     "test.field",
			expectError: false, // Empty footer means NextRowGroup returns EOF which is handled
			validateResult: func(t *testing.T, cb *ColumnBufferType) {
				require.Equal(t, "test.field", cb.PathStr)
				require.Equal(t, int64(-1), cb.DataTableNumRows)
				require.Equal(t, int64(0), cb.RowGroupIndex)
			},
		},
		{
			name: "single_row_group_column_not_found",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{
					RowGroups: []*format.RowGroup{
						{
							Columns: []*format.ColumnChunk{
								{
									MetaData: &format.ColumnMetaData{
										PathInSchema: []string{"other_field"},
									},
								},
							},
						},
					},
				}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:       "test.field",
			expectError:   true,
			expectedError: `[NextRowGroup] Column not found: "test.field"`,
		},
		{
			name: "single_row_group_column_found",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{
					RowGroups: []*format.RowGroup{
						{
							Columns: []*format.ColumnChunk{
								{
									MetaData: &format.ColumnMetaData{
										PathInSchema:   []string{"test_field"},
										DataPageOffset: int64(100),
									},
									FilePath: nil,
								},
							},
						},
					},
				}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:     common.PathToStr([]string{"root", "test_field"}),
			expectError: false,
			validateResult: func(t *testing.T, cb *ColumnBufferType) {
				require.Equal(t, common.PathToStr([]string{"root", "test_field"}), cb.PathStr)
				require.Equal(t, int64(1), cb.RowGroupIndex)
				require.NotNil(t, cb.ChunkHeader)
				require.Equal(t, int64(-1), cb.DataTableNumRows)
			},
		},
		{
			name: "multiple_columns_correct_match",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{
					RowGroups: []*format.RowGroup{
						{
							Columns: []*format.ColumnChunk{
								{
									MetaData: &format.ColumnMetaData{
										PathInSchema:   []string{"field1"},
										DataPageOffset: int64(50),
									},
								},
								{
									MetaData: &format.ColumnMetaData{
										PathInSchema:   []string{"field2"},
										DataPageOffset: int64(100),
									},
								},
								{
									MetaData: &format.ColumnMetaData{
										PathInSchema:   []string{"target_field"},
										DataPageOffset: int64(150),
									},
								},
							},
						},
					},
				}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:     common.PathToStr([]string{"root", "target_field"}),
			expectError: false,
			validateResult: func(t *testing.T, cb *ColumnBufferType) {
				require.Equal(t, common.PathToStr([]string{"root", "target_field"}), cb.PathStr)
				// Should find the third column (index 2)
				require.NotNil(t, cb.ChunkHeader)
				expectedPath := []string{"target_field"}
				actualPath := cb.ChunkHeader.MetaData.GetPathInSchema()
				require.Len(t, actualPath, len(expectedPath))
				require.Equal(t, expectedPath[0], actualPath[0])
			},
		},
		{
			name: "with_dictionary_page_offset",
			setupFile: func() (io.ReaderAt, int64) {
				return newMockColumnBufferFileReader([]byte{}), 0
			},
			setupFooter: func() *format.FileMetaData {
				return &format.FileMetaData{
					RowGroups: []*format.RowGroup{
						{
							Columns: []*format.ColumnChunk{
								{
									MetaData: &format.ColumnMetaData{
										PathInSchema:         []string{"dict_field"},
										DataPageOffset:       int64(200),
										DictionaryPageOffset: common.ToPtr(int64(100)), // Dictionary comes before data
									},
								},
							},
						},
					},
				}
			},
			setupSchema: func() *schema.SchemaHandler {
				return newMockSchemaHandler()
			},
			pathStr:     common.PathToStr([]string{"root", "dict_field"}),
			expectError: false,
			validateResult: func(t *testing.T, cb *ColumnBufferType) {
				require.Equal(t, common.PathToStr([]string{"root", "dict_field"}), cb.PathStr)
				require.NotNil(t, cb.ChunkHeader)
				// The function should use dictionary page offset when available
				require.NotNil(t, cb.ChunkHeader.MetaData.DictionaryPageOffset)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pFile, size := tt.setupFile()
			footer := tt.setupFooter()
			schemaHandler := tt.setupSchema()

			result, err := NewColumnBuffer(pFile, size, footer, schemaHandler, tt.pathStr, nil)

			if tt.expectError {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectedError)
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.NotNil(t, result)

				// Validate basic fields are set correctly
				require.Equal(t, footer, result.Footer)
				require.Equal(t, schemaHandler, result.SchemaHandler)
				require.Equal(t, tt.pathStr, result.PathStr)
				require.NotNil(t, result.r)

				if tt.validateResult != nil {
					tt.validateResult(t, result)
				}
			}
		})
	}
}

// A standalone buffer must not take the chunk of a file name holding the delimiter for the nested column it spells.
func TestNewColumnBufferKeepsDelimiterNamesApart(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=A","Fields":[{"Tag":"name=B, type=INT64"}]}]}`)
	require.NoError(t, err)
	inPath := common.PathToStr([]string{"Root", "A", "B"})
	require.Contains(t, sh.MapIndex, inPath)
	footer := func(path ...string) *format.FileMetaData {
		return &format.FileMetaData{NumRows: 1, RowGroups: []*format.RowGroup{{NumRows: 1, Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
			PathInSchema: path, DataPageOffset: 4, NumValues: 1, Type: format.Type_INT64, Codec: format.CompressionCodec_UNCOMPRESSED,
		}}}}}}
	}
	file := newMockColumnBufferFileReader(make([]byte, 64))
	_, err = NewColumnBuffer(file, file.Size(), footer("A", "B"), sh, inPath, nil)
	require.NoError(t, err)
	_, err = NewColumnBuffer(file, file.Size(), footer("A\x01B"), sh, inPath, nil)
	require.ErrorContains(t, err, "Column not found")
}

func TestNewColumnBuffer_EdgeCases(t *testing.T) {
	t.Run("complex_nested_path", func(t *testing.T) {
		mockFile := newMockColumnBufferFileReader([]byte{})
		footer := &format.FileMetaData{
			RowGroups: []*format.RowGroup{
				{
					Columns: []*format.ColumnChunk{
						{
							MetaData: &format.ColumnMetaData{
								PathInSchema:   []string{"nested", "deep", "field"},
								DataPageOffset: int64(100),
							},
						},
					},
				},
			},
		}
		schemaHandler := newMockSchemaHandler()

		result, err := NewColumnBuffer(mockFile, mockFile.Size(), footer, schemaHandler, common.PathToStr([]string{"root", "nested", "deep", "field"}), nil)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, common.PathToStr([]string{"root", "nested", "deep", "field"}), result.PathStr)
	})

	t.Run("file_path_specified", func(t *testing.T) {
		mockFile := newMockColumnBufferFileReader([]byte{})
		filePath := "external_file.parquet"
		footer := &format.FileMetaData{
			RowGroups: []*format.RowGroup{
				{
					Columns: []*format.ColumnChunk{
						{
							MetaData: &format.ColumnMetaData{
								PathInSchema:   []string{"external_field"},
								DataPageOffset: int64(100),
							},
							FilePath: &filePath,
						},
					},
				},
			},
		}
		schemaHandler := newMockSchemaHandler()

		result, err := NewColumnBuffer(mockFile, mockFile.Size(), footer, schemaHandler, common.PathToStr([]string{"root", "external_field"}), nil)
		require.ErrorContains(t, err, `external column chunk "external_file.parquet" is not supported`)
		require.Nil(t, result)
	})

	t.Run("readrows_with_error_propagates", func(t *testing.T) {
		footer := &format.FileMetaData{
			NumRows: 1,
			RowGroups: []*format.RowGroup{{
				Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{PathInSchema: []string{"leaf"}, DataPageOffset: 0, NumValues: 1, Type: format.Type_INT64, Codec: format.CompressionCodec_UNCOMPRESSED}}},
			}},
		}
		sh := newSchemaHandlerWithPath("bogus") // MapIndex includes root.bogus
		cb := &ColumnBufferType{Footer: footer, SchemaHandler: sh, PathStr: common.PathToStr([]string{"root", "bogus"}), DataTableNumRows: -1}

		_, _, err := cb.ReadRows(1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Column not found")
	})

	t.Run("skiprows_with_error_propagates", func(t *testing.T) {
		footer := &format.FileMetaData{
			NumRows: 1,
			RowGroups: []*format.RowGroup{{
				Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{PathInSchema: []string{"leaf"}, DataPageOffset: 0, NumValues: 1, Type: format.Type_INT64, Codec: format.CompressionCodec_UNCOMPRESSED}}},
			}},
		}
		sh := newSchemaHandlerWithPath("bogus")
		cb := &ColumnBufferType{Footer: footer, SchemaHandler: sh, PathStr: common.PathToStr([]string{"root", "bogus"}), DataTableNumRows: -1}

		_, err := cb.SkipRows(1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Column not found")
	})

	t.Run("gettype_error_on_corrupted_schema", func(t *testing.T) {
		mockFile := newMockColumnBufferFileReader([]byte{})
		footer := &format.FileMetaData{RowGroups: []*format.RowGroup{}}
		sh := &schema.SchemaHandler{
			SchemaElements: []*format.SchemaElement{{Name: "root"}, {Name: "badfield"}}, // No Type set
			MapIndex:       map[string]int32{common.PathToStr([]string{"root", "badfield"}): 1},
		}

		cb, err := NewColumnBuffer(mockFile, mockFile.Size(), footer, sh, common.PathToStr([]string{"root", "badfield"}), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "corrupt or unsupported schema")
		require.Nil(t, cb)
	})

	t.Run("nextrowgroup_no_increment_when_empty", func(t *testing.T) {
		mockFile := newMockColumnBufferFileReader([]byte{})
		footer := &format.FileMetaData{RowGroups: []*format.RowGroup{}}
		sh := newSchemaHandlerWithPath("leaf")

		cb := &ColumnBufferType{
			r: mockFile, fileSize: mockFile.Size(), Footer: footer, SchemaHandler: sh,
			PathStr: common.PathToStr([]string{"root", "leaf"}), DataTableNumRows: -1, RowGroupIndex: 0,
		}

		err := cb.NextRowGroup()
		require.Equal(t, io.EOF, err)
		require.Equal(t, int64(-1), cb.DataTableNumRows) // Should NOT increment
	})
}

func TestNewColumnBuffer_ExternalFilePathRejected(t *testing.T) {
	mockFile := newMockColumnBufferFileReader([]byte{})
	filePath := "external.parquet"
	footer := &format.FileMetaData{
		RowGroups: []*format.RowGroup{
			{Columns: []*format.ColumnChunk{{
				MetaData: &format.ColumnMetaData{
					PathInSchema:   []string{"leaf"},
					DataPageOffset: 0,
					NumValues:      1,
					Type:           format.Type_INT64,
					Codec:          format.CompressionCodec_UNCOMPRESSED,
				},
				FilePath: &filePath,
			}}},
		},
	}
	sh := newSchemaHandlerWithPath("leaf")

	cb, err := NewColumnBuffer(mockFile, mockFile.Size(), footer, sh, common.PathToStr([]string{"root", "leaf"}), nil)
	require.ErrorContains(t, err, `external column chunk "external.parquet" is not supported`)
	require.Nil(t, cb)
}

// skipCountRecord is a single-column row used to build real multi-page fixtures.
type skipCountRecord struct {
	V int64 `parquet:"name=v, type=INT64"`
}

type dictionaryRecord struct {
	V string `parquet:"name=v, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

// newDictionaryOnlyChunkBuffer builds a chunk containing a valid dictionary page
// followed immediately by EOF, with metadata that still declares data values.
func newDictionaryOnlyChunkBuffer(t *testing.T) *ColumnBufferType {
	t.Helper()

	ctx := context.Background()
	fw := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(ctx, fw, new(dictionaryRecord))
	require.NoError(t, err)
	for _, value := range []string{"a", "b", "a"} {
		require.NoError(t, pw.Write(ctx, dictionaryRecord{V: value}))
	}
	require.NoError(t, pw.WriteStop(ctx))

	src, err := NewParquetReader(ctx, bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), new(dictionaryRecord))
	require.NoError(t, err)
	md := src.Footer.RowGroups[0].Columns[0].MetaData
	require.NotNil(t, md.DictionaryPageOffset)

	dictionaryBytes := fw.Bytes()[*md.DictionaryPageOffset:md.DataPageOffset]
	dictionaryOffset := int64(0)
	footer := &format.FileMetaData{
		NumRows: 3,
		Schema:  src.Footer.Schema,
		RowGroups: []*format.RowGroup{{
			NumRows: 3,
			Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				Type:                 md.Type,
				Encodings:            md.Encodings,
				PathInSchema:         md.PathInSchema,
				Codec:                md.Codec,
				NumValues:            md.NumValues,
				TotalCompressedSize:  int64(len(dictionaryBytes)),
				DataPageOffset:       int64(len(dictionaryBytes)),
				DictionaryPageOffset: &dictionaryOffset,
			}}},
		}},
	}
	cb, err := NewColumnBuffer(bytes.NewReader(dictionaryBytes), int64(len(dictionaryBytes)), footer, src.SchemaHandler, src.SchemaHandler.ValueColumns[0], nil)
	require.NoError(t, err)
	return cb
}

// buildThreeRowPage returns the bytes of one uncompressed page of rows 0 to 2 and its source
// reader, for splicing into synthetic footers.
func buildThreeRowPage(t *testing.T) ([]byte, *format.ColumnMetaData, *ParquetReader) {
	t.Helper()
	fw := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(skipCountRecord),
		writer.WithPageSize(1<<20), writer.WithRowGroupSize(1<<30),
		writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED))
	require.NoError(t, err)
	for i := range int64(3) {
		require.NoError(t, pw.Write(context.Background(), skipCountRecord{V: i}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))

	src, err := NewParquetReader(context.Background(), bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), new(skipCountRecord))
	require.NoError(t, err)
	md := src.Footer.RowGroups[0].Columns[0].MetaData
	require.Nil(t, md.DictionaryPageOffset, "fixture assumes a single data page with no dictionary")
	return fw.Bytes()[md.DataPageOffset : md.DataPageOffset+md.TotalCompressedSize], md, src
}

func chunkFor(md *format.ColumnMetaData, offset, numValues, totalCompressedSize int64) *format.ColumnChunk {
	return &format.ColumnChunk{MetaData: &format.ColumnMetaData{
		PathInSchema:        md.PathInSchema,
		Type:                md.Type,
		Codec:               md.Codec,
		Encodings:           md.Encodings,
		DataPageOffset:      offset,
		NumValues:           numValues,
		TotalCompressedSize: totalCompressedSize,
	}}
}

// newTruncatedChunkBuffer builds a column buffer over a chunk that declares 5 values
// but is backed by a single real 3-row data page followed immediately by EOF.
func newTruncatedChunkBuffer(t *testing.T) *ColumnBufferType {
	t.Helper()
	pageBytes, md, src := buildThreeRowPage(t)
	footer := &format.FileMetaData{
		NumRows: 5,
		Schema:  src.Footer.Schema,
		RowGroups: []*format.RowGroup{
			{NumRows: 5, Columns: []*format.ColumnChunk{chunkFor(md, 0, 5, int64(len(pageBytes)))}},
		},
	}
	cb, err := NewColumnBuffer(bytes.NewReader(pageBytes), int64(len(pageBytes)), footer, src.SchemaHandler, src.SchemaHandler.ValueColumns[0], nil)
	require.NoError(t, err)
	return cb
}

// TestNextRowGroup_NilColumnMetaData checks that a chunk with no MetaData, which fuzzing found,
// is skipped rather than dereferenced.
func TestNextRowGroup_NilColumnMetaData(t *testing.T) {
	sh, shErr := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "parquet_go_root", NumChildren: common.ToPtr(int32(1)), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
		{Name: "col", Type: common.ToPtr(format.Type_INT32), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
	})
	require.NoError(t, shErr)
	footer := &format.FileMetaData{
		NumRows: 1,
		RowGroups: []*format.RowGroup{
			{NumRows: 1, Columns: []*format.ColumnChunk{{MetaData: nil}}},
		},
	}
	pf := bytes.NewReader([]byte("PAR1\x00\x00\x00\x00PAR1"))

	require.NotPanics(t, func() {
		// Unmatched path: the nil-metadata chunk is skipped, yielding a
		// "column not found" error rather than a panic.
		_, err := NewColumnBuffer(pf, pf.Size(), footer, sh, "Parquet_go_root\x01Missing", nil)
		require.Error(t, err)
	})
}

func TestNewColumnBufferFirstRowGroupErrorNamesColumn(t *testing.T) {
	type row struct {
		Renamed int64 `parquet:"name=b, type=INT64"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	footer := &format.FileMetaData{RowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{{
		MetaData: &format.ColumnMetaData{PathInSchema: []string{"b"}, TotalCompressedSize: -1},
	}}}}}
	_, err = NewColumnBuffer(newMockColumnBufferFileReader(nil), 0, footer, sh, sh.ValueColumns[0], nil)
	require.EqualError(t, err, "column b: advance to first row group: column chunk compressed size is negative: -1")
}

type storedPathRow struct {
	ID       int64  `parquet:"name=id, type=INT64" json:"id"`
	ShoeName string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, bloomfilter=true" json:"shoe_name"`
}

// writeStoredPathParquet writes three rows, one row group each, then lets mutate change the footer.
func writeStoredPathParquet(t *testing.T, mutate func(*format.FileMetaData)) []byte {
	t.Helper()
	return rewriteFooter(t, writeStoredPathRows(t), mutate)
}

// writeStoredPathRows writes three rows, one row group each.
func writeStoredPathRows(t *testing.T, opts ...writer.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(storedPathRow), append([]writer.WriterOption{writer.WithNP(1)}, opts...)...)
	require.NoError(t, err)
	for _, row := range []storedPathRow{{1, "a"}, {2, "b"}, {3, "c"}} {
		require.NoError(t, pw.Write(context.Background(), row))
		require.NoError(t, pw.Flush(context.Background(), true))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

// storedPathCorruptions break the stored paths of writeStoredPathRows' chunks.
var storedPathCorruptions = map[string]func(*format.FileMetaData){
	// Like apache/parquet-testing bad_data/ARROW-GH-41317.parquet.
	"corrupt-path": func(f *format.FileMetaData) {
		f.RowGroups[1].Columns[1].MetaData.PathInSchema = []string{"shoeWname"}
	},
	"corrupt-path-first-row-group": func(f *format.FileMetaData) {
		f.RowGroups[0].Columns[1].MetaData.PathInSchema = []string{"shoeWname"}
	},
	"swapped-paths": func(f *format.FileMetaData) {
		// A column-key chunk under an encrypted footer stores its path only in crypto metadata.
		a, b := f.RowGroups[1].Columns[0], f.RowGroups[1].Columns[1].MetaData
		if a.MetaData == nil {
			b.PathInSchema = a.CryptoMetadata.ENCRYPTION_WITH_COLUMN_KEY.PathInSchema
			return
		}
		a.MetaData.PathInSchema, b.PathInSchema = b.PathInSchema, a.MetaData.PathInSchema
	},
}

func TestColumnChunksMatchByPosition(t *testing.T) {
	ctx := context.Background()
	for name, mutate := range storedPathCorruptions {
		t.Run(name, func(t *testing.T) {
			data := writeStoredPathParquet(t, mutate)
			open := func(t *testing.T, obj any) *ParquetReader {
				t.Helper()
				pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), obj, WithNP(1))
				require.NoError(t, err)
				t.Cleanup(func() { _ = pr.ReadStop(context.Background()) })
				return pr
			}

			for objName, obj := range map[string]any{"file-schema": nil, "struct": new(storedPathRow)} {
				t.Run(objName, func(t *testing.T) {
					rows, err := open(t, obj).ReadByNumber(ctx, 3)
					require.NoError(t, err)
					got, err := json.Marshal(rows)
					require.NoError(t, err)
					require.JSONEq(t, `[{"id":1,"shoe_name":"a"},{"id":2,"shoe_name":"b"},{"id":3,"shoe_name":"c"}]`, string(got))
				})
			}

			t.Run("column", func(t *testing.T) {
				pr := open(t, nil)
				require.NoError(t, pr.SkipRowsByIndex(ctx, 1, 1))
				values, _, _, err := pr.ReadColumnByIndex(ctx, 1, 2)
				require.NoError(t, err)
				require.Equal(t, []any{"b", "c"}, values)
			})

			// Page bounds decode with the type of the chunk's own leaf, so a valid index survives.
			t.Run("column-index", func(t *testing.T) {
				pr := open(t, new(storedPathRow))
				for rowGroup, want := range []string{"a", "b", "c"} {
					index, err := pr.ReadColumnIndex(ctx, rowGroup, 1)
					require.NoError(t, err)
					require.NotNil(t, index)
					require.Equal(t, [][]byte{[]byte(want)}, index.MinValues)
				}
			})

			t.Run("standalone", func(t *testing.T) {
				pr := open(t, nil)
				want := [][]any{{int64(1), int64(2), int64(3)}, {"a", "b", "c"}}
				for i, path := range pr.SchemaHandler.ValueColumns {
					cb, err := NewColumnBuffer(pr.r, pr.fileSize, pr.Footer, pr.SchemaHandler, path, nil)
					require.NoError(t, err)
					table, _, err := cb.ReadRows(3)
					require.NoError(t, err)
					require.Equal(t, want[i], table.Values)
				}
			})

			t.Run("bloom-filter", func(t *testing.T) {
				pr := open(t, nil)
				found, err := pr.BloomFilterCheck(ctx, columnpath.Path{"shoe_name"}, 1, "b")
				require.NoError(t, err)
				require.True(t, found)
				// A chunk without a filter reports every value as possibly present.
				found, err = pr.BloomFilterCheck(ctx, columnpath.Path{"shoe_name"}, 1, "a")
				require.NoError(t, err)
				require.False(t, found)
			})
		})
	}
}

func TestEncryptedColumnChunksMatchByPosition(t *testing.T) {
	type reorderedRow struct {
		ShoeName string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		ID       int64  `parquet:"name=id, type=INT64"`
	}
	type shoeNameRow struct {
		ShoeName string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	ctx := context.Background()
	footerKey, idKey := []byte("0123456789abcdef"), []byte("fedcba9876543210")
	// Each chunk decrypts only with its own key and its own position in the AAD.
	encrypted := writeStoredPathRows(t,
		writer.WithFooterKey(footerKey),
		writer.WithColumnEncrypted(columnpath.Path{"id"}, writer.ColumnKey(idKey)),
		writer.WithColumnEncrypted(columnpath.Path{"shoe_name"}),
	)
	for name, mutate := range storedPathCorruptions {
		t.Run(name, func(t *testing.T) {
			data := rewriteEncryptedFooter(t, encrypted, footerKey, mutate)
			open := func(t *testing.T, obj any, opts ...ReaderOption) *ParquetReader {
				t.Helper()
				pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), obj, append(opts, WithNP(1))...)
				require.NoError(t, err)
				t.Cleanup(func() { _ = pr.ReadStop(context.Background()) })
				return pr
			}

			t.Run("reordered-fields", func(t *testing.T) {
				rows := make([]reorderedRow, 3)
				require.NoError(t, open(t, new(reorderedRow), WithFooterKey(footerKey), WithColumnKey(columnpath.Path{"id"}, idKey)).Read(ctx, &rows))
				require.Equal(t, []reorderedRow{{"a", 1}, {"b", 2}, {"c", 3}}, rows)
			})

			// Without id's key, reading its chunk instead of shoe_name's would fail.
			t.Run("without-unread-column-key", func(t *testing.T) {
				rows := make([]shoeNameRow, 3)
				require.NoError(t, open(t, new(shoeNameRow), WithFooterKey(footerKey)).Read(ctx, &rows))
				require.Equal(t, []shoeNameRow{{"a"}, {"b"}, {"c"}}, rows)
			})

			t.Run("column", func(t *testing.T) {
				pr := open(t, nil, WithFooterKey(footerKey))
				require.NoError(t, pr.SkipRowsByIndex(ctx, 1, 1))
				values, _, _, err := pr.ReadColumnByIndex(ctx, 1, 2)
				require.NoError(t, err)
				require.Equal(t, []any{"b", "c"}, values)
			})

			t.Run("bloom-filter", func(t *testing.T) {
				pr := open(t, nil, WithFooterKey(footerKey))
				for rowGroup, value := range []string{"a", "b", "c"} {
					found, err := pr.BloomFilterCheck(ctx, columnpath.Path{"shoe_name"}, rowGroup, value)
					require.NoError(t, err)
					require.True(t, found)
				}
				found, err := pr.BloomFilterCheck(ctx, columnpath.Path{"shoe_name"}, 1, "a")
				require.NoError(t, err)
				require.False(t, found)
			})
		})
	}
}

func TestColumnChunksMatchSiblingsDifferingInCase(t *testing.T) {
	ctx := context.Background()
	data := writeFooterTestParquet(t, new(footerCaseSiblingsRecord), footerCaseSiblingsRecord{Lower: 1, Upper: 2})
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(footerSelectedRecord), WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// foo and Foo share one internal path in the file schema, so only their own names tell the leaves apart.
	rows := make([]footerSelectedRecord, 1)
	require.NoError(t, pr.Read(ctx, &rows))
	require.Equal(t, int32(2), rows[0].Selected)
}

func TestColumnChunksMatchByPositionErrors(t *testing.T) {
	ctx := context.Background()
	testCases := map[string]struct {
		mutate func(*format.RowGroup)
		errMsg string
	}{
		"missing-chunk": {
			mutate: func(rg *format.RowGroup) { rg.Columns = rg.Columns[:1] },
			errMsg: "has 1 column chunks for 2 leaf columns",
		},
		"extra-chunk": {
			mutate: func(rg *format.RowGroup) { rg.Columns = append(rg.Columns, rg.Columns[1]) },
			errMsg: "has 3 column chunks for 2 leaf columns",
		},
		"nil-metadata": {
			mutate: func(rg *format.RowGroup) { rg.Columns[1].MetaData = nil },
			errMsg: "column chunk 1 has no metadata",
		},
	}
	for name, tc := range testCases {
		for _, rowGroup := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s/row-group-%d", name, rowGroup), func(t *testing.T) {
				data := writeStoredPathParquet(t, func(f *format.FileMetaData) { tc.mutate(f.RowGroups[rowGroup]) })
				errMsg := fmt.Sprintf("row group %d %s", rowGroup, tc.errMsg)

				pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
				if err == nil {
					defer func() { _ = pr.ReadStop(context.Background()) }()
					_, err = pr.ReadByNumber(ctx, 3)
				}
				require.ErrorContains(t, err, errMsg)

				// The footer is changed after opening, so these lookups meet the bad row group first.
				storedData := writeStoredPathParquet(t, func(*format.FileMetaData) {})
				pr, err = NewParquetReader(ctx, bytes.NewReader(storedData), int64(len(storedData)), nil, WithNP(1))
				require.NoError(t, err)
				defer func() { _ = pr.ReadStop(context.Background()) }()
				tc.mutate(pr.Footer.RowGroups[rowGroup])
				cb, err := NewColumnBuffer(pr.r, pr.fileSize, pr.Footer, pr.SchemaHandler, pr.SchemaHandler.ValueColumns[1], nil)
				if err == nil {
					_, _, err = cb.ReadRows(3)
				}
				require.ErrorContains(t, err, errMsg)
				_, err = pr.BloomFilterCheck(ctx, columnpath.Path{"shoe_name"}, rowGroup, "a")
				require.ErrorContains(t, err, errMsg)
			})
		}
	}
}

func TestColumnChunksMatchStoredPathsWithoutFileSchema(t *testing.T) {
	ctx := context.Background()
	storedData := writeStoredPathParquet(t, func(*format.FileMetaData) {})
	pr, err := NewParquetReader(ctx, bytes.NewReader(storedData), int64(len(storedData)), nil, WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// A manually assembled reader may lack a valid file schema, leaving only stored paths.
	pr.fileSchema = nil
	found, err := pr.BloomFilterCheck(ctx, columnpath.Path{"shoe_name"}, 1, "b")
	require.NoError(t, err)
	require.True(t, found)
	pr.Footer.RowGroups[1].Columns[1].MetaData.PathInSchema = []string{"shoeWname"}
	_, err = pr.BloomFilterCheck(ctx, columnpath.Path{"shoe_name"}, 1, "b")
	require.EqualError(t, err, `column shoe_name not found in row group 1`)
}

func TestMissingColumnChunk(t *testing.T) {
	page, md, src := buildThreeRowPage(t)
	size := int64(len(page))
	for _, tc := range []struct {
		name                     string
		compressed, uncompressed int64
		wantError                bool
	}{
		{"legacy empty chunk", 0, 0, false},
		{"missing compressed bytes", 0, size, true},
		{"missing entire page", size, size, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newBuffer := func(t *testing.T) *ColumnBufferType {
				t.Helper()
				missing := chunkFor(md, size, 2, tc.compressed)
				missing.MetaData.TotalUncompressedSize = tc.uncompressed
				footer := &format.FileMetaData{
					NumRows: 5, Schema: src.Footer.Schema,
					RowGroups: []*format.RowGroup{
						{NumRows: 3, Columns: []*format.ColumnChunk{chunkFor(md, 0, 3, size)}},
						{NumRows: 2, Columns: []*format.ColumnChunk{missing}},
					},
				}
				cb, err := NewColumnBuffer(bytes.NewReader(page), size, footer, src.SchemaHandler, src.SchemaHandler.ValueColumns[0], nil)
				require.NoError(t, err)
				return cb
			}
			t.Run("read", func(t *testing.T) {
				table, _, err := newBuffer(t).ReadRows(5)
				if tc.wantError {
					require.ErrorIs(t, err, io.ErrUnexpectedEOF)
					require.NotErrorIs(t, err, io.EOF)
					return
				}
				require.NoError(t, err)
				require.Equal(t, []any{int64(0), int64(1), int64(2), nil, nil}, table.Values)
			})
			t.Run("skip", func(t *testing.T) {
				n, err := newBuffer(t).SkipRows(5)
				if tc.wantError {
					require.ErrorIs(t, err, io.ErrUnexpectedEOF)
					require.NotErrorIs(t, err, io.EOF)
					return
				}
				require.NoError(t, err)
				require.Equal(t, int64(5), n)
			})
		})
	}
}

func TestStandaloneDuplicateLeaves(t *testing.T) {
	data := duplicateNameFile(t)
	pr, err := NewParquetColumnReader(t.Context(), bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.Background())) })
	for i, path := range pr.SchemaHandler.ValueColumns {
		cb, err := NewColumnBuffer(bytes.NewReader(data), int64(len(data)), pr.Footer, pr.SchemaHandler, path, nil)
		require.NoError(t, err)
		table, _, err := cb.ReadRows(1)
		require.NoError(t, err)
		require.Equal(t, []any{int32(i + 1)}, table.Values)
	}
}
