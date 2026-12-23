package reader

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/writer"
)

// Mock io.ReaderAt for testing NewColumnBuffer
type mockColumnBufferFileReader struct {
	data       []byte
	shouldFail bool
}

func newMockColumnBufferFileReader(data []byte) *mockColumnBufferFileReader {
	return &mockColumnBufferFileReader{data: data}
}

func (m *mockColumnBufferFileReader) Size() int64 {
	return int64(len(m.data))
}

func (m *mockColumnBufferFileReader) ReadAt(p []byte, off int64) (int, error) {
	if m.shouldFail {
		return 0, fmt.Errorf("mock read error")
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if off >= int64(len(m.data)) {
		return 0, io.EOF
	}
	n := copy(p, m.data[off:])
	if off+int64(n) == int64(len(m.data)) {
		return n, io.EOF
	}
	return n, nil
}

func TestColumnBufferReaderAtFileEnd(t *testing.T) {
	for _, tc := range []struct {
		name      string
		chunkSize int64
		wantErr   error
	}{
		{"complete chunk", 3, nil},
		{"missing chunk byte", 4, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := columnBufferReader{
				buffer:    &ColumnBufferType{r: newMockColumnBufferFileReader([]byte("abc"))},
				remaining: tc.chunkSize,
			}
			buf := make([]byte, 4)
			n, err := r.Read(buf)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, "abc", string(buf[:n]))
		})
	}
}

func TestReadRows(t *testing.T) {
	tests := []struct {
		name           string
		setup          func() *ColumnBufferType
		numRows        int64
		expectedRows   int64
		expectError    bool
		validateResult func(t *testing.T, tbl *layout.Table, n int64)
	}{
		{
			name: "empty_footer_fast_path",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{Footer: &format.FileMetaData{NumRows: 0}}
			},
			numRows:      10,
			expectedRows: 0,
			expectError:  false,
			validateResult: func(t *testing.T, tbl *layout.Table, n int64) {
				require.NotNil(t, tbl)
				require.Len(t, tbl.Values, 0)
			},
		},
		{
			name: "negative_datatable_numrows",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{Footer: &format.FileMetaData{NumRows: 10}, DataTableNumRows: -1}
			},
			numRows:      1,
			expectedRows: 0,
			expectError:  false,
		},
		{
			name: "request_more_than_available",
			setup: func() *ColumnBufferType {
				dt := &layout.Table{
					Values:           []any{int64(1), int64(2), int64(3)},
					DefinitionLevels: []int32{1, 1, 1},
					RepetitionLevels: []int32{0, 0, 0},
				}
				return &ColumnBufferType{Footer: &format.FileMetaData{NumRows: 10}, DataTable: dt, DataTableNumRows: 2}
			},
			numRows:      10,
			expectedRows: 2,
			expectError:  false,
			validateResult: func(t *testing.T, tbl *layout.Table, n int64) {
				require.Len(t, tbl.Values, 2)
			},
		},
		{
			name: "zero_rows_requested",
			setup: func() *ColumnBufferType {
				dt := &layout.Table{
					Values:           []any{int64(1), int64(2)},
					DefinitionLevels: []int32{1, 1},
					RepetitionLevels: []int32{0, 0},
				}
				return &ColumnBufferType{Footer: &format.FileMetaData{NumRows: 2}, DataTable: dt, DataTableNumRows: 2}
			},
			numRows:      0,
			expectedRows: 0,
			expectError:  false,
			validateResult: func(t *testing.T, tbl *layout.Table, n int64) {
				require.Empty(t, tbl.Values)
			},
		},
		{
			name: "negative_rows_requested_does_not_inflate_buffered_count",
			setup: func() *ColumnBufferType {
				dt := &layout.Table{
					Values:           []any{int64(1), int64(2)},
					DefinitionLevels: []int32{1, 1},
					RepetitionLevels: []int32{0, 0},
				}
				return &ColumnBufferType{Footer: &format.FileMetaData{NumRows: 2}, DataTable: dt, DataTableNumRows: 2}
			},
			numRows:      -5,
			expectedRows: 0,
			expectError:  false,
			validateResult: func(t *testing.T, tbl *layout.Table, n int64) {
				require.Empty(t, tbl.Values)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cb := tt.setup()
			before := cb.DataTableNumRows
			tbl, n, err := cb.ReadRows(tt.numRows)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.expectedRows, n)
			if tt.numRows <= 0 {
				require.Equal(t, before, cb.DataTableNumRows)
			}
			if tt.validateResult != nil {
				tt.validateResult(t, tbl, n)
			}
		})
	}
}

// TestAppendNullChunk_FooterOnlyColumnErrors checks that an empty chunk of a column missing from
// the schema map errors rather than appending through a nil DataTable.
func TestAppendNullChunk_FooterOnlyColumnErrors(t *testing.T) {
	data := make([]byte, 64)
	footer := &format.FileMetaData{
		NumRows: 3,
		RowGroups: []*format.RowGroup{
			{NumRows: 3, Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				PathInSchema:   []string{"absent"},
				DataPageOffset: int64(len(data)),
				NumValues:      3,
				Type:           format.Type_INT64,
				Codec:          format.CompressionCodec_UNCOMPRESSED,
			}}}},
		},
	}
	// The schema handler only knows "leaf"; the absent path is footer-only.
	cb, err := NewColumnBuffer(newMockColumnBufferFileReader(data), int64(len(data)), footer, newSchemaHandlerWithPath("leaf"), common.PathToStr([]string{"root", "absent"}), nil)
	require.NoError(t, err)

	require.NotPanics(t, func() {
		n, serr := cb.SkipRows(1)
		require.Error(t, serr)
		require.Contains(t, serr.Error(), "no schema element")
		require.Equal(t, int64(0), n)
	})
}

func TestReadRows_DictionaryOnlyChunkIsTruncated(t *testing.T) {
	table, n, err := newDictionaryOnlyChunkBuffer(t).ReadRows(3)

	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, int64(0), n)
	require.Empty(t, table.Values)
}

// TestReadRows_TruncatedChunkSurfacesErrorWithBufferedRows checks that a chunk declaring more
// values than its pages hold fails, but returns every decoded row.
func TestReadRows_TruncatedChunkSurfacesErrorWithBufferedRows(t *testing.T) {
	cb := newTruncatedChunkBuffer(t)

	tbl, n, err := cb.ReadRows(5)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NotErrorIs(t, err, errColumnExhausted)
	require.Equal(t, int64(3), n, "all buffered rows must be exposed, not one fewer")
	require.Equal(t, []any{int64(0), int64(1), int64(2)}, tbl.Values[:n])
}

// TestReadRows_RepeatedReadAfterTruncation checks that later reads of a truncated chunk keep
// failing with zero rows rather than a phantom one.
func TestReadRows_RepeatedReadAfterTruncation(t *testing.T) {
	cb := newTruncatedChunkBuffer(t)

	_, n, err := cb.ReadRows(5)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, int64(3), n)

	for range 3 {
		tbl, n, err := cb.ReadRows(1)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, int64(0), n, "no rows remain in a truncated chunk")
		require.Empty(t, tbl.Values[:n])
	}
}

// TestReadRows_EmptyChunkUsesRowGroupNumRows checks that an empty repeated chunk yields one null
// per row, not per value, which would misalign the columns.
func TestReadRows_EmptyChunkUsesRowGroupNumRows(t *testing.T) {
	data := make([]byte, 64)
	footer := &format.FileMetaData{
		NumRows: 2,
		RowGroups: []*format.RowGroup{
			// Two rows, but the chunk declares five leaf values (a repeated column).
			{NumRows: 2, Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				PathInSchema:   []string{"leaf"},
				DataPageOffset: int64(len(data)),
				NumValues:      5,
				Type:           format.Type_INT64,
				Codec:          format.CompressionCodec_UNCOMPRESSED,
			}}}},
		},
	}
	cb, err := NewColumnBuffer(newMockColumnBufferFileReader(data), int64(len(data)), footer, newSchemaHandlerWithPath("leaf"), common.PathToStr([]string{"root", "leaf"}), nil)
	require.NoError(t, err)

	tbl, n, err := cb.ReadRows(10)
	require.NoError(t, err)
	require.Equal(t, int64(2), n, "one null row per row-group row, not one per declared value")
	require.Equal(t, []any{nil, nil}, tbl.Values[:n])
	require.Equal(t, int64(5), cb.ChunkReadValues, "the declared value count is still accounted")
}

// TestReadRows_RepeatedReadAfterExhaustion checks that every read past a column's end reports
// zero rows.
func TestReadRows_RepeatedReadAfterExhaustion(t *testing.T) {
	fw := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(skipCountRecord), writer.WithRowGroupSize(1<<30))
	require.NoError(t, err)
	for i := range int64(3) {
		require.NoError(t, pw.Write(context.Background(), skipCountRecord{V: i}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	pr, err := NewParquetReader(context.Background(), bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), new(skipCountRecord))
	require.NoError(t, err)
	cb, err := pr.newColumnBuffer(pr.SchemaHandler.ValueColumns[0])
	require.NoError(t, err)

	tbl, n, err := cb.ReadRows(3)
	require.NoError(t, err)
	require.Equal(t, int64(3), n)
	require.Equal(t, []any{int64(0), int64(1), int64(2)}, tbl.Values[:n])

	for range 3 {
		tbl, n, err := cb.ReadRows(1)
		require.NoError(t, err)
		require.Equal(t, int64(0), n, "over-read past the end must report zero rows")
		require.Empty(t, tbl.Values[:n])
	}
}

// TestReadRows_LaterEmptyRowGroup checks that an empty chunk after a populated row group still
// yields its rows as nulls.
func TestReadRows_LaterEmptyRowGroup(t *testing.T) {
	pageBytes, md, src := buildThreeRowPage(t)
	footer := &format.FileMetaData{
		NumRows: 5,
		Schema:  src.Footer.Schema,
		RowGroups: []*format.RowGroup{
			// Row group 1: the real 3-row page at offset 0.
			{NumRows: 3, Columns: []*format.ColumnChunk{chunkFor(md, 0, 3, int64(len(pageBytes)))}},
			// Row group 2: an empty chunk (offset at EOF) declaring 2 values, no page data.
			{NumRows: 2, Columns: []*format.ColumnChunk{chunkFor(md, int64(len(pageBytes)), 2, 0)}},
		},
	}
	cb, err := NewColumnBuffer(bytes.NewReader(pageBytes), int64(len(pageBytes)), footer, src.SchemaHandler, src.SchemaHandler.ValueColumns[0], nil)
	require.NoError(t, err)

	tbl, n, err := cb.ReadRows(5)
	require.NoError(t, err)
	require.Equal(t, int64(5), n, "row group 2's declared null rows must not be dropped")
	require.Equal(t, []any{int64(0), int64(1), int64(2), nil, nil}, tbl.Values[:n])
}

func TestReadRows_EmptyChunkBeforeLaterBytes(t *testing.T) {
	pageBytes, md, src := buildThreeRowPage(t)
	footer := &format.FileMetaData{
		NumRows: 5,
		Schema:  src.Footer.Schema,
		RowGroups: []*format.RowGroup{
			// The empty chunk starts where later page bytes exist in the backing file.
			{NumRows: 2, Columns: []*format.ColumnChunk{chunkFor(md, 0, 2, 0)}},
			{NumRows: 3, Columns: []*format.ColumnChunk{chunkFor(md, 0, 3, int64(len(pageBytes)))}},
		},
	}
	cb, err := NewColumnBuffer(bytes.NewReader(pageBytes), int64(len(pageBytes)), footer, src.SchemaHandler, src.SchemaHandler.ValueColumns[0], nil)
	require.NoError(t, err)

	table, n, err := cb.ReadRows(5)
	require.NoError(t, err)
	require.Equal(t, int64(5), n)
	require.Equal(t, []any{nil, nil, int64(0), int64(1), int64(2)}, table.Values[:n])
}

func TestReadRows_EmptyChunkRowsCanExceedFileBytes(t *testing.T) {
	const numRows int64 = 10_000
	data := make([]byte, 64)
	footer := &format.FileMetaData{
		NumRows: numRows,
		RowGroups: []*format.RowGroup{{
			NumRows: numRows,
			Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				PathInSchema:        []string{"leaf"},
				DataPageOffset:      int64(len(data)),
				NumValues:           numRows,
				TotalCompressedSize: 0,
				Type:                format.Type_INT64,
				Codec:               format.CompressionCodec_UNCOMPRESSED,
			}}},
		}},
	}
	cb, err := NewColumnBuffer(newMockColumnBufferFileReader(data), int64(len(data)), footer, newSchemaHandlerWithPath("leaf"), common.PathToStr([]string{"root", "leaf"}), nil)
	require.NoError(t, err)

	table, n, err := cb.ReadRows(numRows)
	require.NoError(t, err)
	require.Equal(t, numRows, n)
	require.Len(t, table.Values, int(numRows))
}

func TestReadRows_EmptyChunkHonorsSyntheticAllocationLimit(t *testing.T) {
	const numRows int64 = 2
	data := make([]byte, 64)
	footer := &format.FileMetaData{
		NumRows: numRows,
		RowGroups: []*format.RowGroup{{
			NumRows: numRows,
			Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				PathInSchema:        []string{"leaf"},
				DataPageOffset:      int64(len(data)),
				NumValues:           numRows,
				TotalCompressedSize: 0,
				Type:                format.Type_INT64,
				Codec:               format.CompressionCodec_UNCOMPRESSED,
			}}},
		}},
	}
	opts := &layout.PageReadOptions{MaxPageSize: 24}
	cb, err := NewColumnBuffer(newMockColumnBufferFileReader(data), int64(len(data)), footer, newSchemaHandlerWithPath("leaf"), common.PathToStr([]string{"root", "leaf"}), opts)
	require.NoError(t, err)

	_, n, err := cb.ReadRows(numRows)
	require.ErrorContains(t, err, "synthetic null row count 2 exceeds allocation limit 24")
	require.Equal(t, int64(0), n)
}

func TestEmptyChunkAtCursor_NilReader(t *testing.T) {
	cb := &ColumnBufferType{}
	require.False(t, cb.emptyChunkAtCursor(), "a nil ThriftReader is not an empty chunk")
}

func TestAppendNullChunk_NilSchemaHandler(t *testing.T) {
	cb := &ColumnBufferType{
		ChunkHeader: &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			PathInSchema: []string{"leaf"}, NumValues: 1,
		}},
	}
	err := cb.appendNullChunk()
	require.Error(t, err)
	require.Contains(t, err.Error(), "schema handler is nil")
}

func TestReadPage_ChunkHeaderConditions(t *testing.T) {
	tests := []struct {
		name        string
		setup       func() *ColumnBufferType
		expectError bool
	}{
		{
			name: "chunk_header_nil",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{
					Footer:           &format.FileMetaData{NumRows: 0},
					SchemaHandler:    newSchemaHandlerWithPath("leaf"),
					PathStr:          common.PathToStr([]string{"root", "leaf"}),
					ChunkHeader:      nil,
					DataTableNumRows: -1,
				}
			},
			expectError: true,
		},
		{
			name: "all_values_read",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{
					Footer:        &format.FileMetaData{RowGroups: []*format.RowGroup{}},
					SchemaHandler: newSchemaHandlerWithPath("leaf"),
					PathStr:       common.PathToStr([]string{"root", "leaf"}),
					ChunkHeader: &format.ColumnChunk{
						MetaData: &format.ColumnMetaData{
							PathInSchema:   []string{"leaf"},
							DataPageOffset: 0,
							NumValues:      5,
						},
					},
					ChunkReadValues:  5,
					DataTableNumRows: -1,
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cb := tt.setup()
			err := cb.ReadPage()
			if tt.expectError {
				// No row group can be advanced to: normal completion, not a hard error.
				require.ErrorIs(t, err, errColumnExhausted)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestReadPage_EOF_FallbackCreatesEmptyTable(t *testing.T) {
	// A file of padding with the page offset at EOF, so the first read finds no bytes;
	// the padding satisfies appendNullChunk's size ceiling.
	data := make([]byte, 64)
	pFile := newMockColumnBufferFileReader(data)

	const metaNumValues int64 = 3
	footer := &format.FileMetaData{
		NumRows: metaNumValues,
		RowGroups: []*format.RowGroup{
			{NumRows: metaNumValues, Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				PathInSchema:   []string{"leaf"},
				DataPageOffset: int64(len(data)),
				NumValues:      metaNumValues,
				Type:           format.Type_INT64,
				Codec:          format.CompressionCodec_UNCOMPRESSED,
			}}}},
		},
	}
	sh := newSchemaHandlerWithPath("leaf")

	cb, err := NewColumnBuffer(pFile, pFile.Size(), footer, sh, common.PathToStr([]string{"root", "leaf"}), nil)
	require.NoError(t, err)
	require.NotNil(t, cb)

	// The first read synthesizes the declared rows as nulls and marks the chunk
	// consumed, returning no error.
	require.NoError(t, cb.ReadPage())
	require.NotNil(t, cb.DataTable)
	require.Len(t, cb.DataTable.Values, int(metaNumValues))
	for i := range int(metaNumValues) {
		require.Nil(t, cb.DataTable.Values[i])
		require.Equal(t, int32(0), cb.DataTable.DefinitionLevels[i])
		require.Equal(t, int32(0), cb.DataTable.RepetitionLevels[i])
	}
	require.Equal(t, metaNumValues, cb.ChunkReadValues)

	// The next read advances past the now-exhausted row group and reports completion,
	// normalizing the "one less than actual" count.
	rerr := cb.ReadPage()
	require.ErrorIs(t, rerr, errColumnExhausted)
	require.Equal(t, metaNumValues, cb.DataTableNumRows)
}

func TestReadPage_RecursiveCall(t *testing.T) {
	// Test the else branch that calls NextRowGroup and recursively calls ReadPage
	footer := &format.FileMetaData{RowGroups: []*format.RowGroup{}}
	sh := newSchemaHandlerWithPath("leaf")
	mockFile := newMockColumnBufferFileReader([]byte{})

	cb := &ColumnBufferType{
		r: mockFile, fileSize: mockFile.Size(),
		Footer:        footer,
		SchemaHandler: sh,
		PathStr:       common.PathToStr([]string{"root", "leaf"}),
		ChunkHeader: &format.ColumnChunk{
			MetaData: &format.ColumnMetaData{
				PathInSchema:   []string{"leaf"},
				DataPageOffset: 0,
				NumValues:      5,
			},
		},
		ChunkReadValues:  5, // All values read, will trigger NextRowGroup
		DataTableNumRows: -1,
	}

	err := cb.ReadPage()
	// No more row groups to advance to: normal completion via the exhausted sentinel.
	require.ErrorIs(t, err, errColumnExhausted)
}

func dictionaryIndexParquet(t *testing.T, bitWidth byte) []byte {
	t.Helper()
	data, err := base64.StdEncoding.DecodeString("UEFSMRUEFRQVFEwVBBUAEgAAAQAAAGEBAAAAYhUAFRIVEiwVBBUQFQYVBhwAAAACAAAABAEBAwIVBBksNQAYBnNjaGVtYRUCABUMJQIYAXMlAEwcAAAAFgQZHBkcJgAcFQwZNQAGEBkYAXMVABYEFmgWaCY4JggpLBUEFQAVAgAVABUQFQIAPBYEGQYZJgAEAAAAFmgWBCYIFmgAGRwYDEFSUk9XOnNjaGVtYRigAS8vLy8vM0FBQUFBUUFBQUFBQUFLQUF3QUJnQUZBQWdBQ2dBQUFBQUJCQUFNQUFBQUNBQUlBQUFBQkFBSUFBQUFCQUFBQUFFQUFBQVVBQUFBRUFBVUFBZ0FCZ0FIQUF3QUFBQVFBQkFBQUFBQUFBRUZFQUFBQUJnQUFBQUVBQUFBQUFBQUFBRUFBQUJ6QUFBQUJBQUVBQVFBQUFBQUFBQUEAGCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI1LjAuMRkcHAAAAEABAABQQVIx")
	require.NoError(t, err)
	// Widening the bit width makes the packed payload too short for its declared group.
	data[53] = bitWidth
	return data
}

func TestReadRejectsMalformedDictionaryIndices(t *testing.T) {
	tests := []struct {
		name     string
		bitWidth byte
		wantErr  string
	}{
		{name: "valid", bitWidth: 1},
		{name: "width_2", bitWidth: 2, wantErr: "bit-packed run exceeds remaining data 1"},
		{name: "width_8", bitWidth: 8, wantErr: "bit-packed run exceeds remaining data 1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(dictionaryIndexParquet(t, tt.bitWidth)), int64(len(dictionaryIndexParquet(t, tt.bitWidth))), nil, WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			rows, err := pr.ReadByNumber(context.Background(), 2)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Len(t, rows, 2)
		})
	}
}

func withoutDictionaryPage(t *testing.T, data []byte) []byte {
	t.Helper()
	return rewriteFooter(t, data, func(footer *format.FileMetaData) {
		md := footer.RowGroups[0].Columns[0].MetaData
		md.TotalCompressedSize -= md.DataPageOffset - *md.DictionaryPageOffset
		md.DictionaryPageOffset = nil
	})
}

func TestReadRejectsMissingDictionary(t *testing.T) {
	data := withoutDictionaryPage(t, dictionaryIndexParquet(t, 1))
	pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	_, err = pr.ReadByNumber(context.Background(), 2)
	require.ErrorContains(t, err, "dictionary-encoded page has no dictionary")
}

func TestReadRows_EmptyChunkKeepsSyntheticCapWithoutPageSizeLimit(t *testing.T) {
	// num_rows comes from the footer, so lifting the page size limit must not lift this cap.
	const numRows int64 = 1 << 40
	footer := &format.FileMetaData{
		NumRows: numRows,
		RowGroups: []*format.RowGroup{{
			NumRows: numRows,
			Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				PathInSchema:   []string{"leaf"},
				DataPageOffset: 64,
				NumValues:      numRows,
				Type:           format.Type_INT64,
				Codec:          format.CompressionCodec_UNCOMPRESSED,
			}}},
		}},
	}
	opts := &layout.PageReadOptions{MaxPageSize: layout.NoSizeLimit}
	cb, err := NewColumnBuffer(newMockColumnBufferFileReader(make([]byte, 64)), 64, footer, newSchemaHandlerWithPath("leaf"), common.PathToStr([]string{"root", "leaf"}), opts)
	require.NoError(t, err)

	_, _, err = cb.ReadRows(1)
	require.ErrorContains(t, err, fmt.Sprintf("exceeds allocation limit %d", layout.DefaultMaxPageSize))
}

func TestNewColumnBuffer_InvalidSizeLimits(t *testing.T) {
	footer := &format.FileMetaData{RowGroups: []*format.RowGroup{}}
	for _, opts := range []*layout.PageReadOptions{{MaxPageSize: -2}, {MaxDecodedBatchBytes: -2}} {
		_, err := NewColumnBuffer(newMockColumnBufferFileReader(nil), 0, footer, newSchemaHandlerWithPath("leaf"), common.PathToStr([]string{"root", "leaf"}), opts)
		require.ErrorContains(t, err, "value must be positive, 0 or -1, got -2")
	}
}
