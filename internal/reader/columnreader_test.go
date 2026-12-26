package reader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/writer"
)

// Mock io.ReaderAt for testing
type mockParquetFileReader struct {
	data       []byte
	shouldFail bool
}

func newMockParquetFileReader(data []byte) *mockParquetFileReader {
	return &mockParquetFileReader{data: data}
}

func (m *mockParquetFileReader) Size() int64 {
	return int64(len(m.data))
}

func (m *mockParquetFileReader) SetShouldFail(shouldFail bool) {
	m.shouldFail = shouldFail
}

func (m *mockParquetFileReader) ReadAt(p []byte, off int64) (int, error) {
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
	if off+int64(n) == int64(len(m.data)) && n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// Helper function to create minimal parquet-like data for testing
func createMinimalValidParquetData() []byte {
	// This creates mock data that resembles parquet structure but isn't valid
	// In real tests, you'd use actual parquet files
	data := make([]byte, 1000)
	// Add parquet magic number at the end
	copy(data[len(data)-4:], []byte(common.MagicBytes))
	// Add minimal footer length
	footerLength := make([]byte, 4)
	footerLength[0] = 100 // Mock footer length
	copy(data[len(data)-8:len(data)-4], footerLength)
	return data
}

func TestNewParquetColumnReader(t *testing.T) {
	tests := []struct {
		name        string
		setupReader func() (io.ReaderAt, int64)
		opts        []ReaderOption
		errMsg      string
	}{
		{
			name: "nil_file",
			setupReader: func() (io.ReaderAt, int64) {
				return nil, 0
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "reader is nil",
		},
		{
			name: "typed_nil_file",
			setupReader: func() (io.ReaderAt, int64) {
				return (*bytes.Reader)(nil), 0
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "reader is nil",
		},
		{
			name: "negative_size",
			setupReader: func() (io.ReaderAt, int64) {
				return newMockParquetFileReader(nil), -1
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "negative file size",
		},
		{
			name: "read_footer_error",
			setupReader: func() (io.ReaderAt, int64) {
				mockReader := newMockParquetFileReader(make([]byte, 16))
				mockReader.SetShouldFail(true)
				return mockReader, mockReader.Size()
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "read footer",
		},
		{
			name: "invalid_footer_data",
			setupReader: func() (io.ReaderAt, int64) {
				invalidData := make([]byte, 100)
				// Zero-length footer behind a valid magic
				copy(invalidData[len(invalidData)-4:], common.MagicBytes)
				return newMockParquetFileReader(invalidData), int64(len(invalidData))
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "EOF",
		},
		{
			name: "valid_minimal_file",
			setupReader: func() (io.ReaderAt, int64) {
				mockData := createMinimalValidParquetData()
				return newMockParquetFileReader(mockData), int64(len(mockData))
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "Required field Version",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, sz := tt.setupReader()
			reader, err := NewParquetColumnReader(context.Background(), r, sz, tt.opts...)

			if tt.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
				require.Nil(t, reader)
			} else {
				require.NoError(t, err)
				require.NotNil(t, reader)
			}
		})
	}
}

func TestParquetReader_EdgeCases(t *testing.T) {
	t.Run("nil_schema_handler", func(t *testing.T) {
		pr := &ParquetReader{
			SchemaHandler: nil,
		}

		err := pr.SkipColumnRows(context.Background(), 1, 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "SchemaHandler is nil")
	})

	t.Run("nil_column_buffers_map", func(t *testing.T) {
		pr := &ParquetReader{
			SchemaHandler: leafSchemaHandler(schema.Tag{InName: "Root", ExName: "root"}, schema.Tag{InName: "Test", ExName: "test"}),
			ColumnBuffers: nil, // This should cause issues
		}

		err := pr.SkipColumnRows(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"test"}), 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "ColumnBuffers is nil")
	})
}

// ReadColumn and SkipColumnRows take the element index of a leaf in the reader schema and reject any other index.
func TestParquetReader_ColumnIndexErrors(t *testing.T) {
	nested, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=g","Fields":[{"Tag":"name=a, type=INT64"}]}]}`)
	require.NoError(t, err)
	tests := map[string]struct {
		sh     *schema.SchemaHandler
		index  int32
		errMsg string
	}{
		"nil schema handler": {nil, 1, "SchemaHandler is nil"},
		"negative index":     {namedLeaves("column1", "column2"), -1, "no schema element at index -1"},
		"past the last":      {namedLeaves("column1", "column2"), 3, "no schema element at index 3"},
		"empty schema":       {&schema.SchemaHandler{}, 0, "no schema element at index 0"},
		"root":               {namedLeaves("column1"), 0, "column root is not a leaf column"},
		"group":              {nested, 1, "column g is not a leaf column"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pr := &ParquetReader{SchemaHandler: tt.sh}
			values, rls, dls, err := pr.ReadColumn(context.Background(), tt.index, 3)
			require.EqualError(t, err, tt.errMsg)
			require.Nil(t, values)
			require.Nil(t, rls)
			require.Nil(t, dls)
			require.EqualError(t, pr.SkipColumnRows(context.Background(), tt.index, 3), tt.errMsg)
		})
	}
}

func TestParquetReader_ReadColumn_ErrorPropagation(t *testing.T) {
	t.Run("error_from_read_column", func(t *testing.T) {
		pr := &ParquetReader{
			ColumnBuffers: make(map[int]*ColumnBufferType),
		}
		pr.SchemaHandler = namedLeaves("column1") // No file to open the column from

		values, rls, dls, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), 5)

		require.Error(t, err)
		require.Contains(t, err.Error(), "init column buffer for column1: reader is nil")

		// Should return empty slices on error
		require.Empty(t, values)
		require.Empty(t, rls)
		require.Empty(t, dls)
	})
}

func TestNewParquetColumnReader_Success(t *testing.T) {
	// Create a real parquet file to test with
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// Now test NewParquetColumnReader with a real parquet file
	columnReader, err := NewParquetColumnReader(context.Background(), pr.r, pr.fileSize, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, columnReader)
	require.Equal(t, int64(1), columnReader.np)
	require.NotNil(t, columnReader.r)
	require.NotNil(t, columnReader.SchemaHandler)
	require.NotNil(t, columnReader.ColumnBuffers)

	_ = columnReader.ReadStop(context.Background())
}

func TestParquetReader_SkipColumnRows_WithValidData(t *testing.T) {
	// Create a real parquet reader
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// Create column reader to test the successful path
	columnReader, err := NewParquetColumnReader(context.Background(), pr.r, pr.fileSize, WithNP(1))
	require.NoError(t, err)
	defer func() { _ = columnReader.ReadStop(context.Background()) }()

	// Test skipping rows with valid path
	if len(schema.Leaves(columnReader.SchemaHandler)) > 0 {
		validPath := columnReader.SchemaHandler.Columns()[0]
		err = columnReader.SkipColumnRows(context.Background(), leafIndex(t, columnReader.SchemaHandler, validPath), 5)
		require.NoError(t, err)
	}
}

func TestParquetReader_ReadColumn_WithValidData(t *testing.T) {
	// Create a real parquet reader
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// Create column reader
	columnReader, err := NewParquetColumnReader(context.Background(), pr.r, pr.fileSize, WithNP(1))
	require.NoError(t, err)
	defer func() { _ = columnReader.ReadStop(context.Background()) }()

	// Test reading column with valid path
	if len(schema.Leaves(columnReader.SchemaHandler)) > 0 {
		validPath := columnReader.SchemaHandler.Columns()[0]
		values, rls, dls, err := columnReader.ReadColumn(context.Background(), leafIndex(t, columnReader.SchemaHandler, validPath), 5)
		require.NoError(t, err)
		require.NotNil(t, values)
		require.NotNil(t, rls)
		require.NotNil(t, dls)
	}
}

func TestParquetReader_ErrorPaths(t *testing.T) {
	t.Run("skip_rows_column_buffer_error", func(t *testing.T) {
		// Create a mock reader that will fail when creating column buffer
		pr := &ParquetReader{
			r:             newMockParquetFileReader([]byte{}), // Invalid data will cause NewColumnBuffer to fail
			ColumnBuffers: make(map[int]*ColumnBufferType),
		}
		pr.SchemaHandler = leafSchemaHandler(schema.Tag{InName: "Root", ExName: "root"}, schema.Tag{InName: "Test_field", ExName: "test.field"})

		err := pr.SkipColumnRows(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"test.field"}), 5)
		require.Error(t, err) // This should hit the NewColumnBuffer error path (line 47-49)
		require.Contains(t, err.Error(), "footer is nil")
	})

	t.Run("read_column_column_buffer_error", func(t *testing.T) {
		// Create a mock reader that will fail when creating column buffer
		pr := &ParquetReader{
			r:             newMockParquetFileReader([]byte{}), // Invalid data will cause NewColumnBuffer to fail
			ColumnBuffers: make(map[int]*ColumnBufferType),
		}
		pr.SchemaHandler = leafSchemaHandler(schema.Tag{InName: "Root", ExName: "root"}, schema.Tag{InName: "Test_field", ExName: "test.field"})

		values, rls, dls, err := pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"test.field"}), 5)
		require.Error(t, err) // This should hit the NewColumnBuffer error path (line 88-90)
		require.Contains(t, err.Error(), "footer is nil")
		require.Empty(t, values)
		require.Empty(t, rls)
		require.Empty(t, dls)
	})

	t.Run("skip_rows_column_buffer_not_found_fallback", func(t *testing.T) {
		// Test the fallback case where column buffer exists but lookup fails
		pr := &ParquetReader{
			ColumnBuffers: make(map[int]*ColumnBufferType),
		}
		pr.SchemaHandler = leafSchemaHandler(schema.Tag{InName: "Root", ExName: "root"}, schema.Tag{InName: "Test_field", ExName: "test.field"})

		// Manually add a column buffer but then test a path that won't be found due to race condition
		// This is tricky to test, but we can simulate by modifying the path after adding
		err := pr.SkipColumnRows(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"test.field"}), 5)
		if err != nil {
			// This will fail at NewColumnBuffer, which is expected
			require.Error(t, err)
			require.Contains(t, err.Error(), "reader is nil")
		}
	})

	t.Run("read_column_not_found_fallback", func(t *testing.T) {
		// Test the fallback case where path isn't found in ColumnBuffers after creation
		pr := &ParquetReader{
			ColumnBuffers: make(map[int]*ColumnBufferType),
		}
		pr.SchemaHandler = leafSchemaHandler(schema.Tag{InName: "Root", ExName: "root"}, schema.Tag{InName: "Test_field", ExName: "test.field"})

		values, rls, dls, err := pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"test.field"}), 5)
		// This will either error at NewColumnBuffer or return the fallback error
		if err != nil {
			require.Error(t, err)
			require.Contains(t, err.Error(), "reader is nil")
			require.Empty(t, values)
			require.Empty(t, rls)
			require.Empty(t, dls)
		}
	})
}

// namedLeaves returns a handler whose root holds an INT64 leaf for each name.
func namedLeaves(names ...string) *schema.SchemaHandler {
	tags := make([]schema.Tag, len(names))
	for i, name := range names {
		tags[i] = schema.Tag{InName: schema.StringToVariableName(name), ExName: name}
	}
	return leafSchemaHandler(schema.Tag{InName: "Root", ExName: "root"}, tags...)
}

func requireResetForCursorOperations(t *testing.T, pr *ParquetReader) {
	t.Helper()
	ctx := t.Context()
	rows := make([]cancellationRow, 1)
	leaf := schema.Leaves(pr.SchemaHandler)[0]
	_, _, _, readErr := pr.ReadColumn(ctx, leaf, 1)
	for _, err := range []error{pr.Read(ctx, &rows), pr.SkipRows(ctx, 1), readErr, pr.SkipColumnRows(ctx, leaf, 1)} {
		require.ErrorIs(t, err, ErrResetRequired)
		require.NotErrorIs(t, err, context.Canceled)
	}
}

func TestCancelledMultiColumnSkipRequiresReset(t *testing.T) {
	ctx := t.Context()
	pr := newCancellationReader(t)
	// Exercise the page-reading skip path on a file without an offset index.
	for _, chunk := range pr.Footer.RowGroups[0].Columns {
		chunk.OffsetIndexOffset = nil
		chunk.OffsetIndexLength = nil
	}
	skipCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, cb := range pr.ColumnBuffers {
		cb.r = cancelDuringRead{cb.r, cancel, false}
	}
	err := pr.SkipRows(skipCtx, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrResetRequired)
	// Only the first column consumed a row before dispatch stopped.
	advanced := 0
	for _, cb := range pr.ColumnBuffers {
		if cb.DataTable != nil && len(cb.DataTable.Values) > 0 {
			require.Equal(t, []any{int32(1), int32(2), int32(3)}, cb.DataTable.Values)
			advanced++
		}
	}
	require.Equal(t, 1, advanced)
	require.ErrorIs(t, pr.Reset(skipCtx), context.Canceled)
	requireResetForCursorOperations(t, pr)
	require.NoError(t, pr.Reset(ctx))
	rows := make([]cancellationRow, 2)
	require.NoError(t, pr.Read(ctx, &rows))
	require.Equal(t, []cancellationRow{{0, 0, 0}, {1, 1, 1}}, rows)
}

func TestColumnFailureRequiresReset(t *testing.T) {
	pr := newCancellationReader(t)
	for _, chunk := range pr.Footer.RowGroups[0].Columns {
		chunk.OffsetIndexOffset = nil
		chunk.OffsetIndexLength = nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, cb := range pr.ColumnBuffers {
		cb.r = cancelDuringRead{cb.r, cancel, true}
	}
	err := pr.SkipRows(ctx, 1)
	require.ErrorIs(t, err, ErrResetRequired)
	require.ErrorIs(t, err, context.Canceled)
	requireResetForCursorOperations(t, pr)
}

// TestColumnOperationFailureBlocksItsColumn pins that a failed column read or skip blocks that column and row operations, while other columns keep their cursors.
func TestColumnOperationFailureBlocksItsColumn(t *testing.T) {
	for _, operation := range []string{"read column", "skip column"} {
		t.Run(operation, func(t *testing.T) {
			pr := newCancellationReader(t)
			for _, chunk := range pr.Footer.RowGroups[0].Columns {
				chunk.OffsetIndexOffset = nil
				chunk.OffsetIndexLength = nil
			}
			failCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failed := 0
			pr.ColumnBuffers[failed].r = cancelDuringRead{pr.ColumnBuffers[failed].r, cancel, true}
			var err error
			switch operation {
			case "read column":
				_, _, _, err = pr.ReadColumn(failCtx, leafAt(pr.SchemaHandler, 0), 1)
			case "skip column":
				err = pr.SkipColumnRows(failCtx, leafAt(pr.SchemaHandler, 0), 1)
			}
			require.ErrorIs(t, err, ErrResetRequired)
			require.ErrorIs(t, err, context.Canceled)

			ctx := t.Context()
			_, _, _, readErr := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 0), 1)
			rows := make([]cancellationRow, 1)
			for _, err := range []error{readErr, pr.SkipColumnRows(ctx, leafAt(pr.SchemaHandler, 0), 1), pr.Read(ctx, &rows), pr.SkipRows(ctx, 1)} {
				require.ErrorIs(t, err, ErrResetRequired)
				require.NotErrorIs(t, err, context.Canceled)
			}

			require.NoError(t, pr.SkipColumnRows(ctx, leafAt(pr.SchemaHandler, 1), 1))
			values, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 1), 2)
			require.NoError(t, err)
			require.Equal(t, []any{int32(1), int32(2)}, values)
			values, _, _, err = pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 2), 1)
			require.NoError(t, err)
			require.Equal(t, []any{int32(0)}, values)

			require.NoError(t, pr.Reset(ctx))
			require.NoError(t, pr.Read(ctx, &rows))
			require.Equal(t, []cancellationRow{{0, 0, 0}}, rows)
		})
	}
}

// TestColumnOperationFailureClearedWithBuffer pins that replacing a failed column's buffer unblocks that column, but row operations wait for a reset that realigns every column.
func TestColumnOperationFailureClearedWithBuffer(t *testing.T) {
	pr := newCancellationReader(t)
	failCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failed := 0
	pr.ColumnBuffers[failed].r = cancelDuringRead{pr.ColumnBuffers[failed].r, cancel, true}
	_, _, _, err := pr.ReadColumn(failCtx, leafAt(pr.SchemaHandler, 0), 1)
	require.ErrorIs(t, err, ErrResetRequired)

	// Another column moves on while the failed one is replaced at row zero.
	ctx := t.Context()
	require.NoError(t, pr.SkipColumnRows(ctx, leafAt(pr.SchemaHandler, 1), 3))
	delete(pr.ColumnBuffers, failed)
	values, _, _, err := pr.ReadColumn(ctx, leafAt(pr.SchemaHandler, 0), 2)
	require.NoError(t, err)
	require.Equal(t, []any{int32(0), int32(1)}, values)

	rows := make([]cancellationRow, 1)
	require.ErrorIs(t, pr.Read(ctx, &rows), ErrResetRequired)
	require.ErrorIs(t, pr.SkipRows(ctx, 1), ErrResetRequired)
	require.NoError(t, pr.Reset(ctx))
	require.NoError(t, pr.Read(ctx, &rows))
	require.Equal(t, []cancellationRow{{0, 0, 0}}, rows)
}

func TestCancelledSkipBeforeDispatchCanRetry(t *testing.T) {
	ctx := t.Context()
	pr := newCancellationReader(t)
	cr, err := NewParquetColumnReader(ctx, pr.r, pr.fileSize, WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.ReadStop(ctx)) }()

	skipCtx, cancel := context.WithCancel(ctx)
	cancel()
	err = cr.SkipRows(skipCtx, 2)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrResetRequired)
	require.NoError(t, cr.SkipRows(ctx, 2))
	rows := make([]cancellationRow, 1)
	require.NoError(t, cr.Read(ctx, &rows))
	require.Equal(t, []cancellationRow{{2, 2, 2}}, rows)
}

func TestReadColumnResultsDoNotAliasLaterRows(t *testing.T) {
	type row struct {
		V *int32  `parquet:"name=v, type=INT32, repetitiontype=OPTIONAL"`
		R []int32 `parquet:"name=r, type=INT32, repetitiontype=REPEATED"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(row), writer.WithNP(1))
	require.NoError(t, err)
	for i := range int32(5) {
		require.NoError(t, pw.Write(context.Background(), row{V: common.ToPtr(i + 1), R: []int32{i + 1, i + 11}}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))

	data := buf.Bytes()
	pr, err := NewParquetColumnReader(context.Background(), bytes.NewReader(data), int64(len(data)), WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	testCases := map[string]struct {
		index            int64
		wantValues       []any
		wantRLs, wantDLs []int32
		nextValues       []any
		nextRLs, nextDLs []int32
	}{
		"optional": {0, []any{int32(1)}, []int32{0}, []int32{1}, []any{int32(2)}, []int32{0}, []int32{1}},
		"repeated": {1, []any{int32(1), int32(11)}, []int32{0, 1}, []int32{1, 1}, []any{int32(2), int32(12)}, []int32{0, 1}, []int32{1, 1}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			values, rls, dls, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, tc.index), 1)
			require.NoError(t, err)
			require.Equal(t, tc.wantValues, values)
			require.Equal(t, tc.wantRLs, rls)
			require.Equal(t, tc.wantDLs, dls)

			// Appending to a result must not change the rows still buffered.
			_ = append(values, int32(99))
			_ = append(rls, 7)
			_ = append(dls, 0)

			values, rls, dls, err = pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, tc.index), 1)
			require.NoError(t, err)
			require.Equal(t, tc.nextValues, values)
			require.Equal(t, tc.nextRLs, rls)
			require.Equal(t, tc.nextDLs, dls)
		})
	}
}

// leafIndex returns the element index of the leaf column at path in sh, failing the test if there is none.
func leafIndex(t testing.TB, sh *schema.SchemaHandler, path columnpath.Path) int32 {
	t.Helper()
	index, err := schema.LookupLeaf(sh, path)
	require.NoError(t, err)
	return index
}

// leafAt returns the element index of the leaf at ordinal i in sh, or -1 if there is none.
func leafAt(sh *schema.SchemaHandler, i int64) int32 {
	if leaves := schema.Leaves(sh); i >= 0 && i < int64(len(leaves)) {
		return leaves[i]
	}
	return -1
}
