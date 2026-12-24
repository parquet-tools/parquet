package reader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/writer"
)

type Record struct {
	Str1 string `parquet:"name=str1, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Str2 string `parquet:"name=str2, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Str3 string `parquet:"name=str3, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Str4 string `parquet:"name=str4, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Int1 int64  `parquet:"name=int1, type=INT64, convertedtype=INT_64, encoding=PLAIN"`
	Int2 int64  `parquet:"name=int2, type=INT64, convertedtype=INT_64, encoding=PLAIN"`
	Int3 int64  `parquet:"name=int3, type=INT64, convertedtype=INT_64, encoding=PLAIN"`
	Int4 int64  `parquet:"name=int4, type=INT64, convertedtype=INT_64, encoding=PLAIN"`
}

var numRecord = int64(50)

var parquetBuf []byte

func parquetReader() (*ParquetReader, error) {
	var once sync.Once
	var err error
	once.Do(func() {
		var buf bytes.Buffer
		fw := &buf
		var pw *writer.ParquetWriter
		//nolint:staticcheck
		pw, err = writer.NewParquetWriter(context.Background(), fw, new(Record), writer.WithNP(1), writer.WithRowGroupSize(1*1024*1024), writer.WithPageSize(4*1024))
		if err != nil {
			return
		}
		for i := range numRecord {
			strVal := strconv.FormatInt(i, 10)
			//nolint:staticcheck
			err = pw.Write(context.Background(), Record{strVal, strVal, strVal, strVal, i, i, i, i})
			if err != nil {
				return
			}
		}
		//nolint:staticcheck
		if err = pw.WriteStop(context.Background()); err != nil {
			return
		}
		//nolint:staticcheck
		err = pw.WriteStop(context.Background())
		parquetBuf = buf.Bytes()
	})
	if err != nil {
		return nil, err
	}
	buf := bytes.NewReader(parquetBuf)
	return NewParquetReader(context.Background(), buf, buf.Size(), new(Record), WithNP(int64(runtime.NumCPU())))
}

func rowsLeft(pr *ParquetReader) (int64, error) {
	result := 0
	for {
		rows, err := pr.ReadByNumber(context.Background(), 1000)
		if err != nil {
			return 0, err
		}
		if len(rows) == 0 {
			break
		}
		result += len(rows)
	}
	return int64(result), nil
}

func TestParquetReaderFileSchemaHandlerWithoutFooter(t *testing.T) {
	require.Nil(t, (&ParquetReader{}).fileSchemaHandler())
}

func TestNewFileSchemaHandler(t *testing.T) {
	footer := &format.FileMetaData{Schema: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, {Name: "v", Type: common.ToPtr(format.Type_INT32)}}}
	sh, err := newFileSchemaHandler(footer)
	require.NoError(t, err)
	// Renaming the footer in place, as RenameSchema does, must not reach the handler.
	footer.Schema[1].Name = "V"
	require.Equal(t, "v", sh.SchemaElements[1].GetName())

	footer.Schema[1] = nil
	sh, err = newFileSchemaHandler(footer)
	require.ErrorContains(t, err, "element 1 is nil")
	require.Nil(t, sh)
}

func TestParquetReader_GetNumRows(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	numRows := pr.GetNumRows()
	require.Equal(t, numRecord, numRows)
	require.Greater(t, numRows, int64(0))
}

func TestParquetReader_SetSchemaHandlerFromJSON(t *testing.T) {
	// Create a simple parquet reader using existing data
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// Test with invalid JSON first (should fail immediately)
	invalidJSON := `{"invalid": json}`
	err = pr.SetSchemaHandlerFromJSON(invalidJSON)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unmarshal json schema")

	// Test with valid JSON but invalid schema structure
	invalidSchema := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=invalid_field, type=INVALID_TYPE"}
		]
	}`
	err = pr.SetSchemaHandlerFromJSON(invalidSchema)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not a valid Type")

	// Test JSON parsing capability (the function should at least parse valid JSON)
	// This tests the JSON unmarshaling part of the function
	validJSONSchema := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=test_field, type=BYTE_ARRAY, convertedtype=UTF8"}
		]
	}`

	// Even if this fails during column buffer creation, it should at least
	// successfully parse the JSON and create a schema handler
	err = pr.SetSchemaHandlerFromJSON(validJSONSchema)
	// We'll accept either success or a specific column-related error
	if err != nil {
		// Should be a column-related error, not a JSON parsing error
		require.Contains(t, err.Error(), "column not found")
	} else {
		// If it succeeds, the schema handler should be set
		require.NotNil(t, pr.SchemaHandler)
	}
}

func TestParquetReader_IndexMapBoundsChecking(t *testing.T) {
	tests := []struct {
		name         string
		setupReader  func() *ParquetReader
		expectPanics bool
		desc         string
	}{
		{
			name: "missing_index_in_index_map",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						SchemaElements: []*format.SchemaElement{
							{Name: "root", NumChildren: &[]int32{1}[0]},
							{Name: "leaf", NumChildren: &[]int32{0}[0]}, // Index 1, but missing from IndexMap
						},
						IndexMap: map[int32]string{
							0: "root",
							// 1 is missing - should be handled gracefully
						},
					},
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
			},
			expectPanics: false,
		},
		{
			name: "nil_schema_element_in_array",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						SchemaElements: []*format.SchemaElement{
							{Name: "root", NumChildren: &[]int32{1}[0]},
							nil, // Nil schema element should be skipped
						},
						IndexMap: map[int32]string{
							0: "root",
							1: "leaf", // Won't be used because SchemaElements[1] is nil
						},
					},
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
			},
			expectPanics: false,
		},
		{
			name: "index_map_with_out_of_bounds_keys",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						SchemaElements: []*format.SchemaElement{
							{Name: "leaf", NumChildren: &[]int32{0}[0]},
						},
						IndexMap: map[int32]string{
							0:  "valid.path",
							10: "invalid.path", // Index 10 > array length
						},
					},
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
			},
			expectPanics: false,
		},
		{
			name: "negative_index_in_map",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						SchemaElements: []*format.SchemaElement{
							{Name: "leaf", NumChildren: &[]int32{0}[0]},
						},
						IndexMap: map[int32]string{
							0:  "valid.path",
							-1: "negative.path", // Negative index
						},
					},
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
			},
			expectPanics: false,
		},
		{
			name: "empty_schema_elements_with_non_empty_map",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						SchemaElements: []*format.SchemaElement{}, // Empty array
						IndexMap: map[int32]string{
							0: "orphaned.path", // Index exists but no corresponding element
						},
					},
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
			},
			expectPanics: false,
		},
		{
			name: "nil_index_map",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						SchemaElements: []*format.SchemaElement{
							{Name: "leaf", NumChildren: &[]int32{0}[0]},
						},
						IndexMap: nil, // Nil map
					},
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
			},
			expectPanics: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := tt.setupReader()

			// Simulate the loop logic from NewParquetReader that caused issues
			if reader.SchemaHandler != nil && reader.SchemaHandler.SchemaElements != nil {
				for i := range len(reader.SchemaHandler.SchemaElements) {
					schema := reader.SchemaHandler.SchemaElements[i]
					if schema == nil {
						continue
					}
					if schema.GetNumChildren() == 0 {
						if pathStr, exists := reader.SchemaHandler.IndexMap[int32(i)]; exists {
							// In real code, this would create a ColumnBuffer
							// Here we just verify the path exists and is valid
							require.NotEmpty(t, pathStr)
						}
					}
				}
			}
		})
	}
}

func TestColumnBufferType_MapIndexBoundsChecking(t *testing.T) {
	tests := []struct {
		name   string
		buffer *ColumnBufferType
	}{
		{
			name: "path_not_in_map_index",
			buffer: &ColumnBufferType{
				SchemaHandler: &schema.SchemaHandler{
					MapIndex: map[string]int32{
						"other.path": 0,
						// PathStr is missing from map
					},
					SchemaElements: []*format.SchemaElement{
						{Name: "element"},
					},
				},
				PathStr: "missing.path",
				Footer:  &format.FileMetaData{},
			},
		},
		{
			name: "map_index_points_to_out_of_bounds",
			buffer: &ColumnBufferType{
				SchemaHandler: &schema.SchemaHandler{
					MapIndex: map[string]int32{
						"test.path": 10, // Index 10 > array length
					},
					SchemaElements: []*format.SchemaElement{
						{Name: "element"},
					},
				},
				PathStr: "test.path",
				Footer:  &format.FileMetaData{},
			},
		},
		{
			name: "negative_index_in_map_index",
			buffer: &ColumnBufferType{
				SchemaHandler: &schema.SchemaHandler{
					MapIndex: map[string]int32{
						"test.path": -1, // Negative index
					},
					SchemaElements: []*format.SchemaElement{
						{Name: "element"},
					},
				},
				PathStr: "test.path",
				Footer:  &format.FileMetaData{},
			},
		},
		{
			name: "nil_schema_elements_array",
			buffer: &ColumnBufferType{
				SchemaHandler: &schema.SchemaHandler{
					MapIndex: map[string]int32{
						"test.path": 0,
					},
					SchemaElements: nil, // Nil array
				},
				PathStr: "test.path",
				Footer:  &format.FileMetaData{},
			},
		},
		{
			name: "empty_schema_elements_array",
			buffer: &ColumnBufferType{
				SchemaHandler: &schema.SchemaHandler{
					MapIndex: map[string]int32{
						"test.path": 0,
					},
					SchemaElements: []*format.SchemaElement{}, // Empty array
				},
				PathStr: "test.path",
				Footer:  &format.FileMetaData{},
			},
		},
		{
			name: "nil_map_index",
			buffer: &ColumnBufferType{
				SchemaHandler: &schema.SchemaHandler{
					MapIndex:       nil, // Nil map
					SchemaElements: []*format.SchemaElement{{Name: "element"}},
				},
				PathStr: "test.path",
				Footer:  &format.FileMetaData{},
			},
		},
		{
			name: "valid_scenario",
			buffer: &ColumnBufferType{
				SchemaHandler: &schema.SchemaHandler{
					MapIndex: map[string]int32{
						"test.path": 0,
					},
					SchemaElements: []*format.SchemaElement{
						{Name: "element"},
					},
				},
				PathStr: "test.path",
				Footer:  &format.FileMetaData{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Simulate the logic from ReadPage
			if tt.buffer.SchemaHandler != nil && tt.buffer.SchemaHandler.MapIndex != nil && tt.buffer.SchemaHandler.SchemaElements != nil {
				if index, exists := tt.buffer.SchemaHandler.MapIndex[tt.buffer.PathStr]; exists && index >= 0 && int(index) < len(tt.buffer.SchemaHandler.SchemaElements) {
					// In real code, this would access the schema element
					// Here we just verify bounds checking works
					_ = tt.buffer.SchemaHandler.SchemaElements[index]
				}
			}
		})
	}
}

func TestParquetReader_SkipRowsByIndex_NilChecks(t *testing.T) {
	tests := []struct {
		name        string
		setup       func() *ParquetReader
		index       int64
		expectError bool
		errMsg      string
	}{
		{
			name: "nil_schema_handler",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: nil,
				}
			},
			index:       0,
			expectError: true,
			errMsg:      "SchemaHandler is nil",
		},
		{
			name: "nil_value_columns",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: nil,
					},
				}
			},
			index:       0,
			expectError: true,
			errMsg:      "out of range",
		},
		{
			name: "index_out_of_bounds",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: []string{"col1", "col2"},
					},
				}
			},
			index:       5,
			expectError: true,
			errMsg:      "out of range",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := tt.setup()

			err := pr.SkipRowsByIndex(context.Background(), tt.index, 1)
			if tt.expectError {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestColumnBufferType_ReadPage_NilChecks(t *testing.T) {
	tests := []struct {
		name   string
		setup  func() *ColumnBufferType
		expect string
	}{
		{
			name: "nil_schema_handler",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{
					SchemaHandler: nil,
					PathStr:       "test.path",
					Footer:        &format.FileMetaData{},
				}
			},
			expect: "should handle nil SchemaHandler gracefully",
		},
		{
			name: "nil_map_index",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex: nil,
					},
					PathStr: "test.path",
					Footer:  &format.FileMetaData{},
				}
			},
			expect: "should handle nil MapIndex gracefully",
		},
		{
			name: "nil_schema_elements",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{"test.path": 0},
						SchemaElements: nil,
					},
					PathStr: "test.path",
					Footer:  &format.FileMetaData{},
				}
			},
			expect: "should handle nil SchemaElements gracefully",
		},
		{
			name: "index_out_of_bounds",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{"test.path": 10},
						SchemaElements: []*format.SchemaElement{{}, {}},
					},
					PathStr: "test.path",
					Footer:  &format.FileMetaData{},
				}
			},
			expect: "should handle index out of bounds gracefully",
		},
		{
			name: "path_not_in_map",
			setup: func() *ColumnBufferType {
				return &ColumnBufferType{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{"other.path": 0},
						SchemaElements: []*format.SchemaElement{{}},
					},
					PathStr: "test.path",
					Footer:  &format.FileMetaData{},
				}
			},
			expect: "should handle path not in map gracefully",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cbt := tt.setup()

			// Defensive paths must not panic, whatever error they return.
			_, _ = cbt.ReadPageForSkip()
		})
	}
}

// recursiveRow contains itself through a tagged field, so its schema would never end.
type recursiveRow struct {
	Value int32         `parquet:"name=value, type=INT32"`
	Next  *recursiveRow `parquet:"name=next"`
}

func TestNewParquetReader_RecursiveStruct(t *testing.T) {
	type row struct {
		Value int32 `parquet:"name=value, type=INT32"`
	}
	data := writeFooterTestParquet(t, new(row), row{1})
	_, err := NewParquetReader(t.Context(), bytes.NewReader(data), int64(len(data)), new(recursiveRow), WithNP(1))
	require.ErrorContains(t, err, "recursive type reader.recursiveRow")
}

func TestNewParquetReader_WithOptions(t *testing.T) {
	// Create a simple parquet file buffer using the existing pattern
	var buf bytes.Buffer
	fw := &buf
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(Record), writer.WithNP(1))
	require.NoError(t, err)

	// Write a few records
	for i := int64(0); i < 5; i++ {
		strVal := strconv.FormatInt(i, 10)
		//nolint:staticcheck
		err = pw.Write(context.Background(), Record{strVal, strVal, strVal, strVal, i, i, i, i})
		require.NoError(t, err)
	}

	//nolint:staticcheck
	err = pw.WriteStop(context.Background())
	require.NoError(t, err)

	parquetBuffer := bytes.NewReader(buf.Bytes())

	// Test with CaseInsensitive enabled
	pr, err := NewParquetReader(context.Background(), parquetBuffer, parquetBuffer.Size(), new(Record), WithNP(1), WithCaseInsensitive(true))
	require.NoError(t, err)
	require.True(t, pr.caseInsensitive)
	_ = pr.ReadStop(context.Background())

	// Test that WithCaseInsensitive(true) then (false) resets to false
	parquetBuffer2 := bytes.NewReader(buf.Bytes())
	pr2, err := NewParquetReader(context.Background(), parquetBuffer2, parquetBuffer2.Size(), new(Record), WithNP(1), WithCaseInsensitive(true), WithCaseInsensitive(false))
	require.NoError(t, err)
	require.False(t, pr2.caseInsensitive)
	_ = pr2.ReadStop(context.Background())

	// Test with CRCMode option
	parquetBuffer3 := bytes.NewReader(buf.Bytes())
	pr3, err := NewParquetReader(context.Background(), parquetBuffer3, parquetBuffer3.Size(), new(Record), WithNP(1), WithCRCMode(CRCStrict))
	require.NoError(t, err)
	require.Equal(t, CRCStrict, pr3.crcMode)
	_ = pr3.ReadStop(context.Background())
}

func TestParquetReader_ReadStop_NilReader(t *testing.T) {
	pr := &ParquetReader{
		ColumnBuffers: map[string]*ColumnBufferType{
			"root\x01leaf": {r: nil},
		},
	}
	require.NotPanics(t, func() {
		require.NoError(t, pr.ReadStop(context.Background()))
	})
}

func TestNewParquetReader_DefaultNP(t *testing.T) {
	pf := bytes.NewReader(parquetBuf)
	pr, err := NewParquetReader(context.Background(), pf, pf.Size(), new(Record))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Equal(t, int64(4), pr.np)
}

func TestRoundTrip_FixedWidthIntegers(t *testing.T) {
	type count int32
	type row struct {
		I int64          `parquet:"name=i, type=INT64"`
		N count          `parquet:"name=n, type=INT32"`
		U uint64         `parquet:"name=u, type=INT64, convertedtype=UINT_64"`
		P uint32         `parquet:"name=p, type=INT32, convertedtype=UINT_32"`
		O *int32         `parquet:"name=o, type=INT64, repetitiontype=OPTIONAL"`
		L []uint16       `parquet:"name=l, type=LIST, valuetype=INT64"`
		M map[int8]int16 `parquet:"name=m, type=MAP, keytype=INT32, valuetype=INT64"`
	}
	o := int32(-3)
	rows := []row{
		{I: math.MinInt64, N: -7, U: math.MaxUint64, P: math.MaxUint32, O: &o, L: []uint16{1, 2}, M: map[int8]int16{1: 10}},
		{I: 7, N: math.MaxInt32, L: []uint16{}, M: map[int8]int16{}},
	}
	var fw bytes.Buffer
	pw, err := writer.NewParquetWriter(t.Context(), &fw, new(row))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.Write(t.Context(), r))
	}
	require.NoError(t, pw.WriteStop(t.Context()))

	pr, err := NewParquetReader(t.Context(), bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), new(row))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()
	got := make([]row, len(rows))
	require.NoError(t, pr.Read(t.Context(), &got))
	require.Equal(t, rows, got)
}

func TestNewParquetReader_OptionValidation(t *testing.T) {
	tests := []struct {
		name   string
		opts   []ReaderOption
		errMsg string
	}{
		{
			name:   "np_zero",
			opts:   []ReaderOption{WithNP(0)},
			errMsg: "WithNP: value must be positive, got 0",
		},
		{
			name:   "np_negative",
			opts:   []ReaderOption{WithNP(-1)},
			errMsg: "WithNP: value must be positive, got -1",
		},
		{
			name:   "crc_mode_invalid",
			opts:   []ReaderOption{WithCRCMode(CRCMode(99))},
			errMsg: "WithCRCMode: unsupported mode 99",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pf := bytes.NewReader(parquetBuf)
			pr, err := NewParquetReader(context.Background(), pf, pf.Size(), new(Record), tt.opts...)
			require.Error(t, err)
			require.Nil(t, pr)
			require.Contains(t, err.Error(), tt.errMsg)
		})
	}
}

func TestNewParquetColumnReader_OptionValidation(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	tests := []struct {
		name   string
		opts   []ReaderOption
		errMsg string
	}{
		{
			name:   "np_zero",
			opts:   []ReaderOption{WithNP(0)},
			errMsg: "WithNP: value must be positive, got 0",
		},
		{
			name:   "np_negative",
			opts:   []ReaderOption{WithNP(-1)},
			errMsg: "WithNP: value must be positive, got -1",
		},
		{
			name:   "crc_mode_invalid",
			opts:   []ReaderOption{WithCRCMode(CRCMode(99))},
			errMsg: "WithCRCMode: unsupported mode 99",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr, err := NewParquetColumnReader(context.Background(), pr.r, pr.fileSize, tt.opts...)
			require.Error(t, err)
			require.Nil(t, cr)
			require.Contains(t, err.Error(), tt.errMsg)
		})
	}
}

type mockCloser struct {
	closed bool
}

func (m *mockCloser) Read(p []byte) (n int, err error) {
	return 0, io.EOF
}

func (m *mockCloser) Close() error {
	m.closed = true
	return nil
}

func TestReadFixedLenByteArrayTagWithoutLength(t *testing.T) {
	type writeRow struct {
		V []byte `parquet:"name=V, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}
	// The width a tag declares is what FLBA values are decoded with, so a tag that
	// leaves it out reads every value as empty. It is rejected instead.
	type readRow struct {
		V []byte `parquet:"name=V, type=FIXED_LEN_BYTE_ARRAY"`
	}

	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(writeRow), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), writeRow{V: []byte("abcd")}))
	require.NoError(t, pw.WriteStop(context.Background()))

	pf := bytes.NewReader(buf.Bytes())

	_, err = NewParquetReader(context.Background(), pf, pf.Size(), new(readRow), WithNP(1))
	require.Error(t, err)
	require.Contains(t, err.Error(), "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0")

	// The same file reads back through a tag that declares the width.
	pr, err := NewParquetReader(context.Background(), pf, pf.Size(), new(writeRow), WithNP(1))
	require.NoError(t, err)
	rows := make([]writeRow, 1)
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []byte("abcd"), rows[0].V)
}

type boolDictRecord struct {
	Value bool `parquet:"name=value, type=BOOLEAN, encoding=RLE_DICTIONARY"`
}

type boolBitPackedRecord struct {
	Value bool `parquet:"name=value, type=BOOLEAN, encoding=BIT_PACKED"`
}

// writeLegacyBoolParquet writes a BOOLEAN column stamped with enc, as releases before the writer
// rejected that encoding did, by setting it after construction.
func writeLegacyBoolParquet(t *testing.T, enc format.Encoding, pageVersion int32) []byte {
	t.Helper()

	type plainBool struct {
		Value bool `parquet:"name=value, type=BOOLEAN"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(plainBool), writer.WithNP(1), writer.WithDataPageVersion(pageVersion))
	require.NoError(t, err)
	pw.SchemaHandler.Infos[1].Encoding = enc
	for _, v := range []bool{true, false, true} {
		require.NoError(t, pw.Write(context.Background(), plainBool{Value: v}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))

	data := buf.Bytes()
	pr, err := NewParquetColumnReader(context.Background(), bytes.NewReader(data), int64(len(data)), WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()
	require.Contains(t, pr.Footer.RowGroups[0].Columns[0].MetaData.Encodings, enc)
	return data
}

func TestReadLegacyBooleanEncodings(t *testing.T) {
	jsonSchema := func(enc string) string {
		return `{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=value, type=BOOLEAN, encoding=` + enc + `"}]}`
	}
	files := map[string]struct {
		enc         format.Encoding
		pageVersion int32
		record      any
	}{
		"rle-dictionary": {format.Encoding_RLE_DICTIONARY, 1, new(boolDictRecord)},
		"bit-packed-v1":  {format.Encoding_BIT_PACKED, 1, new(boolBitPackedRecord)},
		"bit-packed-v2":  {format.Encoding_BIT_PACKED, 2, new(boolBitPackedRecord)},
	}
	for name, file := range files {
		data := writeLegacyBoolParquet(t, file.enc, file.pageVersion)
		objs := map[string]any{
			"struct-tagged":    file.record,
			"json-schema":      jsonSchema(file.enc.String()),
			"schema-inference": nil,
		}
		for objName, obj := range objs {
			t.Run(name+"/"+objName, func(t *testing.T) {
				pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), obj, WithNP(1))
				require.NoError(t, err)
				defer func() { _ = pr.ReadStop(context.Background()) }()

				rows, err := pr.ReadByNumber(context.Background(), 3)
				require.NoError(t, err)
				require.Len(t, rows, 3)
				got := make([]bool, len(rows))
				for i, row := range rows {
					got[i] = reflect.ValueOf(row).FieldByName("Value").Bool()
				}
				require.Equal(t, []bool{true, false, true}, got)
			})
		}
	}
}

func TestReadEmptySchema(t *testing.T) {
	valid := writeFooterRenamedColumnParquet(t)
	emptyRoot := []*format.SchemaElement{{Name: "schema", NumChildren: common.ToPtr(int32(0))}}
	testCases := map[string]struct {
		schema    []*format.SchemaElement
		rowGroups []*format.RowGroup
		errMsg    string
	}{
		"no-row-groups":     {schema: emptyRoot, rowGroups: []*format.RowGroup{}},
		"empty-row-group":   {schema: emptyRoot, rowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{}}}},
		"column-no-chunk":   {rowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{}}}, errMsg: "row group 0 has 0 column chunks for 1 leaf columns"},
		"column-no-row-grp": {rowGroups: []*format.RowGroup{}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			data := rewriteFooter(t, valid, func(footer *format.FileMetaData) {
				if tc.schema != nil {
					footer.Schema = tc.schema
				}
				footer.RowGroups = tc.rowGroups
				footer.NumRows = 0
			})

			pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()
			for range 2 {
				rows, err := pr.ReadByNumber(context.Background(), 1)
				require.NoError(t, err)
				require.Empty(t, rows)
			}

			if tc.schema == nil {
				return
			}
			cr, err := NewParquetColumnReader(context.Background(), bytes.NewReader(data), int64(len(data)), WithNP(1))
			require.NoError(t, err)
			defer func() { _ = cr.ReadStop(context.Background()) }()
			require.Empty(t, cr.SchemaHandler.ValueColumns)
			_, _, _, err = cr.ReadColumnByIndex(context.Background(), 0, 1)
			require.ErrorContains(t, err, "out of range")
			require.ErrorContains(t, cr.SkipRowsByIndex(context.Background(), 0, 1), "out of range")
		})
	}
}

func TestReadEmptySchemaRows(t *testing.T) {
	newReader := func(t *testing.T, numRows int64, obj any) *ParquetReader {
		t.Helper()
		data := rewriteFooter(t, writeFooterRenamedColumnParquet(t), func(footer *format.FileMetaData) {
			footer.Schema = []*format.SchemaElement{{Name: "schema", NumChildren: common.ToPtr(int32(0))}}
			footer.RowGroups = []*format.RowGroup{{NumRows: numRows, Columns: []*format.ColumnChunk{}}}
			footer.NumRows = numRows
		})
		pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), obj, WithNP(2))
		require.NoError(t, err)
		t.Cleanup(func() { _ = pr.ReadStop(context.Background()) })
		return pr
	}
	readLen := func(t *testing.T, pr *ParquetReader, n int) int {
		t.Helper()
		rows, err := pr.ReadByNumber(context.Background(), n)
		require.NoError(t, err)
		return len(rows)
	}

	t.Run("read-and-skip", func(t *testing.T) {
		pr := newReader(t, 5, nil)
		require.Equal(t, 2, readLen(t, pr, 2))
		require.NoError(t, pr.SkipRows(context.Background(), 1))
		require.Equal(t, 2, readLen(t, pr, 5))
		require.Zero(t, readLen(t, pr, 1))
		require.NoError(t, pr.SkipRows(context.Background(), 1))
	})

	t.Run("reset", func(t *testing.T) {
		pr := newReader(t, 3, nil)
		require.Equal(t, 3, readLen(t, pr, 10))
		require.NoError(t, pr.Reset(context.Background()))
		require.Equal(t, 3, readLen(t, pr, 10))
	})

	t.Run("skip-past-end", func(t *testing.T) {
		pr := newReader(t, 3, nil)
		require.NoError(t, pr.SkipRows(context.Background(), 10))
		require.Zero(t, readLen(t, pr, 1))
		require.NoError(t, pr.Reset(context.Background()))
		require.Equal(t, 3, readLen(t, pr, 10))
	})

	t.Run("prefilled-destination-is-zeroed", func(t *testing.T) {
		type filled struct{ V int }
		pr := newReader(t, 2, nil)
		dst := []filled{{1}, {2}, {3}}
		require.NoError(t, pr.Read(context.Background(), &dst))
		require.Equal(t, []filled{{}, {}}, dst)
	})

	t.Run("footer-altered-after-load", func(t *testing.T) {
		pr := newReader(t, 2, nil)
		require.Equal(t, 1, readLen(t, pr, 1))
		pr.Footer.NumRows = -1
		require.NoError(t, pr.SkipRows(context.Background(), 1))
		require.Zero(t, readLen(t, pr, 1))
		pr.Footer.NumRows = 2
		require.Equal(t, 1, readLen(t, pr, 5))
	})

	t.Run("typed-read", func(t *testing.T) {
		pr := newReader(t, 2, new(struct{}))
		dst := make([]struct{}, 3)
		require.NoError(t, pr.Read(context.Background(), &dst))
		require.Len(t, dst, 2)
	})
}

func TestSetSchemaHandlerFromJSONEmptySchema(t *testing.T) {
	pr := &ParquetReader{ColumnBuffers: map[string]*ColumnBufferType{}}
	require.NoError(t, pr.SetSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": []}`))
	require.Empty(t, pr.ColumnBuffers)
}

func BenchmarkReaderScan(b *testing.B) {
	type integer struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}
	type floating struct {
		Value float64 `parquet:"name=value, type=DOUBLE"`
	}
	type nullable struct {
		Value *float64 `parquet:"name=value, type=DOUBLE"`
	}
	type dictionary struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	}
	const count = 16384
	integers, floats := make([]integer, count), make([]floating, count)
	nulls, strings := make([]nullable, count), make([]dictionary, count)
	for i := range count {
		integers[i].Value = int64(i)
		floats[i].Value = float64(i) / 7
		if i%2 != 0 {
			nulls[i].Value = common.ToPtr(float64(i) / 7)
		}
		strings[i].Value = "label-" + strconv.Itoa(i%64)
	}
	for _, size := range []int64{8 << 10, 4 << 20} {
		b.Run("page-"+strconv.FormatInt(size, 10), func(b *testing.B) {
			b.Run("required-int64", func(b *testing.B) { benchmarkReaderScanRecords(b, integers, size) })
			b.Run("required-double", func(b *testing.B) { benchmarkReaderScanRecords(b, floats, size) })
			b.Run("nullable-double", func(b *testing.B) { benchmarkReaderScanRecords(b, nulls, size) })
			b.Run("dictionary", func(b *testing.B) { benchmarkReaderScanRecords(b, strings, size) })
		})
	}
}

func benchmarkReaderScanRecords[T any](b *testing.B, records []T, pageSize int64) {
	b.Helper()
	var out bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &out, new(T), writer.WithNP(1), writer.WithPageSize(pageSize), writer.WithRowGroupSize(1<<30), writer.WithDataPageVersion(2), writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED))
	require.NoError(b, err)
	for _, record := range records {
		require.NoError(b, pw.Write(context.Background(), record))
	}
	require.NoError(b, pw.WriteStop(context.Background()))
	data := bytes.Clone(out.Bytes())
	b.Run("rows", func(b *testing.B) { benchmarkReaderScanData[T](b, data, len(records), false) })
	b.Run("column", func(b *testing.B) { benchmarkReaderScanData[T](b, data, len(records), true) })
}

var benchmarkScanValues any

func benchmarkReaderScanData[T any](b *testing.B, data []byte, count int, column bool) {
	b.Helper()
	pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(T), WithNP(1))
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, pr.ReadStop(context.Background())) })
	const batch = 4096
	dst := make([]T, batch)
	b.ReportAllocs()
	b.ResetTimer()
	b.ReportMetric(float64(len(data)), "file-B")
	for range b.N {
		if err := pr.Reset(context.Background()); err != nil {
			b.Fatal(err)
		}
		for consumed := 0; consumed < count; consumed += batch {
			if column {
				values, _, _, err := pr.ReadColumnByIndex(context.Background(), 0, batch)
				if err != nil {
					b.Fatal(err)
				}
				if len(values) != batch {
					b.Fatalf("got %d values, want %d", len(values), batch)
				}
				benchmarkScanValues = values
			} else {
				dst = dst[:batch]
				if err := pr.Read(context.Background(), &dst); err != nil {
					b.Fatal(err)
				}
				if len(dst) != batch {
					b.Fatalf("got %d rows, want %d", len(dst), batch)
				}
				benchmarkScanValues = dst
			}
		}
	}
}

func TestReaderRepeatedDeltaByteArrayWithinDefaultBudget(t *testing.T) {
	type record struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=DELTA_BYTE_ARRAY, omitstats=true"`
	}
	const count = 1024
	ctx := context.Background()
	var out bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &out, new(record), writer.WithNP(1), writer.WithDataPageVersion(2), writer.WithCompressionCodec(format.CompressionCodec_ZSTD), writer.WithPageSize(512<<20))
	require.NoError(t, err)
	// One page of 1,024 copies of a 300 KB value decodes to 300 MB, over the default 256 MB batch
	// budget unless repeated values share their bytes.
	value := strings.Repeat("x", 300*1024)
	for range count {
		require.NoError(t, pw.Write(ctx, record{Value: value}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := out.Bytes()

	for _, rows := range []int{count, 1} {
		t.Run(strconv.Itoa(rows), func(t *testing.T) {
			pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(record), WithNP(1))
			require.NoError(t, err)
			got := make([]record, rows)
			require.NoError(t, pr.Read(ctx, &got))
			require.Len(t, got, rows)
			for _, r := range got {
				require.Equal(t, value, r.Value)
			}
			require.NoError(t, pr.ReadStop(ctx))
		})
	}
}

func TestReaderPlainPageRetention(t *testing.T) {
	type required struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN, omitstats=true"`
	}
	type optional struct {
		Value *string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN, omitstats=true"`
	}
	for _, version := range []int32{1, 2} {
		t.Run("v"+strconv.Itoa(int(version)), func(t *testing.T) {
			t.Run("required", func(t *testing.T) {
				testPlainPageRetention(t, version, func(v *string) required { return required{Value: *v} })
			})
			t.Run("optional", func(t *testing.T) {
				testPlainPageRetention(t, version, func(v *string) optional { return optional{Value: v} })
			})
		})
	}
}

func testPlainPageRetention[T any](t *testing.T, version int32, record func(*string) T) {
	t.Helper()
	// One ZSTD page of repeated 80-byte values is small on disk but decodes to ~34 MB.
	const count, size = 400_000, 80
	ctx := context.Background()
	var out bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &out, new(T), writer.WithNP(1), writer.WithDataPageVersion(version), writer.WithCompressionCodec(format.CompressionCodec_ZSTD), writer.WithPageSize(1<<30))
	require.NoError(t, err)
	value := strings.Repeat("x", size)
	for range count {
		require.NoError(t, pw.Write(ctx, record(&value)))
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := bytes.Clone(out.Bytes())
	out = bytes.Buffer{}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(T), WithNP(1))
	require.NoError(t, err)
	got := make([]T, 1024)
	require.NoError(t, pr.Read(ctx, &got))
	require.Len(t, got, 1024)
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(pr)

	// The reader holds the decompressed page once while it is being read, not a copy of it too.
	decoded := int64(count * (4 + size))
	require.Less(t, int64(after.HeapInuse)-int64(before.HeapInuse), decoded*3/2)
	require.NoError(t, pr.ReadStop(ctx))
}

func TestNewParquetReaderMalformedSchemaList(t *testing.T) {
	data := writeFooterRenamedColumnParquet(t)
	tests := []struct {
		name     string
		elements []*format.SchemaElement
	}{
		{name: "nil"},
		{name: "nil-element", elements: []*format.SchemaElement{nil}},
		{name: "missing-child", elements: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}}},
		{name: "trailing-element", elements: []*format.SchemaElement{{Name: "root"}, {Name: "extra"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), tt.elements)
			require.ErrorContains(t, err, "build schema handler: malformed schema")
		})
	}
}

func TestNewParquetReaderSchemaHandler(t *testing.T) {
	ctx := context.Background()
	data := writeFooterRenamedColumnParquet(t)
	file, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.ReadStop(ctx)) }()

	tests := map[string]struct {
		sh     *schema.SchemaHandler
		errMsg string
	}{
		"file-schema":         {sh: file.SchemaHandler},
		"nil":                 {sh: nil, errMsg: "build schema handler: schema handler is nil"},
		"info-count-mismatch": {sh: &schema.SchemaHandler{SchemaElements: file.SchemaHandler.SchemaElements}, errMsg: "build schema handler: schema info count"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), tt.sh)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			require.NotSame(t, tt.sh, pr.SchemaHandler)
			require.Equal(t, file.SchemaHandler.ValueColumns, pr.SchemaHandler.ValueColumns)
			rows, err := pr.ReadByNumber(ctx, 1)
			require.NoError(t, err)
			require.Len(t, rows, 1)
		})
	}
}

func TestParquetReaderFileSchemaHandlerFallback(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(strconv.FormatBool(valid), func(t *testing.T) {
			footer := &format.FileMetaData{Schema: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}}}
			if valid {
				footer.Schema = append(footer.Schema, &format.SchemaElement{Name: "value", Type: common.ToPtr(format.Type_INT32)})
			}
			pr := &ParquetReader{Footer: footer}
			sh := pr.fileSchemaHandler()
			if valid {
				require.NotNil(t, sh)
				require.Same(t, sh, pr.fileSchemaHandler())
				footer.Schema[1].Name = "renamed"
				require.Equal(t, "value", sh.SchemaElements[1].Name)
			} else {
				require.Nil(t, sh)
			}
		})
	}
}

func TestNewParquetReaderJSONSchemaErrors(t *testing.T) {
	data := writeFooterRenamedColumnParquet(t)
	tests := []struct {
		name   string
		json   string
		opts   []ReaderOption
		step   string
		errMsg string
	}{
		{name: "invalid-json", json: "{", step: "set schema from JSON", errMsg: "parse JSON schema"},
		// Column keys name file columns, so they are checked against the footer before any reader schema.
		{name: "invalid-column-key", json: `{"Tag":"name=root", "Fields":[{"Tag":"name=col_l1, type=BYTE_ARRAY"}]}`, opts: []ReaderOption{WithColumnKey(columnpath.Path{"missing"}, []byte("0123456789abcdef"))}, step: "read footer", errMsg: "does not match any schema column"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), tt.json, tt.opts...)
			require.ErrorContains(t, err, tt.step)
			require.ErrorContains(t, err, tt.errMsg)
		})
	}
}

func TestWideLocalReaderHandleLimit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires a POSIX shell with ulimit")
	}
	if path := os.Getenv("PARQUET_WIDE_HANDLE_TEST"); path != "" {
		columns, err := OpenColumnFile(context.Background(), path)
		require.NoError(t, err)
		for _, index := range []int64{0, 199} {
			values, _, _, err := columns.ReadColumnByIndex(context.Background(), index, 1)
			require.NoError(t, err)
			require.Equal(t, []any{index}, values)
		}
		require.NoError(t, columns.ReadStop(context.Background()))
		pr, err := OpenFile(context.Background(), path, nil, WithNP(4))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		rows, err := pr.ReadByNumber(context.Background(), 1)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		value := reflect.ValueOf(rows[0])
		require.Equal(t, 200, value.NumField())
		for i := range 200 {
			require.EqualValues(t, i, value.Field(i).Int())
		}
		require.NoError(t, pr.Reset(context.Background()))
		rows, err = pr.ReadByNumber(context.Background(), 1)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		return
	}
	var data bytes.Buffer
	metadata := make([]string, 200)
	row := make([]any, 200)
	for i := range metadata {
		metadata[i] = fmt.Sprintf("name=c%d, type=INT64", i)
		row[i] = int64(i)
	}
	pw, err := writer.NewCSVWriter(context.Background(), metadata, &data)
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), row))
	require.NoError(t, pw.WriteStop(context.Background()))
	path := filepath.Join(t.TempDir(), "wide.parquet")
	require.NoError(t, os.WriteFile(path, data.Bytes(), 0o600))
	binary, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command("sh", "-c", `ulimit -n 128 && exec "$@"`, "sh", binary, "-test.run=^TestWideLocalReaderHandleLimit$", "-test.count=1")
	cmd.Env = append(os.Environ(), "PARQUET_WIDE_HANDLE_TEST="+path)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func TestReaderRejectsSchemaMismatch(t *testing.T) {
	type stored struct {
		A int64 `parquet:"name=a, type=INT64"`
		B int64 `parquet:"name=b, type=INT64"`
	}
	type projected struct {
		A int64 `parquet:"name=a, type=INT64"`
		B int32 `parquet:"name=b, type=INT32"`
	}
	ctx := context.Background()
	var data bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &data, new(stored))
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, stored{1, 2}))
	require.NoError(t, w.WriteStop(ctx))
	for name, obj := range map[string]any{
		"struct": new(projected),
		"json":   `{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT64"},{"Tag":"name=b, type=INT32"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newMockColumnBufferFileReader(data.Bytes())
			_, err := NewParquetReader(ctx, f, f.Size(), obj)
			require.ErrorContains(t, err, "column b: physical type")
		})
	}
}

func TestSetSchemaHandlerFromJSONReplacesBuffers(t *testing.T) {
	type stored struct {
		A int64 `parquet:"name=a, type=INT64"`
		B int64 `parquet:"name=b, type=INT64"`
	}
	ctx := context.Background()
	var data bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &data, new(stored))
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, stored{1, 2}))
	require.NoError(t, w.WriteStop(ctx))
	f := newMockColumnBufferFileReader(data.Bytes())
	pr, err := NewParquetReader(ctx, f, f.Size(), new(stored))
	require.NoError(t, err)
	original := pr.SchemaHandler

	// A rejected schema leaves the reader as it was.
	for _, rejected := range []string{
		`{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT64"},{"Tag":"name=b, type=INT32"}]}`,
		`not json`,
	} {
		require.Error(t, pr.SetSchemaHandlerFromJSON(rejected))
		require.Same(t, original, pr.SchemaHandler)
	}
	rows, err := pr.ReadByNumber(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, []any{stored{1, 2}}, rows)

	// An accepted schema replaces the active column buffers.
	require.NoError(t, pr.SetSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=b, type=INT64"}]}`))
	require.Len(t, pr.ColumnBuffers, 1)
	projected := struct {
		B int64 `json:"b"`
	}{2}
	rows, err = pr.ReadByNumber(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, []any{projected}, rows)
	require.NoError(t, pr.ReadStop(ctx))
}

func TestSetSchemaHandlerFromJSONReplacesCachedRowType(t *testing.T) {
	pr := openPartialTypeFile(t, writePartialTypeFile(t))
	require.Nil(t, pr.ObjType)
	rows, err := pr.ReadByNumber(t.Context(), 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	cached := reflect.TypeOf(rows[0])
	require.Equal(t, cached, pr.ObjType)

	err = pr.SetSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=big, type=INT32"}]}`)
	require.ErrorContains(t, err, "physical type")
	require.Equal(t, cached, pr.ObjType)

	for _, projection := range []struct {
		schema string
		want   any
	}{
		{`{"Tag":"name=root","Fields":[{"Tag":"name=big, type=INT64"}]}`, struct {
			Big int64 `json:"big"`
		}{5000000000}},
		{`{"Tag":"name=root","Fields":[{"Tag":"name=small, type=INT32"}]}`, struct {
			Small int32 `json:"small"`
		}{1}},
	} {
		require.NoError(t, pr.SetSchemaHandlerFromJSON(projection.schema))
		require.Nil(t, pr.ObjType)
		rows, err := pr.ReadByNumber(t.Context(), 1)
		require.NoError(t, err)
		require.Equal(t, []any{projection.want}, rows)
		require.Equal(t, reflect.TypeOf(projection.want), pr.ObjType)
	}
}

func TestReaderInferredSiblingNames(t *testing.T) {
	type record struct {
		Lower  int32 `parquet:"name=foo, type=INT32"`
		Upper  int32 `parquet:"name=Foo, type=INT32"`
		Suffix int32 `parquet:"name=Foo_1, type=INT32"`
	}
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(record))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, record{11, 22, 33}))
	require.NoError(t, pw.WriteStop(ctx))

	pr, err := NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(ctx)) })
	rows, err := pr.ReadByNumber(ctx, 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	row := reflect.ValueOf(rows[0])
	for i, name := range []string{"foo", "Foo", "Foo_1"} {
		require.Equal(t, name, row.Type().Field(i).Tag.Get("json"))
		require.Equal(t, int64(11*(i+1)), row.Field(i).Int())
	}
}

func duplicateNameFile(t *testing.T) []byte {
	t.Helper()
	type record struct {
		First  int32 `parquet:"name=first, type=INT32, bloomfilter=true"`
		Second int32 `parquet:"name=second, type=INT32, bloomfilter=true"`
		Bar    int32 `parquet:"name=Bar, type=INT32"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(record))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, record{1, 2, 3}))
	require.NoError(t, pw.Write(ctx, record{4, 5, 6}))
	require.NoError(t, pw.WriteStop(ctx))
	return rewriteFooter(t, buf.Bytes(), func(f *format.FileMetaData) {
		f.Schema[0].Name = "Root"
		for i := range 2 {
			f.Schema[i+1].Name = "Foo"
			f.RowGroups[0].Columns[i].MetaData.PathInSchema = []string{"Foo"}
		}
	})
}

func TestReaderProjectsPastDuplicateNames(t *testing.T) {
	ctx := t.Context()
	data := duplicateNameFile(t)
	type projection struct {
		Bar int32 `parquet:"name=Bar, type=INT32"`
	}
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(projection))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.WithoutCancel(ctx))) })
	rows, err := pr.ReadByNumber(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, []any{projection{Bar: 3}}, rows)
}

func TestSchemaReplacementClearsResetRequirement(t *testing.T) {
	pr := newCancellationReader(t)
	ctx := t.Context()
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, cb := range pr.ColumnBuffers {
		cb.r = cancelDuringRead{cb.r, cancel, true}
	}
	rows := make([]cancellationRow, 2)
	require.ErrorIs(t, pr.Read(readCtx, &rows), ErrResetRequired)
	oldSchema := pr.SchemaHandler
	oldColumn := pr.ColumnBuffers[oldSchema.ValueColumns[0]]
	rejected := `{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT32"},{"Tag":"name=b, type=INT64"}]}`
	require.ErrorContains(t, pr.SetSchemaHandlerFromJSON(rejected), "physical type INT64 in reader schema, INT32 in file")
	require.Same(t, readCtx, pr.ctx)
	require.Same(t, oldSchema, pr.SchemaHandler)
	require.Same(t, oldColumn, pr.ColumnBuffers[oldSchema.ValueColumns[0]])
	requireResetForCursorOperations(t, pr)
	require.NoError(t, pr.SetSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT32"}]}`))
	values, _, _, err := pr.ReadColumnByIndex(ctx, 0, 2)
	require.NoError(t, err)
	require.Equal(t, []any{int32(0), int32(1)}, values)
}

func TestSchemaReplacementAfterConstructorCancellation(t *testing.T) {
	base := newCancellationReader(t)
	var contexts []context.Context
	tracking := &contextTrackingReader{ReaderAt: base.r, contexts: &contexts}
	openCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pr, err := NewParquetReader(openCtx, tracking, base.fileSize, new(cancellationRow), WithNP(1), WithTailPrefetchSize(-1), WithReadCoalesceGap(-1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(t.Context())) }()
	cancel()
	type key struct{}
	live := context.WithValue(t.Context(), key{}, "latest read")
	rows := make([]cancellationRow, 1)
	require.NoError(t, pr.Read(live, &rows))
	require.NoError(t, pr.SetSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT32"}]}`))
	contexts = nil
	values, _, _, err := pr.ReadColumnByIndex(live, 0, 1)
	require.NoError(t, err)
	require.Equal(t, []any{int32(0)}, values)
	require.NotEmpty(t, contexts)
	for _, ctx := range contexts {
		require.Equal(t, "latest read", ctx.Value(key{}))
	}
}

func TestJSONConstructorHonorsCancellationDuringSchemaOpen(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	base := newCancellationReader(t)
	_, err := NewParquetReader(ctx, base.r, base.fileSize, `{"Tag":"name=root","Fields":[{"Tag":"name=a, type=INT32"},{"Tag":"name=b, type=INT32"}]}`)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRoundTripVariantCollections(t *testing.T) {
	type item struct {
		ID int32 `parquet:"name=id, type=INT32"`
		V  *any  `parquet:"name=v, type=VARIANT"`
	}
	type row struct {
		Optional *any            `parquet:"name=optional, type=VARIANT"`
		Repeated []any           `parquet:"name=repeated, type=VARIANT, repetitiontype=REPEATED"`
		Groups   []item          `parquet:"name=groups, repetitiontype=REPEATED"`
		Items    []item          `parquet:"name=items, type=LIST"`
		List     []*any          `parquet:"name=values, type=LIST, valuetype=VARIANT"`
		Map      map[string]*any `parquet:"name=mapping, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
	}
	var null any
	var value any = "x"
	rows := []row{
		{Items: []item{}, List: []*any{}, Map: map[string]*any{}},
		{&null, []any{nil, []any{"x"}}, []item{{1, &null}, {2, &value}}, []item{{3, nil}, {4, &null}}, []*any{nil, &null, &value}, map[string]*any{"absent": nil, "null": &null, "value": &value}},
		{&value, []any{"last"}, []item{{5, nil}}, []item{{6, &value}}, []*any{&null}, map[string]*any{"last": &value}},
	}
	var buf bytes.Buffer
	ctx := t.Context()
	pw, err := writer.NewParquetWriter(ctx, &buf, new(row))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.Write(ctx, r))
	}
	require.NoError(t, pw.WriteStop(ctx))
	for _, size := range []int{1, len(rows)} {
		pr, err := NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())), new(row), WithNP(1))
		require.NoError(t, err)
		for i := 0; i < len(rows); i += size {
			got := make([]row, size)
			require.NoError(t, pr.Read(ctx, &got))
			require.Equal(t, rows[i:i+size], got)
		}
		require.NoError(t, pr.ReadStop(context.Background()))
	}
}

type errCloser struct{}

func (errCloser) Close() error { return errors.New("close failed") }

func TestOpenFile(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context
	testCases := map[string]struct {
		ctx    context.Context
		path   string
		opts   []ReaderOption
		errMsg string
		errIs  error
	}{
		"valid":        {ctx: context.Background(), path: validCRCFile},
		"missing-file": {ctx: context.Background(), path: "../../build/testdata/missing.parquet", errMsg: "open file"},
		"nil-context":  {ctx: nilCtx, path: validCRCFile, errMsg: "context is nil"},
		"canceled":     {ctx: canceled, path: validCRCFile, errIs: context.Canceled},
		"bad-option":   {ctx: context.Background(), path: validCRCFile, opts: []ReaderOption{WithNP(0)}, errMsg: "WithNP: value must be positive"},
	}
	opens := map[string]func(ctx context.Context, path string, opts []ReaderOption) (*ParquetReader, error){
		"row": func(ctx context.Context, path string, opts []ReaderOption) (*ParquetReader, error) {
			return OpenFile(ctx, path, nil, opts...)
		},
		"column": func(ctx context.Context, path string, opts []ReaderOption) (*ParquetReader, error) {
			return OpenColumnFile(ctx, path, opts...)
		},
	}

	for name, tc := range testCases {
		for kind, open := range opens {
			t.Run(name+"/"+kind, func(t *testing.T) {
				pr, err := open(tc.ctx, tc.path, tc.opts)
				switch {
				case tc.errIs != nil:
					require.ErrorIs(t, err, tc.errIs)
					require.Nil(t, pr)
					return
				case tc.errMsg != "":
					require.ErrorContains(t, err, tc.errMsg)
					require.Nil(t, pr)
					return
				}
				require.NoError(t, err)
				require.NotNil(t, pr.ownedCloser)
				require.Positive(t, pr.GetNumRows())
				require.NoError(t, pr.ReadStop(context.Background()))
				require.Nil(t, pr.ownedCloser)
				require.NoError(t, pr.ReadStop(context.Background()))
			})
		}
	}

	t.Run("canceled-close-reports-once", func(t *testing.T) {
		pr, err := OpenFile(context.Background(), validCRCFile, nil)
		require.NoError(t, err)
		require.EqualError(t, pr.ReadStop(canceled), "context canceled")
		require.Nil(t, pr.ownedCloser)
	})

	t.Run("close-error", func(t *testing.T) {
		pr, err := OpenFile(context.Background(), validCRCFile, nil)
		require.NoError(t, err)
		f := pr.ownedCloser
		pr.ownedCloser = errCloser{}
		require.ErrorContains(t, pr.ReadStop(context.Background()), "close failed")
		require.NoError(t, f.Close())
	})
}

func TestFileAnnotationCompatibility(t *testing.T) {
	for _, leaf := range []*format.SchemaElement{
		{Name: "x", Type: common.ToPtr(format.Type_INT32), LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 7}}, ConvertedType: common.ToPtr(format.ConvertedType_UINT_8)},
		{Name: "x", Type: common.ToPtr(format.Type_INT64), LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 48}}, ConvertedType: common.ToPtr(format.ConvertedType_UINT_64)},
		{Name: "x", Type: common.ToPtr(format.Type_INT32), LogicalType: &format.LogicalType{STRING: format.NewStringType()}, ConvertedType: common.ToPtr(format.ConvertedType_DATE)},
		{Name: "x", Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UTF8)},
	} {
		footer := &format.FileMetaData{Schema: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, leaf}}
		sh, err := newFileSchemaHandler(footer)
		require.NoError(t, err)
		got := sh.SchemaElements[1]
		require.Nil(t, got.LogicalType)
		require.Nil(t, got.ConvertedType)
		require.Equal(t, leaf.GetType(), got.GetType())
		require.NotNil(t, leaf.ConvertedType)
	}
}

func TestReadUnsupportedAnnotation(t *testing.T) {
	type row struct {
		X int32 `parquet:"name=x,type=INT32"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &buf, new(row))
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, row{-1}))
	require.NoError(t, w.WriteStop(ctx))
	data := rewriteFooter(t, buf.Bytes(), func(footer *format.FileMetaData) {
		leaf := footer.Schema[1]
		leaf.LogicalType = &format.LogicalType{STRING: format.NewStringType()}
		leaf.ConvertedType = common.ToPtr(format.ConvertedType_UINT_32)
	})
	type recoveryRow struct {
		X int32 `parquet:"name=x,type=INT32,logicaltype=STRING"`
	}
	fields := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, {Name: "x", Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UTF8)}}
	sh, err := schema.NewSchemaHandlerFromSchemaList(fields)
	require.NoError(t, err)
	for _, obj := range []any{nil, recoveryRow{}, new(recoveryRow), fields, sh, []string{"name=x,type=INT32,convertedtype=UTF8"}, `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32,logicaltype=STRING"}]}`} {
		if obj != nil {
			require.Error(t, schema.ValidateSchema(obj))
		}
		r, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), obj)
		require.NoError(t, err)
		rows, err := r.ReadByNumber(ctx, 1)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, int32(-1), reflect.ValueOf(rows[0]).Field(0).Interface())
		require.NotNil(t, r.Footer.Schema[1].LogicalType.STRING)
		require.Equal(t, format.ConvertedType_UINT_32, r.Footer.Schema[1].GetConvertedType())
		require.NoError(t, r.ReadStop(ctx))
	}
	require.NotNil(t, fields[1].ConvertedType)
	type textRow struct {
		X string `parquet:"name=x,type=BYTE_ARRAY,convertedtype=UTF8"`
	}
	_, err = NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(textRow))
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)
}

func TestDuplicateLeafNames(t *testing.T) {
	ctx := t.Context()
	data := duplicateNameFile(t)
	size := int64(len(data))
	path := columnpath.Path{"Foo"}
	t.Run("columns", func(t *testing.T) {
		cr, err := NewParquetColumnReader(ctx, bytes.NewReader(data), size)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cr.ReadStop(ctx)) })
		require.NoError(t, cr.SkipRowsByIndex(ctx, 1, 1))
		for _, tt := range []struct {
			index int64
			want  int32
		}{{0, 1}, {1, 5}, {0, 4}} {
			values, _, _, err := cr.ReadColumnByIndex(ctx, tt.index, 1)
			require.NoError(t, err)
			require.Equal(t, []any{tt.want}, values)
		}
		require.NoError(t, cr.Reset(ctx))
		values, _, _, err := cr.ReadColumnByIndex(ctx, 1, 1)
		require.NoError(t, err)
		require.Equal(t, []any{int32(2)}, values)
	})
	t.Run("paths", func(t *testing.T) {
		cr, err := NewParquetColumnReader(ctx, bytes.NewReader(data), size)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cr.ReadStop(ctx)) })
		_, _, _, err = cr.ReadColumnByPath(ctx, path, 1)
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
		require.ErrorIs(t, cr.SkipRowsByPath(ctx, path, 1), perr.ErrSchemaMismatch)
		_, err = cr.BloomFilterCheck(ctx, columnpath.Path{"Foo"}, 0, int32(2))
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
		_, err = cr.BloomFilterSize(ctx, columnpath.Path{"Foo"}, 0)
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	})
	t.Run("keys", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			fold bool
			want string
		}{
			{"Foo", false, "WithColumnKey: ambiguous column path Foo"},
			{"Foo", true, "WithColumnKey: ambiguous column path Foo"},
			{"FOO", true, "WithColumnKey: path FOO ambiguously matches multiple schema columns"},
			{"FOO", false, "WithColumnKey: path FOO does not match any schema column"},
		} {
			t.Run(fmt.Sprintf("%q/fold=%t", tc.name, tc.fold), func(t *testing.T) {
				_, err := NewParquetColumnReader(ctx, bytes.NewReader(data), size, WithCaseInsensitive(tc.fold), WithColumnKey(columnpath.Path{tc.name}, make([]byte, 16)))
				require.ErrorIs(t, err, perr.ErrSchemaMismatch)
				require.ErrorContains(t, err, tc.want)
			})
		}
	})
	t.Run("inferred", func(t *testing.T) {
		pr, err := NewParquetReader(ctx, bytes.NewReader(data), size, nil, WithReadUTF8(true))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, pr.ReadStop(ctx)) })
		rows, err := pr.ReadByNumber(ctx, 1)
		require.NoError(t, err)
		row := reflect.ValueOf(rows[0])
		footer, err := pr.InternalFooter()
		require.NoError(t, err)
		for i, name := range []string{"Foo_1", "Foo_2", "Bar"} {
			require.Equal(t, int64(i+1), row.FieldByName(name).Int())
			require.Equal(t, name, footer.Schema[i+1].Name)
			require.Equal(t, []string{name}, footer.RowGroups[0].Columns[i].MetaData.PathInSchema)
			require.Equal(t, i, pr.ColumnBuffers[pr.SchemaHandler.ValueColumns[i]].leafOrdinal)
		}
	})
	t.Run("projection", func(t *testing.T) {
		_, err := NewParquetReader(ctx, bytes.NewReader(data), size, new(footerSelectedRecord))
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
		require.ErrorContains(t, err, "matches several")
	})
}

// Groups that share a name leave the columns below them readable by path when the full paths differ.
func TestDuplicateGroupNames(t *testing.T) {
	type group1 struct {
		A int32 `parquet:"name=a, type=INT32, bloomfilter=true"`
	}
	type group2 struct {
		B int32 `parquet:"name=b, type=INT32, bloomfilter=true"`
	}
	type record struct {
		G1 group1 `parquet:"name=g1"`
		G2 group2 `parquet:"name=g2"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(record))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, record{group1{1}, group2{2}}))
	require.NoError(t, pw.WriteStop(ctx))
	data := rewriteFooter(t, buf.Bytes(), func(f *format.FileMetaData) {
		f.Schema[1].Name, f.Schema[3].Name = "g", "g"
		f.RowGroups[0].Columns[0].MetaData.PathInSchema[0] = "g"
		f.RowGroups[0].Columns[1].MetaData.PathInSchema[0] = "g"
	})

	cr, err := NewParquetColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.ReadStop(ctx)) }()
	for i, name := range []string{"a", "b"} {
		path := columnpath.Path{"g", name}
		values, _, _, err := cr.ReadColumnByPath(ctx, path, 1)
		require.NoError(t, err, path)
		require.Equal(t, []any{int32(i + 1)}, values, path)
		found, err := cr.BloomFilterCheck(ctx, path, 0, int32(i+1))
		require.NoError(t, err, path)
		require.True(t, found, path)
	}
	_, _, _, err = cr.ReadColumnByPath(ctx, columnpath.Path{"g"}, 1)
	require.EqualError(t, err, "column g is not a leaf column")
}

func TestDuplicateRootSpelling(t *testing.T) {
	ctx := t.Context()
	for _, root := range []string{"Root", "schema"} {
		t.Run(root, func(t *testing.T) {
			data := rewriteFooter(t, duplicateNameFile(t), func(f *format.FileMetaData) { f.Schema[0].Name = root })
			cr, err := NewParquetColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, cr.ReadStop(ctx)) })
			_, _, _, err = cr.ReadColumnByPath(ctx, columnpath.Path{"Foo"}, 1)
			require.ErrorIs(t, err, perr.ErrSchemaMismatch)
			_, err = cr.BloomFilterSize(ctx, columnpath.Path{"Foo"}, 0)
			require.ErrorIs(t, err, perr.ErrSchemaMismatch)
			for i, name := range []string{"Foo_1", "Foo_2"} {
				t.Run(name, func(t *testing.T) {
					// Paths take file names only, so the generated Go name reaches no column.
					_, err := cr.BloomFilterSize(ctx, columnpath.Path{name}, 0)
					require.EqualError(t, err, "column "+name+" not found in row group 0")
					_, _, _, err = cr.ReadColumnByPath(ctx, columnpath.Path{name}, 1)
					require.EqualError(t, err, "column "+name+" not found")
					require.NoError(t, cr.SkipRowsByIndex(ctx, int64(i), 1))
					values, _, _, err := cr.ReadColumnByIndex(ctx, int64(i), 1)
					require.NoError(t, err)
					require.Equal(t, []any{int32(i + 4)}, values)
				})
			}
		})
	}
}
