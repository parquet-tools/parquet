package writer

import (
	"bytes"
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/reader"
	"github.com/parquet-tools/parquet/source/writerfile"
)

func TestWithSortingColumns(t *testing.T) {
	type row struct {
		ID   int64  `parquet:"name=id, type=INT64"`
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	columns := []*format.SortingColumn{
		{ColumnIdx: 0, Descending: false, NullsFirst: true},
		{ColumnIdx: 1, Descending: true, NullsFirst: false},
	}
	pw, buf, err := createTestParquetWriter(new(row), WithNP(1), WithSortingColumns(columns...))
	require.NoError(t, err)

	// The option owns its configuration after construction.
	columns[0].ColumnIdx = 1
	columns[1] = nil

	require.NoError(t, pw.Write(context.Background(), row{ID: 1, Name: "a"}))
	require.NoError(t, pw.Flush(context.Background(), true))
	require.NoError(t, pw.Write(context.Background(), row{ID: 2, Name: "b"}))
	require.NoError(t, pw.WriteStop(context.Background()))

	pr, pf, err := createTestParquetReader(buf.Bytes(), new(row), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pf.Close()) }()

	want := []*format.SortingColumn{
		{ColumnIdx: 0, Descending: false, NullsFirst: true},
		{ColumnIdx: 1, Descending: true, NullsFirst: false},
	}
	require.Len(t, pr.Footer.RowGroups, 2)
	for rowGroupIndex := range pr.Footer.RowGroups {
		got, sortingErr := pr.RowGroupSortingColumns(rowGroupIndex)
		require.NoError(t, sortingErr)
		require.Equal(t, want, got)
	}
}

func TestWithSortingColumnsValidation(t *testing.T) {
	type row struct {
		ID   int64  `parquet:"name=id, type=INT64"`
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	tests := []struct {
		name    string
		columns []*format.SortingColumn
		wantErr string
	}{
		{name: "nil column", columns: []*format.SortingColumn{nil}, wantErr: "sorting column 0 is nil"},
		{name: "negative ordinal", columns: []*format.SortingColumn{{ColumnIdx: -1}}, wantErr: "column index must be non-negative"},
		{name: "ordinal out of range", columns: []*format.SortingColumn{{ColumnIdx: 2}}, wantErr: "column index 2 out of range [0, 2)"},
		{name: "duplicate ordinal", columns: []*format.SortingColumn{{ColumnIdx: 1}, {ColumnIdx: 1}}, wantErr: "column index 1 is duplicated"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, buf, err := createTestParquetWriter(new(row), WithSortingColumns(tt.columns...))
			require.ErrorContains(t, err, tt.wantErr)
			require.Empty(t, buf.Bytes())
		})
	}
}

func TestWithSortingColumnsRequiresSchema(t *testing.T) {
	_, buf, err := createTestParquetWriter(nil, WithSortingColumns(&format.SortingColumn{ColumnIdx: 0}))
	require.ErrorContains(t, err, "WithSortingColumns: schema handler is required")
	require.Empty(t, buf.Bytes())
}

func TestSortingColumnsValidatedByAllWriters(t *testing.T) {
	jsonSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"}]}`
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	invalid := WithSortingColumns(&format.SortingColumn{ColumnIdx: 1})

	tests := []struct {
		name string
		new  func() (*bytes.Buffer, error)
	}{
		{
			name: "ParquetWriter JSON schema",
			new: func() (*bytes.Buffer, error) {
				buf := new(bytes.Buffer)
				_, err := NewParquetWriter(context.Background(), writerfile.NewWriterFile(buf), jsonSchema, invalid)
				return buf, err
			},
		},
		{
			name: "JSONWriter",
			new: func() (*bytes.Buffer, error) {
				buf := new(bytes.Buffer)
				_, err := NewJSONWriter(context.Background(), jsonSchema, writerfile.NewWriterFile(buf), invalid)
				return buf, err
			},
		},
		{
			name: "CSVWriter",
			new: func() (*bytes.Buffer, error) {
				buf := new(bytes.Buffer)
				_, err := NewCSVWriter(context.Background(), []string{"name=id, type=INT64"}, writerfile.NewWriterFile(buf), invalid)
				return buf, err
			},
		},
		{
			name: "ArrowWriter",
			new: func() (*bytes.Buffer, error) {
				buf := new(bytes.Buffer)
				_, err := NewArrowWriter(context.Background(), arrowSchema, writerfile.NewWriterFile(buf), invalid)
				return buf, err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf, err := tt.new()
			require.ErrorContains(t, err, "column index 1 out of range [0, 1)")
			require.Empty(t, buf.Bytes())
		})
	}
}
