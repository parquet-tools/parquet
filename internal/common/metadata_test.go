package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestCloneMetadata(t *testing.T) {
	orig := &format.FileMetaData{
		Schema:    []*format.SchemaElement{nil, {Name: "x", Type: ToPtr(format.Type_INT32)}},
		RowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{PathInSchema: []string{"x"}, Statistics: &format.Statistics{MinValue: []byte{1}, MaxValue: []byte{}}}}}}},
	}
	copy := CloneMetadata(orig)
	require.Equal(t, orig, copy)
	*copy.Schema[1].Type = format.Type_INT64
	col := copy.RowGroups[0].Columns[0].MetaData
	col.PathInSchema[0] = "y"
	col.Statistics.MinValue[0] = 2
	require.Equal(t, format.Type_INT32, orig.Schema[1].GetType())
	require.Equal(t, []string{"x"}, orig.RowGroups[0].Columns[0].MetaData.PathInSchema)
	require.Equal(t, []byte{1}, orig.RowGroups[0].Columns[0].MetaData.Statistics.MinValue)
}
