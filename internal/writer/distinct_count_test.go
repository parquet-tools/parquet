package writer

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/reader"
)

func TestSetDistinctCount(t *testing.T) {
	type nested struct {
		Tag string `parquet:"name=tag, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
	}
	type record struct {
		ID      int64  `parquet:"name=id, type=INT64, encoding=PLAIN"`
		DictCol string `parquet:"name=dict_col, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		OmitCol string `parquet:"name=omit_col, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN, omitstats=true"`
		OptCol  *int32 `parquet:"name=opt_col, type=INT32, encoding=PLAIN"`
		Sub     nested `parquet:"name=sub"`
	}
	ctx := t.Context()

	t.Run("plain_dict_override_omitstats_and_cleared_between_row_groups", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewParquetWriter(ctx, &buf, new(record), WithNP(1))
		require.NoError(t, err)

		v1 := int32(10)
		require.NoError(t, pw.Write(ctx, record{ID: 1, DictCol: "a", OmitCol: "x", OptCol: &v1, Sub: nested{Tag: "t1"}}))
		require.NoError(t, pw.Write(ctx, record{ID: 2, DictCol: "a", OmitCol: "y", OptCol: nil, Sub: nested{Tag: "t2"}}))
		require.NoError(t, pw.Write(ctx, record{ID: 3, DictCol: "b", OmitCol: "z", OptCol: nil, Sub: nested{Tag: "t1"}}))

		require.NoError(t, pw.SetDistinctCount(columnpath.Path{"id"}, 3))
		// The dictionary has two entries.
		require.NoError(t, pw.SetDistinctCount(columnpath.Path{"dict_col"}, 1))
		require.NoError(t, pw.SetDistinctCount(columnpath.Path{"omit_col"}, 3))
		require.NoError(t, pw.SetDistinctCount(columnpath.Path{"opt_col"}, 1))
		require.NoError(t, pw.SetDistinctCount(columnpath.Path{"sub", "tag"}, 2))
		require.NoError(t, pw.Flush(ctx, true))

		// Leave the second group’s counts unset.
		require.NoError(t, pw.Write(ctx, record{ID: 4, DictCol: "c", OmitCol: "w", OptCol: &v1, Sub: nested{Tag: "t3"}}))
		require.NoError(t, pw.Write(ctx, record{ID: 5, DictCol: "d", OmitCol: "v", OptCol: &v1, Sub: nested{Tag: "t3"}}))
		require.NoError(t, pw.WriteStop(ctx))

		pr, err := reader.NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), new(record))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		require.Len(t, pr.Footer.RowGroups, 2)

		rg0 := pr.Footer.RowGroups[0].Columns
		require.NotNil(t, rg0[0].MetaData.Statistics.DistinctCount)
		require.Equal(t, int64(3), *rg0[0].MetaData.Statistics.DistinctCount)
		require.NotNil(t, rg0[1].MetaData.Statistics.DistinctCount)
		require.Equal(t, int64(1), *rg0[1].MetaData.Statistics.DistinctCount)
		require.Nil(t, rg0[2].MetaData.Statistics)
		require.NotNil(t, rg0[3].MetaData.Statistics.DistinctCount)
		require.Equal(t, int64(1), *rg0[3].MetaData.Statistics.DistinctCount)
		require.NotNil(t, rg0[4].MetaData.Statistics.DistinctCount)
		require.Equal(t, int64(2), *rg0[4].MetaData.Statistics.DistinctCount)

		rg1 := pr.Footer.RowGroups[1].Columns
		require.Nil(t, rg1[0].MetaData.Statistics.DistinctCount)
		require.NotNil(t, rg1[1].MetaData.Statistics.DistinctCount)
		require.Equal(t, int64(2), *rg1[1].MetaData.Statistics.DistinctCount)
		require.Nil(t, rg1[2].MetaData.Statistics)
		require.Nil(t, rg1[3].MetaData.Statistics.DistinctCount)
		require.Nil(t, rg1[4].MetaData.Statistics.DistinctCount)
	})

	t.Run("validation_errors", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewParquetWriter(ctx, &buf, new(record), WithNP(1))
		require.NoError(t, err)

		require.ErrorIs(t, pw.SetDistinctCount(columnpath.Path{"id"}, -1), perr.ErrInvalidOption)
		require.ErrorIs(t, pw.SetDistinctCount(columnpath.Path{"no_such_col"}, 1), perr.ErrSchemaMismatch)
		require.ErrorIs(t, pw.SetDistinctCount(columnpath.Path{"sub"}, 1), perr.ErrSchemaMismatch)
		require.ErrorIs(t, pw.SetDistinctCount(columnpath.Path{}, 1), perr.ErrSchemaMismatch)
		// Paths take file names below the root, so Go names, joined and rooted forms reach no column.
		for _, path := range []columnpath.Path{{"ID"}, {"sub.tag"}, {"Sub", "Tag"}, {"parquet_go_root", "id"}} {
			err := pw.SetDistinctCount(path, 1)
			require.ErrorIs(t, err, perr.ErrSchemaMismatch, path)
			require.EqualError(t, err, "SetDistinctCount: column "+path.String()+" not found")
		}
		require.EqualError(t, pw.SetDistinctCount(columnpath.Path{"sub"}, 1), "SetDistinctCount: column sub is not a leaf column")

		require.NoError(t, pw.Write(ctx, record{ID: 1, DictCol: "a", OptCol: nil, Sub: nested{Tag: "t"}}))
		require.NoError(t, pw.SetDistinctCount(columnpath.Path{"opt_col"}, 1))
		err = pw.Flush(ctx, true)
		require.ErrorIs(t, err, perr.ErrInvalidOption)
		require.ErrorContains(t, err, "exceeds non-null value count 0")

		require.NoError(t, pw.SetDistinctCount(columnpath.Path{"opt_col"}, 0))
		require.NoError(t, pw.WriteStop(ctx))

		require.ErrorIs(t, pw.SetDistinctCount(columnpath.Path{"id"}, 0), perr.ErrWriterClosed)

		pw3, err := NewParquetWriter(ctx, &buf, new(record), WithNP(1))
		require.NoError(t, err)
		require.NoError(t, pw3.SetDistinctCount(columnpath.Path{"id"}, 1))
		ch := &layout.Chunk{ChunkHeader: &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: 2}}}
		require.NoError(t, pw3.applyDistinctCount(pw3.SchemaHandler.ValueColumns[0], ch))
		require.NotNil(t, ch.ChunkHeader.MetaData.Statistics)
		require.Equal(t, int64(1), *ch.ChunkHeader.MetaData.Statistics.DistinctCount)
	})
}
