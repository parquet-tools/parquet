package parquet_test

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
)

func TestNewColumnReader(t *testing.T) {
	data := writeSampleStudents(t, 25)
	testCases := map[string]struct {
		file   io.ReaderAt
		opts   []parquet.ReaderOption
		errMsg string
	}{
		"valid":          {file: bytes.NewReader(data)},
		"nil-option":     {file: bytes.NewReader(data), opts: []parquet.ReaderOption{nil}},
		"nil-file":       {file: nil, errMsg: "reader is nil"},
		"typed-nil-file": {file: (*bytes.Reader)(nil), errMsg: "reader is nil"},
		"bad-batch-size": {file: bytes.NewReader(data), opts: []parquet.ReaderOption{parquet.WithBatchSize(0)}, errMsg: "WithBatchSize: value must be positive, got 0"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cr, err := parquet.NewColumnReader(context.Background(), tc.file, int64(len(data)), tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, cr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, cr.Close())
		})
	}
}

func TestColumnReaderReadAndSkip(t *testing.T) {
	data := writeSampleStudents(t, 25)
	idIndex := func(cr *parquet.ColumnReader) int32 { return leafIndex(t, cr.Schema(), parquet.ColumnPath{"id"}) }

	t.Run("read-skip-reset", func(t *testing.T) {
		ctx := context.Background()
		cr, err := parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)), parquet.WithNP(2))
		require.NoError(t, err)
		defer func() { require.NoError(t, cr.Close()) }()
		id := idIndex(cr)

		require.NoError(t, cr.SkipColumnRows(ctx, id, 3))
		vals, rls, dls, err := cr.ReadColumn(ctx, id, 4)
		require.NoError(t, err)
		require.Equal(t, []any{int64(3), int64(4), int64(5), int64(6)}, vals)
		require.Equal(t, []int32{0, 0, 0, 0}, rls)
		require.Equal(t, []int32{0, 0, 0, 0}, dls)

		require.NoError(t, cr.SkipColumnRows(ctx, id, 2))
		vals, _, _, err = cr.ReadColumn(ctx, id, 2)
		require.NoError(t, err)
		require.Equal(t, []any{int64(9), int64(10)}, vals)

		// Reset restarts the column at row zero.
		require.NoError(t, cr.Reset(ctx))
		vals, _, _, err = cr.ReadColumn(ctx, id, 1)
		require.NoError(t, err)
		require.Equal(t, []any{int64(0)}, vals)
	})

	t.Run("after-close", func(t *testing.T) {
		ctx := context.Background()
		ops := map[string]func(cr *parquet.ColumnReader) error{
			"read": func(cr *parquet.ColumnReader) error {
				_, _, _, err := cr.ReadColumn(ctx, idIndex(cr), 1)
				return err
			},
			"skip":  func(cr *parquet.ColumnReader) error { return cr.SkipColumnRows(ctx, idIndex(cr), 1) },
			"reset": func(cr *parquet.ColumnReader) error { return cr.Reset(ctx) },
		}
		for name, op := range ops {
			t.Run(name, func(t *testing.T) {
				cr, err := parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
				require.NoError(t, err)
				require.NoError(t, op(cr))
				require.NoError(t, cr.Close())
				require.EqualError(t, op(cr), "reader closed")
			})
		}
	})

	t.Run("unknown-column", func(t *testing.T) {
		ctx := context.Background()
		cr, err := parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
		require.NoError(t, err)
		defer func() { require.NoError(t, cr.Close()) }()

		_, _, _, err = cr.ReadColumn(ctx, 99, 1)
		require.EqualError(t, err, "no schema element at index 99")
		require.EqualError(t, cr.SkipColumnRows(ctx, 99, 1), "no schema element at index 99")
		_, _, _, err = cr.ReadColumn(ctx, 0, 1)
		require.ErrorContains(t, err, "is not a leaf column")
		require.ErrorContains(t, cr.SkipColumnRows(ctx, 0, 1), "is not a leaf column")
	})
}

func TestOpenColumnFile(t *testing.T) {
	path := writeSampleFile(t, 25)
	idPath := parquet.ColumnPath{"id"}
	testCases := map[string]struct {
		path   string
		opts   []parquet.ReaderOption
		errMsg string
	}{
		"valid":        {path: path},
		"missing-file": {path: filepath.Join(t.TempDir(), "missing.parquet"), errMsg: "no such file or directory"},
		"bad-option":   {path: path, opts: []parquet.ReaderOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
		"bad-batch":    {path: path, opts: []parquet.ReaderOption{parquet.WithBatchSize(0)}, errMsg: "WithBatchSize: value must be positive"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cr, err := parquet.OpenColumnFile(ctx, tc.path, tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, cr)
				return
			}
			require.NoError(t, err)
			values, _, _, err := cr.ReadColumn(ctx, leafIndex(t, cr.Schema(), idPath), 3)
			require.NoError(t, err)
			require.Equal(t, []any{int64(0), int64(1), int64(2)}, values)
			require.NoError(t, cr.Close())
		})
	}
}

// leafIndex returns the element index of the leaf column at path in sh, failing the test if there is none.
func leafIndex(t testing.TB, sh *parquet.SchemaHandler, path parquet.ColumnPath) int32 {
	t.Helper()
	index, err := sh.Lookup(path)
	require.NoError(t, err)
	return index
}

// leafAt returns the element index of the leaf at ordinal i in sh, or -1 if there is none.
func leafAt(sh *parquet.SchemaHandler, i int64) int32 {
	if leaves := sh.Leaves(); i >= 0 && i < int64(len(leaves)) {
		return leaves[i]
	}
	return -1
}
