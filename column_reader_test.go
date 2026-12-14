package parquet_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/source"
	"github.com/parquet-tools/parquet/source/buffer"
)

func TestNewColumnReader(t *testing.T) {
	data := writeSampleStudents(t, 25)
	testCases := map[string]struct {
		file   source.ParquetFileReader
		opts   []parquet.ReaderOption
		errMsg string
	}{
		"valid":          {file: buffer.NewBufferReaderFromBytesNoAlloc(data)},
		"nil-option":     {file: buffer.NewBufferReaderFromBytesNoAlloc(data), opts: []parquet.ReaderOption{nil}},
		"nil-file":       {file: nil, errMsg: "PFile is nil"},
		"bad-batch-size": {file: buffer.NewBufferReaderFromBytesNoAlloc(data), opts: []parquet.ReaderOption{parquet.WithBatchSize(0)}, errMsg: "WithBatchSize: value must be positive, got 0"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cr, err := parquet.NewColumnReader(context.Background(), tc.file, tc.opts...)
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
	idPath := parquet.PathToStr([]string{"parquet_go_root", "id"})
	testCases := map[string]struct {
		skip func(ctx context.Context, cr *parquet.ColumnReader, num int64) error
		read func(ctx context.Context, cr *parquet.ColumnReader, num int64) ([]any, []int32, []int32, error)
	}{
		"by-path": {
			skip: func(ctx context.Context, cr *parquet.ColumnReader, num int64) error {
				return cr.SkipRowsByPath(ctx, idPath, num)
			},
			read: func(ctx context.Context, cr *parquet.ColumnReader, num int64) ([]any, []int32, []int32, error) {
				return cr.ReadColumnByPath(ctx, idPath, num)
			},
		},
		"by-index": {
			skip: func(ctx context.Context, cr *parquet.ColumnReader, num int64) error {
				return cr.SkipRowsByIndex(ctx, 0, num)
			},
			read: func(ctx context.Context, cr *parquet.ColumnReader, num int64) ([]any, []int32, []int32, error) {
				return cr.ReadColumnByIndex(ctx, 0, num)
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cr, err := parquet.NewColumnReader(ctx, buffer.NewBufferReaderFromBytesNoAlloc(data), parquet.WithNP(2))
			require.NoError(t, err)
			defer func() { require.NoError(t, cr.Close()) }()

			require.NoError(t, tc.skip(ctx, cr, 3))
			vals, rls, dls, err := tc.read(ctx, cr, 4)
			require.NoError(t, err)
			require.Equal(t, []any{int64(3), int64(4), int64(5), int64(6)}, vals)
			require.Equal(t, []int32{0, 0, 0, 0}, rls)
			require.Equal(t, []int32{0, 0, 0, 0}, dls)

			require.NoError(t, tc.skip(ctx, cr, 2))
			vals, _, _, err = tc.read(ctx, cr, 2)
			require.NoError(t, err)
			require.Equal(t, []any{int64(9), int64(10)}, vals)

			// Reset restarts the column at row zero.
			require.NoError(t, cr.Reset(ctx))
			vals, _, _, err = tc.read(ctx, cr, 1)
			require.NoError(t, err)
			require.Equal(t, []any{int64(0)}, vals)
		})
	}

	t.Run("after-close", func(t *testing.T) {
		ctx := context.Background()
		ops := map[string]func(cr *parquet.ColumnReader) error{
			"read-by-path": func(cr *parquet.ColumnReader) error {
				_, _, _, err := cr.ReadColumnByPath(ctx, idPath, 1)
				return err
			},
			"read-by-index": func(cr *parquet.ColumnReader) error {
				_, _, _, err := cr.ReadColumnByIndex(ctx, 0, 1)
				return err
			},
			"skip-by-path":  func(cr *parquet.ColumnReader) error { return cr.SkipRowsByPath(ctx, idPath, 1) },
			"skip-by-index": func(cr *parquet.ColumnReader) error { return cr.SkipRowsByIndex(ctx, 0, 1) },
			"reset":         func(cr *parquet.ColumnReader) error { return cr.Reset(ctx) },
		}
		for name, op := range ops {
			t.Run(name, func(t *testing.T) {
				cr, err := parquet.NewColumnReader(ctx, buffer.NewBufferReaderFromBytesNoAlloc(data))
				require.NoError(t, err)
				require.NoError(t, op(cr))
				require.NoError(t, cr.Close())
				require.EqualError(t, op(cr), "reader closed")
			})
		}
	})

	t.Run("unknown-column", func(t *testing.T) {
		ctx := context.Background()
		cr, err := parquet.NewColumnReader(ctx, buffer.NewBufferReaderFromBytesNoAlloc(data))
		require.NoError(t, err)
		defer func() { require.NoError(t, cr.Close()) }()

		missing := parquet.PathToStr([]string{"parquet_go_root", "missing"})
		_, _, _, err = cr.ReadColumnByPath(ctx, missing, 1)
		require.Error(t, err)
		require.Error(t, cr.SkipRowsByPath(ctx, missing, 1))
		_, _, _, err = cr.ReadColumnByIndex(ctx, 99, 1)
		require.Error(t, err)
		require.Error(t, cr.SkipRowsByIndex(ctx, 99, 1))
	})
}

func TestOpenColumnFile(t *testing.T) {
	path := writeSampleFile(t, 25)
	idPath := parquet.PathToStr([]string{"parquet_go_root", "id"})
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
			values, _, _, err := cr.ReadColumnByPath(ctx, idPath, 3)
			require.NoError(t, err)
			require.Equal(t, []any{int64(0), int64(1), int64(2)}, values)
			require.NoError(t, cr.Close())
		})
	}
}
