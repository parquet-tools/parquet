package parquet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

const testRowSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=id, inname=ID, type=INT64"},{"Tag":"name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`

// testWriter is the method set Writer[T], CSVWriter, and JSONWriter share through baseWriter.
type testWriter interface {
	io.Closer
	CloseContext(ctx context.Context) error
	Flush(ctx context.Context) error
	SetDistinctCount(column parquet.ColumnPath, count int64) error
	SetKeyValueMetadata([]*format.KeyValue) error
	SetColumnKeyValueMetadata(int32, int32, []*format.KeyValue) error
	Footer() *parquet.WriterFooter
	Schema() *parquet.SchemaHandler
}

// readTestRows reads every row of data as testRow.
func readTestRows(t *testing.T, data []byte) []testRow {
	t.Helper()
	ctx := context.Background()
	r, err := parquet.NewReader[testRow](ctx, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	var rows []testRow
	for row, err := range r.Rows(ctx) {
		require.NoError(t, err)
		rows = append(rows, row)
	}
	return rows
}

// openWriter opens a Writer[T] over out.
func openWriter[T any](opts ...parquet.WriterOption) func(ctx context.Context, out io.Writer) (testWriter, error) {
	return func(ctx context.Context, out io.Writer) (testWriter, error) {
		w, err := parquet.NewWriter[T](ctx, out, opts...)
		if err != nil {
			return nil, err
		}
		return w, nil
	}
}

// writeAll writes rows through a Writer[T] over out and closes it.
func writeAll[T any](ctx context.Context, out io.Writer, rows []T, opts ...parquet.WriterOption) error {
	w, err := parquet.NewWriter[T](ctx, out, append([]parquet.WriterOption{parquet.WithNP(1)}, opts...)...)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := w.Write(ctx, row); err != nil {
			return err
		}
	}
	return w.Close()
}

func TestNewWriter(t *testing.T) {
	testCases := map[string]struct {
		open           func(ctx context.Context, out io.Writer) (testWriter, error)
		nilWriter      bool
		typedNilWriter bool
		errMsg         string
	}{
		"struct":                 {open: openWriter[testRow]()},
		"pointer-to-struct":      {open: openWriter[*testRow]()},
		"any-without-schema":     {open: openWriter[any]()},
		"any-with-schema":        {open: openWriter[any](parquet.WithSchema(testRowSchema))},
		"struct-with-schema":     {open: openWriter[testRow](parquet.WithSchema(testRowSchema))},
		"nil-option":             {open: openWriter[testRow](nil)},
		"int":                    {open: openWriter[int](), errMsg: "writer type int must be a struct, pointer to struct, or any"},
		"pointer-to-int":         {open: openWriter[*int](), errMsg: "writer type *int must be"},
		"slice-of-struct":        {open: openWriter[[]testRow](), errMsg: "must be a struct, pointer to struct, or any"},
		"map":                    {open: openWriter[map[string]any](), errMsg: "must be a struct, pointer to struct, or any"},
		"interface-with-methods": {open: openWriter[io.Reader](), errMsg: "must be a struct, pointer to struct, or any"},
		"bad-schema":             {open: openWriter[testRow](parquet.WithSchema("bad")), errMsg: "set schema from JSON"},
		"bad-option":             {open: openWriter[testRow](parquet.WithNP(0)), errMsg: "WithNP: value must be positive"},
		"nil-writer":             {open: openWriter[testRow](), nilWriter: true, errMsg: "writer is nil"},
		"typed-nil-writer":       {open: openWriter[testRow](), typedNilWriter: true, errMsg: "writer is nil"},
		"bad-flush-threshold":    {open: openWriter[testRow](parquet.WithFlushThreshold(0)), errMsg: "WithFlushThreshold: value must be positive"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var out io.Writer = &bytes.Buffer{}
			if tc.nilWriter {
				out = nil
			}
			if tc.typedNilWriter {
				var buf *bytes.Buffer
				out = buf
			}
			w, err := tc.open(context.Background(), out)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, w)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, w.Footer())
		})
	}
}

func TestWriterRoundTrip(t *testing.T) {
	want := []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}
	testCases := map[string]func(ctx context.Context, out io.Writer) error{
		"struct": func(ctx context.Context, out io.Writer) error {
			return writeAll(ctx, out, want)
		},
		"pointer-to-struct": func(ctx context.Context, out io.Writer) error {
			return writeAll(ctx, out, []*testRow{&want[0], &want[1]})
		},
		"struct-with-schema": func(ctx context.Context, out io.Writer) error {
			return writeAll(ctx, out, want, parquet.WithSchema(testRowSchema))
		},
		"any-struct-rows": func(ctx context.Context, out io.Writer) error {
			return writeAll(ctx, out, []any{want[0], &want[1]}, parquet.WithSchema(testRowSchema))
		},
		// Map rows are keyed by the schema's internal (Go) names, not the file's column names.
		"any-map-rows": func(ctx context.Context, out io.Writer) error {
			rows := []any{
				map[string]any{"ID": int64(1), "Name": "a"},
				map[string]any{"ID": int64(2), "Name": "b"},
			}
			return writeAll(ctx, out, rows, parquet.WithSchema(testRowSchema))
		},
		"any-set-schema-from-json": func(ctx context.Context, out io.Writer) error {
			w, err := parquet.NewWriter[any](ctx, out)
			if err != nil {
				return err
			}
			if err := w.SetSchemaFromJSON(testRowSchema); err != nil {
				return err
			}
			for _, row := range want {
				if err := w.Write(ctx, row); err != nil {
					return err
				}
			}
			return w.Close()
		},
	}

	for name, write := range testCases {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			require.NoError(t, write(context.Background(), &out))
			require.Equal(t, want, readTestRows(t, out.Bytes()))
		})
	}
}

func TestWriterDeltaBinaryPackedRoundTrip(t *testing.T) {
	type deltaRow struct {
		I32 int32 `parquet:"name=i32, type=INT32, encoding=DELTA_BINARY_PACKED"`
		I64 int64 `parquet:"name=i64, type=INT64, encoding=DELTA_BINARY_PACKED"`
	}
	want := []deltaRow{
		{1700000000, 1700000000000},
		{1700000060, math.MaxInt64},
		{math.MaxInt32, 0},
		{math.MinInt32, math.MinInt64},
		{-1, math.MaxInt64},
		{2147483646, -1},
	}
	var out bytes.Buffer
	require.NoError(t, writeAll(context.Background(), &out, want, parquet.WithDataPageVersion(2)))

	ctx := context.Background()
	r, err := parquet.NewReader[deltaRow](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	got := make([]deltaRow, len(want))
	n, err := r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, want, got[:n])
}

func TestWriterWrite(t *testing.T) {
	ctx := context.Background()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	var nilCtx context.Context

	testCases := map[string]struct {
		write  func(t *testing.T) error
		errMsg string
		errIs  error
	}{
		"nil-pointer-row": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[*testRow](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				return w.Write(ctx, nil)
			},
			errMsg: "cannot write nil row",
		},
		"nil-any-row": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[any](ctx, &bytes.Buffer{}, parquet.WithSchema(testRowSchema))
				require.NoError(t, err)
				return w.Write(ctx, nil)
			},
			errMsg: "cannot write nil row",
		},
		"any-without-schema": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[any](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				return w.Write(ctx, testRow{})
			},
			errMsg: "schema handler not initialized",
		},
		"nil-context": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				return w.Write(nilCtx, testRow{})
			},
			errMsg: "context is nil",
		},
		"canceled-context": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				return w.Write(canceled, testRow{})
			},
			errIs: context.Canceled,
		},
		"after-close": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				require.NoError(t, w.Close())
				return w.Write(ctx, testRow{})
			},
			errMsg: "writer stopped",
		},
		"set-bad-schema": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[any](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				return w.SetSchemaFromJSON("bad")
			},
			errMsg: "parse JSON schema",
		},
		"set-schema-after-rows": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				require.NoError(t, w.Write(ctx, testRow{ID: 1}))
				return w.SetSchemaFromJSON(testRowSchema)
			},
			errMsg: "cannot change the schema after rows were written",
		},
		"close-without-schema": {
			write: func(t *testing.T) error {
				w, err := parquet.NewWriter[any](ctx, &bytes.Buffer{})
				require.NoError(t, err)
				return w.Close()
			},
			errMsg: "writer schema is not initialized",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := tc.write(t)
			if tc.errIs != nil {
				require.ErrorIs(t, err, tc.errIs)
				return
			}
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

func TestBaseWriter(t *testing.T) {
	// Each case opens a writer over out and returns it with a function that writes row i.
	testCases := map[string]func(ctx context.Context, out io.Writer, opts ...parquet.WriterOption) (testWriter, func(i int64) error, error){
		"writer": func(ctx context.Context, out io.Writer, opts ...parquet.WriterOption) (testWriter, func(i int64) error, error) {
			w, err := parquet.NewWriter[testRow](ctx, out, opts...)
			if err != nil {
				return nil, nil, err
			}
			return w, func(i int64) error { return w.Write(ctx, testRow{ID: i, Name: "n"}) }, nil
		},
		"csv-writer": func(ctx context.Context, out io.Writer, opts ...parquet.WriterOption) (testWriter, func(i int64) error, error) {
			w, err := parquet.NewCSVWriter(ctx, testRowCSVMetadata, out, opts...)
			if err != nil {
				return nil, nil, err
			}
			return w, func(i int64) error { return w.Write(ctx, []any{i, "n"}) }, nil
		},
		"json-writer": func(ctx context.Context, out io.Writer, opts ...parquet.WriterOption) (testWriter, func(i int64) error, error) {
			w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, out, opts...)
			if err != nil {
				return nil, nil, err
			}
			return w, func(i int64) error {
				return w.Write(ctx, `{"id":`+strconv.FormatInt(i, 10)+`,"name":"n"}`)
			}, nil
		},
	}

	for name, open := range testCases {
		t.Run(name+"/column-metadata", func(t *testing.T) {
			ctx := t.Context()
			var out bytes.Buffer
			w, writeRow, err := open(ctx, &out)
			require.NoError(t, err)
			require.NoError(t, w.SetKeyValueMetadata([]*format.KeyValue{{Key: "file"}}))
			require.NoError(t, writeRow(1))
			require.ErrorIs(t, w.SetColumnKeyValueMetadata(0, 0, nil), parquet.ErrInvalidOption)
			require.NoError(t, w.Flush(ctx))
			require.NoError(t, writeRow(2))
			require.NoError(t, w.Flush(ctx))
			for _, idx := range [][2]int32{{-1, 0}, {2, 0}, {0, -1}, {0, 2}} {
				require.ErrorIs(t, w.SetColumnKeyValueMetadata(idx[0], idx[1], nil), parquet.ErrInvalidOption)
			}
			value := "kg"
			entries := []*format.KeyValue{{Key: "unit", Value: &value}}
			require.NoError(t, w.SetColumnKeyValueMetadata(0, 1, entries))
			require.NoError(t, w.SetColumnKeyValueMetadata(1, 1, entries))
			require.NoError(t, w.SetColumnKeyValueMetadata(1, 1, []*format.KeyValue{{Key: "second"}}))
			require.NoError(t, w.SetColumnKeyValueMetadata(0, 0, entries))
			require.NoError(t, w.SetColumnKeyValueMetadata(0, 0, nil))
			value = "changed"
			entries[0].Key = "changed"
			*w.Footer().RowGroups[0].Columns[1].MetaData.KeyValueMetadata[0].Value = "changed"
			require.ErrorIs(t, w.SetColumnKeyValueMetadata(0, 1, []*format.KeyValue{nil}), parquet.ErrInvalidOption)
			require.NoError(t, w.Close())
			require.ErrorIs(t, w.SetColumnKeyValueMetadata(0, 1, nil), parquet.ErrWriterClosed)
			r, err := parquet.NewColumnReader(ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			f := r.Footer()
			require.Equal(t, []*format.KeyValue{{Key: "file"}}, f.KeyValueMetadata)
			require.Empty(t, f.RowGroups[0].Columns[0].MetaData.KeyValueMetadata)
			require.Empty(t, f.RowGroups[1].Columns[0].MetaData.KeyValueMetadata)
			kg := "kg"
			require.Equal(t, []*format.KeyValue{{Key: "unit", Value: &kg}}, f.RowGroups[0].Columns[1].MetaData.KeyValueMetadata)
			require.Equal(t, []*format.KeyValue{{Key: "second"}}, f.RowGroups[1].Columns[1].MetaData.KeyValueMetadata)
		})
		t.Run(name+"/created-by", func(t *testing.T) {
			ctx := t.Context()
			for _, tc := range []struct {
				name string
				opts []parquet.WriterOption
				want string
			}{
				{"default", nil, "github.com/parquet-tools/parquet"},
				{"custom", []parquet.WriterOption{parquet.WithCreatedBy("app version 1.2.3 (build abc123)")}, "app version 1.2.3 (build abc123)"},
				{"last option", []parquet.WriterOption{parquet.WithCreatedBy("first"), parquet.WithCreatedBy("分析")}, "分析"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var out bytes.Buffer
					w, writeRow, err := open(ctx, &out, tc.opts...)
					require.NoError(t, err)
					_, exposed := reflect.TypeOf(w.Footer()).Elem().FieldByName("CreatedBy")
					require.False(t, exposed)
					value := "original"
					entries := []*format.KeyValue{{Key: "example", Value: &value}}
					require.NoError(t, w.SetKeyValueMetadata(entries))
					entries[0].Key = "changed"
					value = "changed"
					*w.Footer().KeyValueMetadata[0].Value = "changed"
					require.ErrorIs(t, w.SetKeyValueMetadata([]*format.KeyValue{nil}), parquet.ErrInvalidOption)
					require.Equal(t, "original", w.Footer().KeyValueMetadata[0].GetValue())
					require.NoError(t, writeRow(1))
					require.NoError(t, w.Close())
					r, err := parquet.NewColumnReader(ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
					require.NoError(t, err)
					defer func() { require.NoError(t, r.Close()) }()
					require.Equal(t, tc.want, r.Footer().GetCreatedBy())
					require.Len(t, r.Footer().KeyValueMetadata, 1)
					require.Equal(t, "example", r.Footer().KeyValueMetadata[0].Key)
					require.Equal(t, "original", r.Footer().KeyValueMetadata[0].GetValue())
					require.ErrorIs(t, w.SetKeyValueMetadata(nil), parquet.ErrWriterClosed)
				})
			}
			for _, invalid := range []string{"", "  ", "\xff"} {
				var out bytes.Buffer
				_, _, err := open(ctx, &out, parquet.WithCreatedBy(invalid))
				require.ErrorIs(t, err, parquet.ErrInvalidOption)
				require.Zero(t, out.Len())
			}
		})

		t.Run(name+"/auto-flush-recovery", func(t *testing.T) {
			ctx := t.Context()
			var out bytes.Buffer
			w, writeRow, err := open(ctx, &out, parquet.WithNP(1), parquet.WithFlushThreshold(1))
			require.NoError(t, err)
			require.NoError(t, w.SetDistinctCount(parquet.ColumnPath{"id"}, 2))

			err = writeRow(7)
			require.ErrorIs(t, err, parquet.ErrInvalidOption)
			require.ErrorContains(t, err, "exceeds non-null value count 1")
			var rejected *parquet.RowError
			require.False(t, errors.As(err, &rejected))
			require.NotErrorIs(t, err, parquet.ErrIncompleteFile)

			require.NoError(t, w.SetDistinctCount(parquet.ColumnPath{"id"}, 1))
			require.NoError(t, w.Flush(ctx))
			require.NoError(t, w.Close())
			require.Equal(t, []testRow{{ID: 7, Name: "n"}}, readTestRows(t, out.Bytes()))
		})

		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			w, writeRow, err := open(ctx, &out, parquet.WithNP(1))
			require.NoError(t, err)
			require.NotNil(t, w.Footer())
			require.Equal(t, int64(2), w.Schema().GetColumnNum())

			require.NoError(t, w.SetKeyValueMetadata([]*format.KeyValue{{Key: "first"}}))
			require.NoError(t, w.SetKeyValueMetadata([]*format.KeyValue{{Key: "second"}}))
			require.Len(t, w.Footer().KeyValueMetadata, 1)
			require.Equal(t, "second", w.Footer().KeyValueMetadata[0].Key)
			require.NoError(t, w.SetKeyValueMetadata(nil))
			require.Nil(t, w.Footer().KeyValueMetadata)
			w.Schema().Infos[1].ExName = "changed"
			w.Footer().Schema[1].Type = nil
			require.NotNil(t, w.Schema().SchemaElements[1].Type)
			require.Equal(t, "id", w.Schema().Infos[1].ExName)

			// Flush cuts a row group at each call.
			require.NoError(t, writeRow(1))
			require.NoError(t, w.SetDistinctCount(parquet.ColumnPath{"id"}, 1))
			var nilCtx context.Context
			require.ErrorContains(t, w.Flush(nilCtx), "context is nil")
			require.NoError(t, w.Flush(ctx))
			require.Len(t, w.Footer().RowGroups, 1)
			stats := w.Footer().RowGroups[0].Columns[0].MetaData.Statistics
			require.NotNil(t, stats.DistinctCount)
			require.Equal(t, int64(1), stats.GetDistinctCount())
			*stats.DistinctCount = 9
			stats.MinValue[0] = 99
			require.Equal(t, int64(1), w.Footer().RowGroups[0].Columns[0].MetaData.Statistics.GetDistinctCount())
			require.NotEqual(t, byte(99), w.Footer().RowGroups[0].Columns[0].MetaData.Statistics.MinValue[0])
			require.NoError(t, writeRow(2))

			// A canceled context still finishes the footer, then reports the cancellation.
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			require.ErrorIs(t, w.CloseContext(canceled), context.Canceled)
			require.Len(t, w.Footer().RowGroups, 2)
			require.Equal(t, []testRow{{ID: 1, Name: "n"}, {ID: 2, Name: "n"}}, readTestRows(t, out.Bytes()))

			// Close is idempotent once the footer is written.
			require.NoError(t, w.Close())
			require.NoError(t, w.CloseContext(ctx))
			require.Error(t, writeRow(3))
		})
	}
}

// readTestFile reads every row of the Parquet file at path as testRow.
func readTestFile(t *testing.T, path string) []testRow {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return readTestRows(t, data)
}

func TestCreateFile(t *testing.T) {
	want := []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}
	var nilCtx context.Context
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	testCases := map[string]struct {
		ctx    context.Context
		dir    string // parent directory; empty means a fresh temporary directory
		opts   []parquet.WriterOption
		errMsg string
	}{
		"valid":       {ctx: context.Background()},
		"missing-dir": {ctx: context.Background(), dir: filepath.Join(t.TempDir(), "missing"), errMsg: "create file"},
		"nil-context": {ctx: nilCtx, errMsg: "context is nil"},
		"canceled":    {ctx: canceled, errMsg: "context canceled"},
		"bad-option":  {ctx: context.Background(), opts: []parquet.WriterOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := tc.dir
			if dir == "" {
				dir = t.TempDir()
			}
			path := filepath.Join(dir, "rows.parquet")
			w, err := parquet.CreateFile[testRow](tc.ctx, path, tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, w)
				return
			}
			require.NoError(t, err)
			for _, row := range want {
				require.NoError(t, w.Write(context.Background(), row))
			}
			require.NoError(t, w.Close())
			require.NoError(t, w.Close())
			require.Equal(t, want, readTestFile(t, path))
		})
	}

	t.Run("rejected-type-leaves-file-alone", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "rows.parquet")
		require.NoError(t, os.WriteFile(path, []byte("keep"), 0o600))
		_, err := parquet.CreateFile[int](context.Background(), path)
		require.EqualError(t, err, "writer type int must be a struct, pointer to struct, or any")
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "keep", string(got))
	})

	// A close rejected before finalization keeps the file open, so the writer can still be fixed and closed.
	t.Run("retry-after-missing-schema", func(t *testing.T) {
		ctx := context.Background()
		path := filepath.Join(t.TempDir(), "rows.parquet")
		w, err := parquet.CreateFile[any](ctx, path)
		require.NoError(t, err)
		require.ErrorContains(t, w.Close(), "schema")
		require.NoError(t, w.SetSchemaFromJSON(testRowSchema))
		for _, row := range want {
			require.NoError(t, w.Write(ctx, row))
		}
		require.NoError(t, w.Close())
		require.Equal(t, want, readTestFile(t, path))
	})

	t.Run("canceled-close-still-closes-file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "rows.parquet")
		w, err := parquet.CreateFile[testRow](context.Background(), path)
		require.NoError(t, err)
		require.NoError(t, w.Write(context.Background(), want[0]))
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, w.CloseContext(canceled), context.Canceled)
		require.Equal(t, want[:1], readTestFile(t, path))
	})
}

func TestDeferredSchemaWriterFlush(t *testing.T) {
	var out bytes.Buffer
	w, err := parquet.NewWriter[any](t.Context(), &out)
	require.NoError(t, err)
	require.ErrorIs(t, w.Flush(t.Context()), parquet.ErrSchemaMismatch)
	require.NoError(t, w.SetSchemaFromJSON(testRowJSONSchema))
	require.NoError(t, w.Close())
	require.ErrorIs(t, w.Flush(t.Context()), parquet.ErrWriterClosed)
}

func TestWriterCollectionAnnotations(t *testing.T) {
	type row struct {
		Values []int32          `parquet:"name=values, type=LIST, valuetype=INT32"`
		Labels map[string]int32 `parquet:"name=labels, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	}
	var buf bytes.Buffer
	want := row{Values: []int32{1}, Labels: map[string]int32{"one": 1}}
	require.NoError(t, writeAll(t.Context(), &buf, []row{want}))
	r, err := parquet.NewReader[row](t.Context(), bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	fields := r.Footer().Schema
	list, labels := fields[1], fields[4]
	require.Equal(t, format.ConvertedType_LIST, list.GetConvertedType())
	require.Equal(t, format.ConvertedType_MAP, labels.GetConvertedType())
	require.NotNil(t, list.GetLogicalType().GetLIST())
	require.NotNil(t, labels.GetLogicalType().GetMAP())

	var got []row
	for value, err := range r.Rows(t.Context()) {
		require.NoError(t, err)
		got = append(got, value)
	}
	require.Equal(t, []row{want}, got)
}

func TestWriterOwnsSchema(t *testing.T) {
	type row struct {
		X int32 `parquet:"name=x,type=INT32,encoding=RLE_DICTIONARY,compression=GZIP:1"`
	}
	for _, input := range []string{"raw", "handler", "struct"} {
		t.Run(input, func(t *testing.T) {
			ctx := t.Context()
			sh, err := parquet.NewSchemaHandlerFromStruct(new(row))
			require.NoError(t, err)
			sh.SchemaElements[1].LogicalType = &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: true}}
			opts := []parquet.WriterOption{parquet.WithNP(1), parquet.WithPageSize(16)}
			switch input {
			case "raw":
				sh.SchemaElements[1].Name = "x"
				opts = append(opts, parquet.WithSchema(sh.SchemaElements))
			case "handler":
				opts = append(opts, parquet.WithSchema(sh))
			}
			var buf bytes.Buffer
			w, err := parquet.NewWriter[row](ctx, &buf, opts...)
			require.NoError(t, err)
			*sh.SchemaElements[1].Type = format.Type_INT64
			sh.SchemaElements[1].LogicalType.INTEGER.BitWidth = 64
			if input != "struct" {
				require.Equal(t, int8(32), w.Schema().SchemaElements[1].LogicalType.INTEGER.BitWidth)
			}
			if input == "handler" {
				*sh.Infos[1].CompressionLevel = 9
				*sh.Infos[1].CompressionCodec = format.CompressionCodec_SNAPPY
				require.Equal(t, 1, *w.Schema().Infos[1].CompressionLevel)
				require.Equal(t, format.CompressionCodec_GZIP, *w.Schema().Infos[1].CompressionCodec)
				require.Equal(t, format.Encoding_RLE_DICTIONARY, w.Schema().Infos[1].Encoding)
			}
			for _, n := range []int32{1, 2, 3} {
				require.NoError(t, w.Write(ctx, row{n}))
				footer := w.Footer()
				*footer.Schema[1].Type = format.Type_INT64
				schema := w.Schema()
				schema.SchemaElements[1].Type = nil
				schema.SchemaElements[1].LogicalType = &format.LogicalType{STRING: format.NewStringType()}
				footer.Schema[0].NumChildren = nil
				schema.Infos[1].ExName = "changed"
				clear(schema.MapIndex)
				clear(schema.PathMap.Children)
				schema.ValueColumns[0] = "changed"
				require.Equal(t, format.Type_INT32, w.Footer().Schema[1].GetType())
				require.NotEmpty(t, w.Schema().MapIndex)
				require.NotEmpty(t, w.Schema().PathMap.Children)
				require.NotEqual(t, "changed", w.Schema().ValueColumns[0])
				if n == 2 {
					require.NoError(t, w.Flush(ctx))
				}
			}
			require.NoError(t, w.Close())
			r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			require.Len(t, r.Footer().RowGroups, 2)
			got := make([]row, 3)
			_, err = r.Read(ctx, got)
			require.NoError(t, err)
			require.Equal(t, []row{{1}, {2}, {3}}, got)
		})
	}
}

func TestWriterSchemaReplacementOwnership(t *testing.T) {
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[any](ctx, &buf)
	require.NoError(t, err)
	require.Nil(t, w.Schema())
	require.NoError(t, w.SetSchemaFromJSON(testRowSchema))
	before := w.Schema()
	require.Error(t, w.SetSchemaFromJSON("bad"))
	require.Equal(t, before, w.Schema())
	require.NoError(t, w.SetSchemaFromJSON(testRowSchema))
	require.NoError(t, w.Write(ctx, testRow{ID: 7, Name: "n"}))
	require.Error(t, w.SetSchemaFromJSON(testRowSchema))
	require.NoError(t, w.Close())
	require.Equal(t, []testRow{{ID: 7, Name: "n"}}, readTestRows(t, buf.Bytes()))
}

func BenchmarkWriterSnapshots(b *testing.B) {
	ctx := b.Context()
	w, err := parquet.NewWriter[testRow](ctx, io.Discard)
	require.NoError(b, err)
	for i := range 10 {
		require.NoError(b, w.Write(ctx, testRow{ID: int64(i), Name: "n"}))
		require.NoError(b, w.Flush(ctx))
	}
	b.Run("schema", func(b *testing.B) {
		for b.Loop() {
			w.Schema()
		}
	})
	b.Run("footer", func(b *testing.B) {
		for b.Loop() {
			w.Footer()
		}
	})
	require.NoError(b, w.Close())
}

// panicOnTailMagic panics while the trailing magic is written, after everything else reached buf.
type panicOnTailMagic struct {
	buf      bytes.Buffer
	panicked bool
}

func (w *panicOnTailMagic) Write(p []byte) (int, error) {
	if !w.panicked && w.buf.Len() > 0 && string(p) == "PAR1" {
		w.panicked = true
		panic("destination panicked")
	}
	return w.buf.Write(p)
}

func TestCloseAfterRecoveredPanic(t *testing.T) {
	dst := &panicOnTailMagic{}
	w, err := parquet.NewWriter[testRow](t.Context(), dst)
	require.NoError(t, err)
	require.NoError(t, w.Write(t.Context(), testRow{ID: 1, Name: "a"}))
	require.PanicsWithValue(t, "destination panicked", func() { _ = w.Close() })

	// A caller that recovers and closes again must learn the file is incomplete before publishing dst.
	require.ErrorIs(t, w.Close(), parquet.ErrIncompleteFile)
	_, err = parquet.NewReader[testRow](t.Context(), bytes.NewReader(dst.buf.Bytes()), int64(dst.buf.Len()))
	require.Error(t, err)
}

func TestWriterPointerAndInterfaceLevels(t *testing.T) {
	// A value raises an OPTIONAL level once, so pointer elements, pointer chains and map rows read back.
	ctx := context.Background()
	t.Run("struct", func(t *testing.T) {
		type elem struct {
			A int32 `parquet:"name=a, type=INT32"`
		}
		type row struct {
			V []*int32  `parquet:"name=v, type=INT32, repetitiontype=REPEATED"`
			S []*string `parquet:"name=s, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REPEATED"`
			E []*elem   `parquet:"name=e, repetitiontype=REPEATED"`
			P **int32   `parquet:"name=p, type=INT32, repetitiontype=OPTIONAL"`
		}
		one, two, a := int32(1), int32(2), "a"
		onePtr, nilPtr := &one, (*int32)(nil)
		first := row{V: []*int32{&one, &two}, S: []*string{&a}, E: []*elem{{A: 1}, {A: 2}}, P: &onePtr}
		var out bytes.Buffer
		require.NoError(t, writeAll(ctx, &out, []row{first, {P: &nilPtr}}))
		r, err := parquet.NewReader[row](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		var got []row
		for v, err := range r.Rows(ctx) {
			require.NoError(t, err)
			got = append(got, v)
		}
		require.Equal(t, []row{first, {}}, got)
	})
	t.Run("map-rows", func(t *testing.T) {
		jsonSchema := `{"Tag":"name=root","Fields":[
			{"Tag":"name=r, type=INT32, repetitiontype=REPEATED"},
			{"Tag":"name=l, type=LIST, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=element, type=INT32, repetitiontype=OPTIONAL"}]},
			{"Tag":"name=m, type=MAP, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT32, repetitiontype=OPTIONAL"}]},
			{"Tag":"name=g, repetitiontype=REPEATED","Fields":[{"Tag":"name=a, type=INT32, repetitiontype=OPTIONAL"}]}]}`
		rows := []any{map[string]any{
			"R": []any{int32(1), int32(2)}, "L": []any{int32(3), nil}, "M": map[string]any{"a": int32(4)},
			"G": []any{map[string]any{}, map[string]any{"A": int32(5)}},
		}}
		var out bytes.Buffer
		require.NoError(t, writeAll(ctx, &out, rows, parquet.WithSchema(jsonSchema)))
		r, err := parquet.NewReader[any](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		var got []any
		for v, err := range r.Rows(ctx) {
			require.NoError(t, err)
			got = append(got, v)
		}
		data, err := json.Marshal(got)
		require.NoError(t, err)
		require.JSONEq(t, `[{"r":[1,2],"l":[3,null],"m":{"a":4},"g":[{"a":null},{"a":5}]}]`, string(data))
	})
}
