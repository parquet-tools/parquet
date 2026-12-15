package parquet_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
)

const testRowJSONSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`

func TestNewJSONWriter(t *testing.T) {
	testCases := map[string]struct {
		schema         string
		opts           []parquet.WriterOption
		nilWriter      bool
		typedNilWriter bool
		errMsg         string
	}{
		"valid":      {schema: testRowJSONSchema},
		"nil-option": {schema: testRowJSONSchema, opts: []parquet.WriterOption{nil}},
		"bad-schema": {schema: "bad", errMsg: "create schema from JSON"},
		"bad-option": {schema: testRowJSONSchema, opts: []parquet.WriterOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
		"nil-writer": {schema: testRowJSONSchema, nilWriter: true, errMsg: "writer is nil"},
		"typed-nil":  {schema: testRowJSONSchema, typedNilWriter: true, errMsg: "writer is nil"},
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
			w, err := parquet.NewJSONWriter(context.Background(), tc.schema, out, tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, w)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, w.Schema())
		})
	}
}

func TestJSONWriterWrite(t *testing.T) {
	// Conversion failures are reported by Write.
	testCases := map[string]struct {
		rows   []any
		want   []testRow
		errMsg string
	}{
		"string-rows":    {rows: []any{`{"id":1,"name":"a"}`, `{"id":2,"name":"b"}`}, want: []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}},
		"byte-rows":      {rows: []any{[]byte(`{"id":1,"name":"a"}`)}, want: []testRow{{ID: 1, Name: "a"}}},
		"nil-row":        {rows: []any{nil}, errMsg: "cannot write nil row"},
		"malformed-json": {rows: []any{`{"id":`}, errMsg: "decode JSON row: unexpected EOF"},
		"wrong-type":     {rows: []any{`{"id":"one","name":"a"}`}, errMsg: `INT64 column takes a JSON number, got string "one"`},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out, parquet.WithNP(1))
			require.NoError(t, err)
			var errs []error
			for _, row := range tc.rows {
				errs = append(errs, w.Write(ctx, row))
			}
			errs = append(errs, w.Close())
			err = errors.Join(errs...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, readTestRows(t, out.Bytes()))
		})
	}
}

func TestCreateJSONFile(t *testing.T) {
	var nilCtx context.Context
	testCases := map[string]struct {
		ctx    context.Context
		dir    string
		schema string
		errMsg string
	}{
		"valid":       {ctx: context.Background(), schema: testRowJSONSchema},
		"bad-schema":  {ctx: context.Background(), schema: "bad", errMsg: "create schema from JSON"},
		"missing-dir": {ctx: context.Background(), dir: filepath.Join(t.TempDir(), "missing"), schema: testRowJSONSchema, errMsg: "create file"},
		"nil-context": {ctx: nilCtx, schema: testRowJSONSchema, errMsg: "context is nil"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := tc.dir
			if dir == "" {
				dir = t.TempDir()
			}
			path := filepath.Join(dir, "rows.parquet")
			w, err := parquet.CreateJSONFile(tc.ctx, path, tc.schema)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, w)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Write(context.Background(), `{"id": 1, "name": "a"}`))
			require.NoError(t, w.Close())
			require.Equal(t, []testRow{{ID: 1, Name: "a"}}, readTestFile(t, path))
		})
	}
}

func TestJSONWriterRejectsRowAndContinues(t *testing.T) {
	ctx := context.Background()
	var out bytes.Buffer
	w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, `{"id":1,"name":"first"}`))
	var rejected *parquet.RowError
	require.ErrorAs(t, w.Write(ctx, `{"id":"invalid","name":"rejected"}`), &rejected)
	require.Equal(t, int64(1), rejected.Row)
	require.Same(t, rejected.Err, errors.Unwrap(rejected))
	require.NoError(t, w.Write(ctx, `{"id":2,"name":"last"}`))
	require.NoError(t, w.Close())
	require.Equal(t, []testRow{{ID: 1, Name: "first"}, {ID: 2, Name: "last"}}, readTestRows(t, out.Bytes()))
}
