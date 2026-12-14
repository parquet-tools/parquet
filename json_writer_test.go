package parquet_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/source/buffer"
)

const testRowJSONSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`

func TestNewJSONWriter(t *testing.T) {
	testCases := map[string]struct {
		schema string
		opts   []parquet.WriterOption
		errMsg string
	}{
		"valid":      {schema: testRowJSONSchema},
		"nil-option": {schema: testRowJSONSchema, opts: []parquet.WriterOption{nil}},
		"bad-schema": {schema: "bad", errMsg: "create schema from JSON"},
		"bad-option": {schema: testRowJSONSchema, opts: []parquet.WriterOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fromFile, err := parquet.NewJSONWriter(ctx, tc.schema, buffer.NewBufferWriter(), tc.opts...)
			fromWriter, err2 := parquet.NewJSONWriterFromWriter(ctx, tc.schema, &bytes.Buffer{}, tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.ErrorContains(t, err2, tc.errMsg)
				require.Nil(t, fromFile)
				require.Nil(t, fromWriter)
				return
			}
			require.NoError(t, err)
			require.NoError(t, err2)
			require.NotNil(t, fromFile.Schema())
			require.NotNil(t, fromWriter.Schema())
		})
	}
}

func TestJSONWriterWrite(t *testing.T) {
	// JSON rows are decoded when the row group is flushed, so a bad row can fail Write or Close.
	testCases := map[string]struct {
		rows   []any
		want   []testRow
		errMsg string
	}{
		"string-rows":    {rows: []any{`{"id":1,"name":"a"}`, `{"id":2,"name":"b"}`}, want: []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}},
		"byte-rows":      {rows: []any{[]byte(`{"id":1,"name":"a"}`)}, want: []testRow{{ID: 1, Name: "a"}}},
		"nil-row":        {rows: []any{nil}, errMsg: "cannot write nil row"},
		"malformed-json": {rows: []any{`{"id":`}, errMsg: "decode JSON row 0: unexpected EOF"},
		"wrong-type":     {rows: []any{`{"id":"one","name":"a"}`}, errMsg: `INT64 column takes a JSON number, got string "one"`},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			w, err := parquet.NewJSONWriterFromWriter(ctx, testRowJSONSchema, &out, parquet.WithNP(1))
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
