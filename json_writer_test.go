package parquet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"strings"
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

func TestJSONWriterListElementNames(t *testing.T) {
	// The footer takes the spec's names whatever the schema calls the element, and both a struct
	// and the JSON schema read it back.
	type listRow struct {
		Tags []int32 `parquet:"name=tags, type=LIST, valuetype=INT32"`
	}
	for _, element := range []string{"element", "item", "array_element"} {
		t.Run(element, func(t *testing.T) {
			ctx := context.Background()
			jsonSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=` + element + `, type=INT32"}]}]}`
			var out bytes.Buffer
			w, err := parquet.NewJSONWriter(ctx, jsonSchema, &out)
			require.NoError(t, err)
			require.NoError(t, w.Write(ctx, `{"tags":[1,2]}`))
			require.NoError(t, w.Write(ctx, `{"tags":[]}`))
			require.NoError(t, w.Close())

			r, err := parquet.NewReader[listRow](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			require.Equal(t, []string{"tags", "list", "element"}, r.Footer().RowGroups[0].Columns[0].MetaData.PathInSchema)
			var rows []listRow
			for row, err := range r.Rows(ctx) {
				require.NoError(t, err)
				rows = append(rows, row)
			}
			require.Equal(t, []listRow{{Tags: []int32{1, 2}}, {Tags: []int32{}}}, rows)

			jr, err := parquet.NewReader[any](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, jr.Close()) }()
			require.NoError(t, jr.SetSchemaFromJSON(jsonSchema))
			var values []any
			for row, err := range jr.Rows(ctx) {
				require.NoError(t, err)
				values = append(values, row)
			}
			got, err := json.Marshal(values)
			require.NoError(t, err)
			require.JSONEq(t, `[{"tags":[1,2]},{"tags":[]}]`, string(got))
		})
	}
}

func TestJSONWriterLegacyListRoundTrip(t *testing.T) {
	// The writer renames these LISTs' levels, and the original schema still reads the file.
	group := func(tag string, fields ...string) string {
		return `{"Tag":"` + tag + `","Fields":[` + strings.Join(fields, ",") + `]}`
	}
	tuple := func(list string) string {
		return group("name="+list+"_tuple, repetitiontype=REPEATED", `{"Tag":"name=x, type=INT32"}`)
	}
	tests := map[string]struct {
		schema string
		rows   []string
		path   []string // of the x column in the file
	}{
		"list_element": {
			schema: group("name=root", group("name=l, convertedtype=LIST", group("name=bag, repetitiontype=REPEATED",
				group("name=inner, convertedtype=LIST", tuple("inner"))))),
			rows: []string{`{"l":[[{"x":1},{"x":2}],[]]}`, `{"l":[]}`},
			path: []string{"l", "list", "element", "element_tuple", "x"},
		},
		"map_value": {
			schema: group("name=root", group("name=m, convertedtype=MAP", group("name=entries, repetitiontype=REPEATED",
				`{"Tag":"name=k, type=INT32"}`, group("name=v, convertedtype=LIST", tuple("v"))))),
			rows: []string{`{"m":{"1":[{"x":5}],"2":[]}}`},
			path: []string{"m", "key_value", "value", "value_tuple", "x"},
		},
		"array": {
			schema: group("name=root", group("name=l, convertedtype=LIST", group("name=bag, repetitiontype=REPEATED",
				group("name=inner, convertedtype=LIST", group("name=array, repetitiontype=REPEATED", `{"Tag":"name=x, type=INT32"}`))))),
			rows: []string{`{"l":[[{"x":1}]]}`},
			path: []string{"l", "list", "element", "array", "x"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			w, err := parquet.NewJSONWriter(ctx, tt.schema, &out)
			require.NoError(t, err)
			for _, row := range tt.rows {
				require.NoError(t, w.Write(ctx, row))
			}
			require.NoError(t, w.Close())

			r, err := parquet.NewReader[any](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			columns := r.Footer().RowGroups[0].Columns
			require.Equal(t, tt.path, columns[len(columns)-1].MetaData.PathInSchema)
			require.NoError(t, r.SetSchemaFromJSON(tt.schema))
			var got []string
			for row, err := range r.Rows(ctx) {
				require.NoError(t, err)
				converted, err := parquet.ConvertToJSONFriendly(row, r.Schema())
				require.NoError(t, err)
				data, err := json.Marshal(converted)
				require.NoError(t, err)
				got = append(got, string(data))
			}
			require.Len(t, got, len(tt.rows))
			for i, row := range tt.rows {
				require.JSONEq(t, row, got[i])
			}
		})
	}
}
