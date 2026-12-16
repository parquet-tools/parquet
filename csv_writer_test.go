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

var testRowCSVMetadata = []string{"name=id, type=INT64", "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}

func TestNewCSVWriter(t *testing.T) {
	testCases := map[string]struct {
		md             []string
		opts           []parquet.WriterOption
		nilWriter      bool
		typedNilWriter bool
		errMsg         string
	}{
		"valid":        {md: testRowCSVMetadata},
		"nil-option":   {md: testRowCSVMetadata, opts: []parquet.WriterOption{nil}},
		"bad-metadata": {md: []string{"bad"}, errMsg: "expect 'key=value' but got 'bad'"},
		"bad-option":   {md: testRowCSVMetadata, opts: []parquet.WriterOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
		"nil-writer":   {md: testRowCSVMetadata, nilWriter: true, errMsg: "writer is nil"},
		"typed-nil":    {md: testRowCSVMetadata, typedNilWriter: true, errMsg: "writer is nil"},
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
			w, err := parquet.NewCSVWriter(context.Background(), tc.md, out, tc.opts...)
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

func TestCSVWriterWrite(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	testCases := map[string]struct {
		write  func(ctx context.Context, w *parquet.CSVWriter) error
		want   []testRow
		errMsg string
	}{
		"typed-rows": {
			write: func(ctx context.Context, w *parquet.CSVWriter) error {
				if err := w.Write(ctx, []any{int64(1), "a"}); err != nil {
					return err
				}
				return w.Write(ctx, []any{int64(2), "b"})
			},
			want: []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}},
		},
		"string-rows": {
			write: func(ctx context.Context, w *parquet.CSVWriter) error {
				if err := w.WriteString(ctx, []*string{strPtr("1"), strPtr("a")}); err != nil {
					return err
				}
				return w.WriteString(ctx, []*string{strPtr("2"), strPtr("b")})
			},
			want: []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}},
		},
		"typed-row-too-short": {
			write: func(ctx context.Context, w *parquet.CSVWriter) error {
				return w.Write(ctx, []any{int64(1)})
			},
			errMsg: "CSV row field count: got 1, want 2",
		},
		"nil-typed-row": {
			write: func(ctx context.Context, w *parquet.CSVWriter) error {
				return w.Write(ctx, nil)
			},
			errMsg: "CSV row field count: got 0, want 2",
		},
		"string-row-too-long": {
			write: func(ctx context.Context, w *parquet.CSVWriter) error {
				return w.WriteString(ctx, []*string{strPtr("1"), strPtr("a"), strPtr("x")})
			},
			errMsg: "CSV row field count: got 3, want 2",
		},
		"string-row-not-a-number": {
			write: func(ctx context.Context, w *parquet.CSVWriter) error {
				return w.WriteString(ctx, []*string{strPtr("one"), strPtr("a")})
			},
			errMsg: `parse INT64 "one"`,
		},
		"after-close": {
			write: func(ctx context.Context, w *parquet.CSVWriter) error {
				if err := w.Close(); err != nil {
					return err
				}
				return w.WriteString(ctx, []*string{strPtr("1"), strPtr("a")})
			},
			errMsg: "writer stopped",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			w, err := parquet.NewCSVWriter(ctx, testRowCSVMetadata, &out, parquet.WithNP(1))
			require.NoError(t, err)
			err = tc.write(ctx, w)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Close())
			require.Equal(t, tc.want, readTestRows(t, out.Bytes()))
		})
	}
}

func TestCSVWriterRejectsPlatformSizedIntegers(t *testing.T) {
	type namedInt int
	type namedUint uint
	type namedUintptr uintptr
	type namedInt64 int64

	ctx := t.Context()
	var out bytes.Buffer
	// Put the integer second so a rejected row has already buffered its name.
	md := []string{testRowCSVMetadata[1], testRowCSVMetadata[0]}
	w, err := parquet.NewCSVWriter(ctx, md, &out)
	require.NoError(t, err)
	for name, value := range map[string]any{
		"int": int(42), "uint": uint(42), "uintptr": uintptr(42),
		"named int": namedInt(42), "named uint": namedUint(42), "named uintptr": namedUintptr(42),
	} {
		t.Run(name, func(t *testing.T) {
			err := w.Write(ctx, []any{"rejected", value})
			require.ErrorContains(t, err, "fixed-width integer")
		})
	}
	require.NoError(t, w.Write(ctx, []any{"accepted", namedInt64(42)}))
	require.NoError(t, w.Close())
	require.Equal(t, []testRow{{ID: 42, Name: "accepted"}}, readTestRows(t, out.Bytes()))
}

func TestCreateCSVFile(t *testing.T) {
	var nilCtx context.Context
	testCases := map[string]struct {
		ctx    context.Context
		dir    string
		md     []string
		errMsg string
	}{
		"valid":        {ctx: context.Background(), md: testRowCSVMetadata},
		"bad-metadata": {ctx: context.Background(), md: []string{"bad"}, errMsg: "expect 'key=value' but got 'bad'"},
		"missing-dir":  {ctx: context.Background(), dir: filepath.Join(t.TempDir(), "missing"), md: testRowCSVMetadata, errMsg: "create file"},
		"nil-context":  {ctx: nilCtx, md: testRowCSVMetadata, errMsg: "context is nil"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := tc.dir
			if dir == "" {
				dir = t.TempDir()
			}
			path := filepath.Join(dir, "rows.parquet")
			w, err := parquet.CreateCSVFile(tc.ctx, path, tc.md)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, w)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Write(context.Background(), []any{int64(1), "a"}))
			require.NoError(t, w.Close())
			require.Equal(t, []testRow{{ID: 1, Name: "a"}}, readTestFile(t, path))
		})
	}
}
