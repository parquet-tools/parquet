package parquet_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/source/buffer"
)

var testRowCSVMetadata = []string{"name=id, type=INT64", "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}

func TestNewCSVWriter(t *testing.T) {
	testCases := map[string]struct {
		md     []string
		opts   []parquet.WriterOption
		errMsg string
	}{
		"valid":        {md: testRowCSVMetadata},
		"nil-option":   {md: testRowCSVMetadata, opts: []parquet.WriterOption{nil}},
		"bad-metadata": {md: []string{"bad"}, errMsg: "expect 'key=value' but got 'bad'"},
		"bad-option":   {md: testRowCSVMetadata, opts: []parquet.WriterOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fromFile, err := parquet.NewCSVWriter(ctx, tc.md, buffer.NewBufferWriter(), tc.opts...)
			fromWriter, err2 := parquet.NewCSVWriterFromWriter(ctx, tc.md, &bytes.Buffer{}, tc.opts...)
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
			w, err := parquet.NewCSVWriterFromWriter(ctx, testRowCSVMetadata, &out, parquet.WithNP(1))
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
