package parquet_test

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
)

type invalidAnnotationRow struct {
	X int32 `parquet:"name=x,type=INT32,logicaltype=STRING"`
}

const invalidAnnotationJSON = `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32,logicaltype=STRING"}]}`

func TestValidateSchema(t *testing.T) {
	type row struct {
		X int32 `parquet:"name=x,type=INT32"`
	}
	for _, tc := range []struct {
		name  string
		input any
		valid bool
	}{
		{"struct", row{}, true},
		{"struct pointer", new(row), true},
		{"json", `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32"}]}`, true},
		{"csv", []string{"name=x,type=INT32"}, true},
		{"bad struct", invalidAnnotationRow{}, false},
		{"bad json", invalidAnnotationJSON, false},
		{"bad csv", []string{"name=x,type=INT32,convertedtype=UTF8"}, false},
		{"broken json", "{", false},
		{"null json", "null", false},
		{"null json field", `{"Tag":"name=root","Fields":[null]}`, false},
		{"duplicate csv", []string{"name=x,type=INT32", "name=x,type=INT32"}, false},
		{"nil", nil, false},
		{"unsupported", 42, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := parquet.ValidateSchema(tc.input)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
			}
		})
	}
}

func TestReadWithConflictingSchema(t *testing.T) {
	type row struct {
		X int32 `parquet:"name=x,type=INT32"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, row{-1}))
	require.NoError(t, w.Close())
	size := int64(buf.Len())
	r, err := parquet.NewReader[invalidAnnotationRow](ctx, bytes.NewReader(buf.Bytes()), size)
	require.NoError(t, err)
	dst := make([]invalidAnnotationRow, 1)
	_, err = r.Read(ctx, dst)
	require.NoError(t, err)
	require.Equal(t, int32(-1), dst[0].X)
	require.NoError(t, r.Close())
	for _, input := range []any{invalidAnnotationJSON, []string{"name=x,type=INT32,convertedtype=UTF8"}} {
		rows, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), size, parquet.WithSchema(input))
		require.NoError(t, err)
		got := make([]any, 1)
		_, err = rows.Read(ctx, got)
		require.NoError(t, err)
		require.Equal(t, int32(-1), reflect.ValueOf(got[0]).Field(0).Interface())
		require.NoError(t, rows.Close())
	}
	_, err = parquet.NewWriter[invalidAnnotationRow](ctx, &bytes.Buffer{})
	require.Error(t, err)
}
