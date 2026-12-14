package reader

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/writer"
)

func TestCompileFilterAndColumnResolution(t *testing.T) {
	ctx := context.Background()
	type nested struct {
		X int32 `parquet:"name=x, type=INT32"`
	}
	type row struct {
		ID     int64    `parquet:"name=id, type=INT64"`
		Name   string   `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Foo    int32    `parquet:"name=foo, type=INT32"`
		FOO    int32    `parquet:"name=FOO, type=INT32"`
		Sub    nested   `parquet:"name=sub"`
		Tags   []string `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
		Binary []byte   `parquet:"name=bin, type=BYTE_ARRAY"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(row), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, row{ID: 1, Name: "a", Sub: nested{X: 7}, Tags: []string{"t"}, Binary: []byte("b")}))
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()

	type proj struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(proj), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()

	// Nil filter is a no-op.
	cf, err := pr.compileFilter(nil)
	require.NoError(t, err)
	require.Nil(t, cf)

	// Complex filter referencing projected ("name"), filter-only ("id"), and dot-nested ("sub.x"), plus duplicate refs.
	node := &FilterNode{
		Op: FilterOpAnd,
		Children: []*FilterNode{
			{Op: FilterOpOr, Children: []*FilterNode{
				{Op: FilterOpEq, Column: "name", Value: "a"},
				{Op: FilterOpIn, Column: "id", Values: []any{1, 2}},
			}},
			{Op: FilterOpNot, Children: []*FilterNode{
				{Op: FilterOpIsNull, Column: "sub.x"},
			}},
			{Op: FilterOpNotNull, Column: "id"},
		},
	}
	cf, err = pr.compileFilter(node)
	require.NoError(t, err)
	require.Len(t, cf.cols, 3)
	require.Len(t, cf.extraCols, 2) // id and sub.x are filter-only

	// Error cases.
	for _, tc := range []struct {
		name string
		node *FilterNode
		want error
	}{
		{"empty_and", &FilterNode{Op: FilterOpAnd}, perr.ErrInvalidOption},
		{"nil_child", &FilterNode{Op: FilterOpAnd, Children: []*FilterNode{nil}}, perr.ErrInvalidOption},
		{"not_zero_children", &FilterNode{Op: FilterOpNot}, perr.ErrInvalidOption},
		{"unknown_op", &FilterNode{Op: FilterOp(99)}, perr.ErrInvalidOption},
		{"empty_column", &FilterNode{Op: FilterOpIsNull, Column: ""}, perr.ErrInvalidOption},
		{"missing_column", &FilterNode{Op: FilterOpIsNull, Column: "nope"}, perr.ErrSchemaMismatch},
		{"repeated_column", &FilterNode{Op: FilterOpEq, Column: "tags.list.element", Value: "t"}, perr.ErrUnsupported},
		{"bad_eq_value", &FilterNode{Op: FilterOpEq, Column: "id", Value: "bad"}, perr.ErrSchemaMismatch},
		{"bad_in_value", &FilterNode{Op: FilterOpIn, Column: "id", Values: []any{"bad"}}, perr.ErrSchemaMismatch},
		{"bad_not_child", &FilterNode{Op: FilterOpNot, Children: []*FilterNode{{Op: FilterOpEq, Column: "nope", Value: 1}}}, perr.ErrSchemaMismatch},
		{"bad_in_column", &FilterNode{Op: FilterOpIn, Column: "nope", Values: []any{1}}, perr.ErrSchemaMismatch},
		{"bad_eq_column", &FilterNode{Op: FilterOpEq, Column: "nope", Value: 1}, perr.ErrSchemaMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, compileErr := pr.compileFilter(tc.node)
			require.ErrorIs(t, compileErr, tc.want)
		})
	}

	// Case-insensitive resolution and ambiguity detection.
	prCI, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(proj), WithCaseInsensitive(true))
	require.NoError(t, err)
	defer func() { require.NoError(t, prCI.ReadStop(ctx)) }()
	_, err = prCI.compileFilter(&FilterNode{Op: FilterOpEq, Column: "NAME", Value: "a"})
	require.NoError(t, err)
	_, err = prCI.compileFilter(&FilterNode{Op: FilterOpEq, Column: "FoO", Value: 1})
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)

	// Missing file schema error.
	_, err = (&ParquetReader{}).compileFilter(&FilterNode{Op: FilterOpIsNull, Column: "id"})
	require.ErrorIs(t, err, perr.ErrInvalidFile)
}
