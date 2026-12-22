package marshal

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/schema"
)

func TestRowEncoderMissingStructFieldsAndCyclicSlice(t *testing.T) {
	type record struct {
		ID    int64   `parquet:"name=id, type=INT64"`
		Tag   *string `parquet:"name=tag, type=BYTE_ARRAY, convertedtype=UTF8"`
		Items []int32 `parquet:"name=items, type=INT32, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(record))
	require.NoError(t, err)
	enc, err := NewRowEncoder(sh)
	require.NoError(t, err)
	require.Error(t, enc.Append(struct{}{}))
	require.Error(t, enc.Append(map[string]any{"Tag": "missing id"}))
	items := make([]any, 1)
	items[0] = items
	require.ErrorContains(t, enc.Append(struct {
		ID    int64
		Items []any
	}{Items: items}), "a REPEATED field takes one level of elements")
	require.NoError(t, enc.Append(struct{ ID int64 }{ID: 4}))
	require.Equal(t, int64(1), enc.NumRows())
	tag := enc.Tables()[sh.ValueColumns[1]]
	require.Equal(t, []any{nil}, tag.Values)
	require.Equal(t, []int32{0}, tag.DefinitionLevels)
	enc.Reset()
	require.Empty(t, tag.Values)
	require.Zero(t, enc.NumRows())
	require.Zero(t, enc.BufferedBytes())
}

func TestRowEncoderMapRowUnknownKey(t *testing.T) {
	type myKey string
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=id, type=INT32"},
		{"Tag":"name=opt_name, type=BYTE_ARRAY, logicaltype=STRING, repetitiontype=OPTIONAL"},
		{"Tag":"name=sub, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=k, type=INT32, repetitiontype=OPTIONAL"}]},
		{"Tag":"name=subs, type=LIST, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=element","Fields":[{"Tag":"name=k, type=INT32"}]}]}]}`)
	require.NoError(t, err)
	tests := map[string]struct {
		row    any
		errMsg string
	}{
		"column_name":      {row: map[string]any{"Id": int32(1), "opt_name": "x"}, errMsg: `map key "opt_name" names no field; did you mean the Go field name "Opt_name"?`},
		"other_case":       {row: map[string]any{"Id": int32(1), "OPT_NAME": "x"}, errMsg: `map key "OPT_NAME" names no field; did you mean the Go field name "Opt_name"?`},
		"unrelated":        {row: map[string]any{"Id": int32(1), "extra": 1}, errMsg: `map key "extra" names no field; keys are Go field names`},
		"first_sorted":     {row: map[string]any{"Id": int32(1), "zz": 1, "aa": 2}, errMsg: `map key "aa" names no field`},
		"nil_value":        {row: map[string]any{"Id": int32(1), "extra": nil}, errMsg: `map key "extra" names no field`},
		"named_key_type":   {row: map[myKey]any{"Id": int32(1), "id": int32(2)}, errMsg: `map key "id" names no field; did you mean the Go field name "Id"?`},
		"nested_group":     {row: map[string]any{"Id": int32(1), "Sub": map[string]any{"k": int32(3)}}, errMsg: `column [sub]: map key "k" names no field; did you mean the Go field name "K"?`},
		"list_element":     {row: map[string]any{"Id": int32(1), "Subs": []any{map[string]any{"K": int32(3), "x": 1}}}, errMsg: `column [subs.list.element]: map key "x" names no field`},
		"only_unknown_key": {row: map[string]any{"Id": int32(1), "Sub": map[string]any{"x": int32(3)}}, errMsg: `column [sub]: map key "x" names no field`},
		// A REQUIRED field left out because its key is misspelled reports the key, not the missing field.
		"missing_required": {row: map[string]any{"id": int32(1)}, errMsg: `map key "id" names no field; did you mean the Go field name "Id"?`},
		"missing_required_nested": {
			row:    map[string]any{"Id": int32(1), "Subs": []any{map[string]any{"k": int32(3)}}},
			errMsg: `column [subs.list.element]: map key "k" names no field; did you mean the Go field name "K"?`,
		},
		"missing_required_only": {row: map[string]any{"Opt_name": "x"}, errMsg: `column [id]: nil value encountered for REQUIRED field`},
		// A key resembling a field is reported over one that does not, while a field's own error comes first.
		"hinted_key_first":  {row: map[string]any{"id": int32(1), "extra": 1}, errMsg: `map key "id" names no field; did you mean the Go field name "Id"?`},
		"field_error_first": {row: map[string]any{"Id": nil, "extra": 1}, errMsg: `column [id]: nil value encountered for REQUIRED field`},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			enc, err := NewRowEncoder(sh)
			require.NoError(t, err)
			require.ErrorContains(t, enc.Append(tt.row), tt.errMsg)
			// The row is rolled back, so the next one starts clean.
			require.Zero(t, enc.NumRows())
			require.NoError(t, enc.Append(map[string]any{"Id": int32(2), "Opt_name": "y", "Sub": map[string]any{"K": int32(4)}}))
			require.Equal(t, int64(1), enc.NumRows())
			require.Equal(t, []any{int32(2)}, enc.Tables()[sh.ValueColumns[0]].Values)
		})
	}

	// Columns Foo and foo get the Go names Foo and Foo_1, and AB and Ab differ only in case.
	names, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=Foo, type=INT32, repetitiontype=OPTIONAL"},
		{"Tag":"name=foo, inname=Foo_1, type=INT32, repetitiontype=OPTIONAL"},
		{"Tag":"name=p, inname=AB, type=INT32, repetitiontype=OPTIONAL"},
		{"Tag":"name=q, inname=Ab, type=INT32, repetitiontype=OPTIONAL"}]}`)
	require.NoError(t, err)
	hints := map[string]struct {
		row    map[string]any
		errMsg string
	}{
		"column_name_first": {row: map[string]any{"Foo": int32(1), "foo": int32(2)}, errMsg: `map key "foo" names no field; did you mean the Go field name "Foo_1"?`},
		"unique_case":       {row: map[string]any{"FOO_1": int32(1)}, errMsg: `map key "FOO_1" names no field; did you mean the Go field name "Foo_1"?`},
		"ambiguous_case":    {row: map[string]any{"ab": int32(1)}, errMsg: `map key "ab" names no field; keys are Go field names`},
	}
	for name, tt := range hints {
		t.Run(name, func(t *testing.T) {
			enc, err := NewRowEncoder(names)
			require.NoError(t, err)
			require.EqualError(t, enc.Append(tt.row), tt.errMsg)
		})
	}
}
