package marshal

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

func TestRowEncoderAppendCSV(t *testing.T) {
	md := []string{
		"name=b, type=BOOLEAN",
		"name=i32, type=INT32",
		"name=i64, type=INT64",
		"name=f32, type=FLOAT",
		"name=f64, type=DOUBLE",
		"name=s, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL",
		"name=flba, type=FIXED_LEN_BYTE_ARRAY, length=4",
		"name=small, type=INT32, convertedtype=INT_8",
		"name=unk, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL",
	}
	sh, err := schema.NewSchemaHandlerFromMetadata(md)
	require.NoError(t, err)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)

	require.NoError(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1.5), 2.5, "ok", "ABCD", int32(5), nil}))
	require.NoError(t, re.AppendCSV([]any{false, int32(2), int64(3), float32(2.5), 3.5, []byte("bytes"), []byte("EFGH"), int8(6), nil}))
	require.NoError(t, re.AppendCSV([]any{true, int32(3), int64(4), float32(3.5), 4.5, nil, "IJKL", int32(7), nil}))

	// Error paths roll back cleanly.
	require.Error(t, re.AppendCSV([]any{true}))                                                                 // wrong width
	require.Error(t, re.AppendCSV([]any{nil, int32(1), int64(2), float32(1), 2.0, nil, "ABCD", int32(1), nil})) // REQUIRED nil
	require.EqualError(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, "ABCD", int32(1), int32(1)}), "UNKNOWN column unk must have nil value, got non-nil")
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, "BAD", int32(1), nil}))       // bad string FLBA width
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, []byte("X"), int32(1), nil})) // bad []byte FLBA width
	require.Error(t, re.AppendCSV([]any{true, "bad", int64(2), float32(1), 2.0, nil, "ABCD", int32(1), nil}))         // bad int32
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, "ABCD", int32(999), nil}))    // INT_8 overflow
	type myStr string
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, myStr("X"), int32(1), nil})) // fallback FLBA width

	got, n := re.Tables(), re.NumRows()
	require.Equal(t, int64(3), n)
	for _, tbl := range got {
		require.Len(t, tbl.Values, 3)
	}

	// Zero-column CSV schema.
	zSH, err := schema.NewSchemaHandlerFromMetadata(nil)
	require.NoError(t, err)
	zRE, err := NewRowEncoder(zSH)
	require.NoError(t, err)
	require.NoError(t, zRE.AppendCSV(nil))
	require.Equal(t, int64(1), zRE.BufferedBytes())
}

func TestRowEncoderAppendCSVByteSlices(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": [
		{"Tag": "name=binary, type=BYTE_ARRAY"},
		{"Tag": "name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=2"},
		{"Tag": "name=int96, type=INT96"},
		{"Tag": "name=age, type=INT32"}
	]}`)
	require.NoError(t, err)
	re, err := NewRowEncoder(sch)
	require.NoError(t, err)

	require.NoError(t, re.AppendCSV([]any{[]byte{0x00, 0xff}, []byte{0xfe, 0x01}, make([]byte, 12), int32(1)}))
	column := func(name string) any {
		return re.Tables()[sch.GetRootInName()+common.ParGoPathDelimiter+name].Values[0]
	}
	require.Equal(t, "\x00\xff", column("Binary"))
	require.Equal(t, "\xfe\x01", column("Fixed"))
	require.Equal(t, string(make([]byte, 12)), column("Int96"))
	// Only byte-backed columns take a byte slice.
	require.ErrorContains(t, re.AppendCSV([]any{[]byte{0}, []byte{0, 0}, make([]byte, 12), []byte{1}}), "convert value for age")
}

func TestRowEncoderAppendJSON(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=root",
		"Fields": [
			{"Tag": "name=id, type=INT32"},
			{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"},
			{"Tag": "name=code, type=FIXED_LEN_BYTE_ARRAY, length=4, repetitiontype=OPTIONAL"}
		]
	}`
	sh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	require.NoError(t, err)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)

	require.NoError(t, re.AppendJSON(`{"id":1,"name":"alice","code":"QUJDRA=="}`))
	require.NoError(t, re.AppendJSON(`{"id":2}`))

	// Errors roll back cleanly: bad JSON, missing required field, wrong FLBA length, bad UTF-8.
	require.Error(t, re.AppendJSON(`{"id":`))
	require.Error(t, re.AppendJSON(`{"name":"missing-id"}`))
	require.Error(t, re.AppendJSON(`{"id":3,"code":"QQ=="}`))
	require.Error(t, re.AppendJSON("{\"id\":4,\"name\":\"A\xffB\"}", types.WithEnforceUTF8(true)))

	got, n := re.Tables(), re.NumRows()
	require.Equal(t, int64(2), n)
	for _, tbl := range got {
		require.Len(t, tbl.Values, 2)
	}

	// Zero-column JSON schema.
	zSH, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[]}`)
	require.NoError(t, err)
	zRE, err := NewRowEncoder(zSH)
	require.NoError(t, err)
	require.NoError(t, zRE.AppendJSON(`{}`))
	require.Equal(t, int64(1), zRE.BufferedBytes())
}

func TestRowEncoderReusesDictionaryColumn(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromMetadata([]string{"name=value, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY, repetitiontype=OPTIONAL"})
	require.NoError(t, err)
	enc, err := NewRowEncoder(sh)
	require.NoError(t, err)
	require.NoError(t, enc.AppendCSV([]any{"present"}))
	levels := enc.Tables()[sh.ValueColumns[0]].DefinitionLevels
	enc.Reset()
	require.NoError(t, enc.AppendCSV([]any{nil}))
	require.Equal(t, []int32{1}, levels)
	require.Equal(t, []int32{0}, enc.Tables()[sh.ValueColumns[0]].DefinitionLevels)
	require.Error(t, enc.AppendJSON(nil))
	var missing any
	require.Error(t, enc.Append(&missing))
}

func TestRowEncoderAppendJSONRollsBackRepeatedVariant(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=r, type=VARIANT, logicaltype=VARIANT, repetitiontype=REPEATED"},
		{"Tag":"name=g, repetitiontype=REPEATED","Fields":[
			{"Tag":"name=v, type=VARIANT, logicaltype=VARIANT, repetitiontype=REPEATED"},
			{"Tag":"name=f, type=FIXED_LEN_BYTE_ARRAY, length=2"}]}]}`)
	require.NoError(t, err)
	got, err := NewRowEncoder(sh)
	require.NoError(t, err)
	want, err := NewRowEncoder(sh)
	require.NoError(t, err)
	same := func() {
		t.Helper()
		require.Equal(t, want.NumRows(), got.NumRows())
		require.Equal(t, want.BufferedBytes(), got.BufferedBytes())
		for path, tbl := range want.Tables() {
			require.Equal(t, tbl.Values, got.Tables()[path].Values, "values of %s", path)
			require.Equal(t, tbl.DefinitionLevels, got.Tables()[path].DefinitionLevels, "DL of %s", path)
			require.Equal(t, tbl.RepetitionLevels, got.Tables()[path].RepetitionLevels, "RL of %s", path)
		}
	}
	for _, row := range []string{
		`{"r":[1,{"a":2}],"g":[{"v":[3,null],"f":"AQI="}]}`,
		`{"r":[],"g":[{"v":[],"f":"AwQ="},{"v":[[4]],"f":"BQY="}]}`,
	} {
		require.NoError(t, got.AppendJSON(row))
		require.NoError(t, want.AppendJSON(row))
	}
	// The first element of g is written whole before the second fails, so the VARIANT columns hold part of the row.
	require.ErrorContains(t, got.AppendJSON(`{"r":[5],"g":[{"v":[6,{"b":7}],"f":"BwA="},{"v":[8],"f":"AQID"}]}`), "column length is 2")
	same()
	const last = `{"r":[null],"g":[{"v":[9],"f":"CQA="}]}`
	require.NoError(t, got.AppendJSON(last))
	require.NoError(t, want.AppendJSON(last))
	same()
}
