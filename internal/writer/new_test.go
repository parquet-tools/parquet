package writer

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/internal/schema"
)

func TestNewParquetWriter_SchemaVariants(t *testing.T) {
	tests := map[string]struct {
		obj     any
		wantErr bool
	}{
		"invalid_json_schema_string": {
			obj:     `{"invalid": json}`,
			wantErr: true,
		},
		"valid_json_schema_string": {
			obj: `{
				"Tag": "name=parquet-go-root",
				"Fields": [
					{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
					{"Tag": "name=age, type=INT32"}
				]
			}`,
			wantErr: false,
		},
		"nil_object": {
			obj:     nil,
			wantErr: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			fw := &buf
			pw, err := NewParquetWriter(context.Background(), fw, tt.obj, WithNP(1))
			if tt.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "unmarshal json schema")
			} else {
				require.NoError(t, err)
				require.NotNil(t, pw)
			}
		})
	}
}

func TestNewParquetWriter(t *testing.T) {
	type TestStruct struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Age  int32  `parquet:"name=age, type=INT32"`
	}
	var nilCtx context.Context
	testCases := map[string]struct {
		ctx            context.Context
		nilWriter      bool
		typedNilWriter bool
		errMsg         string
	}{
		"io-writer":              {ctx: context.Background()},
		"nil-writer":             {ctx: context.Background(), nilWriter: true, errMsg: "writer is nil"},
		"typed-nil-writer":       {ctx: context.Background(), typedNilWriter: true, errMsg: "writer is nil"},
		"nil-context-nil-writer": {ctx: nilCtx, nilWriter: true, errMsg: "context is nil"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			var out io.Writer = &buf
			if tc.nilWriter {
				out = nil
			}
			if tc.typedNilWriter {
				var typedNil *bytes.Buffer
				out = typedNil
			}
			pw, err := NewParquetWriter(tc.ctx, out, new(TestStruct), WithNP(1))
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, pw)
				return
			}
			require.NoError(t, err)
			require.NoError(t, pw.Write(context.Background(), TestStruct{Name: "Alice", Age: 30}))
			require.NoError(t, pw.WriteStop(context.Background()))
			require.Equal(t, "PAR1", string(buf.Bytes()[buf.Len()-4:]))
		})
	}
}

func TestNewParquetWriter_SchemaHandlerInput(t *testing.T) {
	type S struct {
		ID   int32  `parquet:"name=id, type=INT32"`
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(S))
	require.NoError(t, err)

	var buf bytes.Buffer
	fw := &buf
	pw, err := NewParquetWriter(context.Background(), fw, sh, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, pw)
	require.NoError(t, pw.WriteStop(context.Background()))
}

// TestNewParquetWriter_SchemaElementsInput covers the []*parquet.SchemaElement branch.
func TestNewParquetWriter_SchemaElementsInput(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(S))
	require.NoError(t, err)

	var buf bytes.Buffer
	fw := &buf
	pw, err := NewParquetWriter(context.Background(), fw, sh.SchemaElements, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, pw)
	require.NoError(t, pw.WriteStop(context.Background()))
}

// TestNewParquetWriter_InvalidStructInput covers the NewSchemaHandlerFromStruct error branch.
func TestNewParquetWriter_InvalidStructInput(t *testing.T) {
	type BadStruct struct {
		ID int32 `parquet:"name=id, type=INVALID_TYPE"`
	}
	var buf bytes.Buffer
	fw := &buf
	_, err := NewParquetWriter(context.Background(), fw, new(BadStruct), WithNP(1))
	require.Error(t, err)
	require.Contains(t, err.Error(), "build schema handler")
}

// recursiveRow contains itself through a tagged field, so its schema would never end.
type recursiveRow struct {
	Value int32         `parquet:"name=value, type=INT32"`
	Next  *recursiveRow `parquet:"name=next"`
}

func TestNewParquetWriter_RecursiveStruct(t *testing.T) {
	_, err := NewParquetWriter(t.Context(), new(bytes.Buffer), new(recursiveRow), WithNP(1))
	require.ErrorContains(t, err, "recursive type writer.recursiveRow")
}

func TestNewParquetWriterMalformedSchemaList(t *testing.T) {
	tests := []struct {
		name     string
		elements []*format.SchemaElement
	}{
		{name: "nil"},
		{name: "nil-element", elements: []*format.SchemaElement{nil}},
		{name: "missing-child", elements: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}}},
		{name: "trailing-element", elements: []*format.SchemaElement{{Name: "root"}, {Name: "extra"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(context.Background(), &buf, tt.elements)
			require.ErrorContains(t, err, "build schema handler: malformed schema")
			require.Nil(t, pw)
		})
	}
}

func TestNewParquetWriterMalformedSchemaHandler(t *testing.T) {
	tests := []struct {
		name    string
		handler *schema.SchemaHandler
	}{
		{name: "nil"},
		{name: "empty", handler: &schema.SchemaHandler{}},
		{name: "missing-child", handler: &schema.SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}}}},
		{name: "missing-info", handler: &schema.SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root"}}}},
		{name: "empty-names", handler: &schema.SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root"}}, Infos: []*schema.Tag{{}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(context.Background(), &buf, tt.handler)
			require.ErrorContains(t, err, "build schema handler")
			require.Nil(t, pw)
		})
	}
}

type compressionTestWriter interface {
	Write(context.Context, any) error
	WriteStop(context.Context) error
}

func testColumnCompressionLevels(t *testing.T, open func(*bytes.Buffer, []string, ...WriterOption) (compressionTestWriter, error), row any, value string) {
	t.Helper()
	type record struct {
		Stored     string `parquet:"name=stored, type=BYTE_ARRAY, convertedtype=UTF8"`
		Compressed string `parquet:"name=compressed, type=BYTE_ARRAY, convertedtype=UTF8"`
		Inherited  string `parquet:"name=inherited, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	const tag = ", type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN, compression=GZIP"
	tags := []string{"name=stored" + tag + ":0", "name=compressed" + tag + ":9", "name=inherited" + tag}
	for _, level := range []int{0, 9} {
		t.Run("codec-level-"+strconv.Itoa(level), func(t *testing.T) {
			var buf bytes.Buffer
			w, err := open(&buf, tags, WithCompressionLevel(format.CompressionCodec_GZIP, level))
			require.NoError(t, err)
			require.NoError(t, w.Write(t.Context(), row))
			require.NoError(t, w.WriteStop(t.Context()))

			pr, _, err := createTestParquetReader(buf.Bytes(), new(record))
			require.NoError(t, err)
			got := make([]record, pr.GetNumRows())
			require.NoError(t, pr.Read(t.Context(), &got))
			require.Equal(t, []record{{value, value, value}}, got)

			// Each chunk encodes the same value, so matching levels produce equal sizes.
			columns := pr.Footer.RowGroups[0].Columns
			stored := columns[0].MetaData.TotalCompressedSize
			compressed := columns[1].MetaData.TotalCompressedSize
			require.Less(t, compressed, stored)
			want := stored
			if level == 9 {
				want = compressed
			}
			require.Equal(t, want, columns[2].MetaData.TotalCompressedSize)
		})
	}
	var buf bytes.Buffer
	_, err := open(&buf, []string{"name=invalid" + tag + ":99"})
	require.ErrorContains(t, err, "GZIP level 99")
	require.Zero(t, buf.Len())
}

func TestWriterAnnotationPairs(t *testing.T) {
	fields := []*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(3))},
		{Name: "legacy", Type: common.ToPtr(format.Type_BYTE_ARRAY), ConvertedType: common.ToPtr(format.ConvertedType_UTF8)},
		{Name: "modern", Type: common.ToPtr(format.Type_INT32), LogicalType: &format.LogicalType{DATE: format.NewDateType()}},
		{Name: "both", Type: common.ToPtr(format.Type_INT32), LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32}}, ConvertedType: common.ToPtr(format.ConvertedType_INT_32)},
	}
	ctx := t.Context()
	var buf bytes.Buffer
	pw, err := NewParquetWriter(ctx, &buf, fields)
	require.NoError(t, err)
	for _, v := range []int32{-1, 0} {
		require.NoError(t, pw.Write(ctx, map[string]any{"Legacy": "x", "Modern": int32(1), "Both": v}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	pr, err := reader.NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
	got := pr.Footer.Schema
	require.NotNil(t, got[1].LogicalType)
	require.NotNil(t, got[1].LogicalType.STRING)
	require.Equal(t, format.ConvertedType_DATE, got[2].GetConvertedType())
	require.Equal(t, format.ConvertedType_UINT_32, got[3].GetConvertedType())
	require.Equal(t, fields[3].LogicalType, got[3].LogicalType)
	// The physical -1 represents the largest UINT32.
	stats := pr.Footer.RowGroups[0].Columns[2].MetaData.Statistics
	require.NotNil(t, stats)
	require.Equal(t, []byte{0, 0, 0, 0}, stats.MinValue)
	require.Equal(t, []byte{0xff, 0xff, 0xff, 0xff}, stats.MaxValue)
	require.Nil(t, stats.Min)
	require.Nil(t, stats.Max)

	require.Nil(t, fields[1].LogicalType)
	require.Nil(t, fields[2].ConvertedType)
	require.Equal(t, format.ConvertedType_INT_32, fields[3].GetConvertedType())
}

func TestNewParquetWriterMapNames(t *testing.T) {
	required, optional, repeated := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	footerSchema := func(outer format.ConvertedType, middle, key, value string) []*format.SchemaElement {
		return []*format.SchemaElement{
			{Name: "root", NumChildren: common.ToPtr(int32(1))},
			{Name: "m", RepetitionType: &required, ConvertedType: &outer, NumChildren: common.ToPtr(int32(1))},
			{Name: middle, RepetitionType: &repeated, NumChildren: common.ToPtr(int32(2))},
			{Name: key, RepetitionType: &required, Type: common.ToPtr(format.Type_INT32)},
			{Name: value, RepetitionType: &optional, Type: common.ToPtr(format.Type_INT32)},
		}
	}
	customHandler, err := schema.NewSchemaHandlerFromSchemaList(footerSchema(format.ConvertedType_MAP, "entries", "k", "v"))
	require.NoError(t, err)
	const customJSON = `{"Tag":"name=root","Fields":[{"Tag":"name=m, convertedtype=MAP","Fields":[
		{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[
		{"Tag":"name=k, type=INT32"},{"Tag":"name=v, type=INT32, repetitiontype=OPTIONAL"}]}]}]}`

	tests := map[string]struct {
		obj     any
		setJSON string
	}{
		"json_map_type": {obj: `{"Tag":"name=root","Fields":[{"Tag":"name=m, type=MAP","Fields":[
			{"Tag":"name=k, type=INT32"},{"Tag":"name=v, type=INT32, repetitiontype=OPTIONAL"}]}]}`},
		"json_group":     {obj: customJSON},
		"set_json":       {setJSON: customJSON},
		"impala_footer":  {obj: footerSchema(format.ConvertedType_MAP, "map", "key", "value")},
		"legacy_footer":  {obj: footerSchema(format.ConvertedType_MAP_KEY_VALUE, "map", "key", "value")},
		"custom_handler": {obj: customHandler},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(context.Background(), &buf, tt.obj, WithNP(1),
				WithFooterKey([]byte("0123456789abcdef")), WithColumnEncrypted(common.PathToStr([]string{"m", "key_value", "value"})))
			require.NoError(t, err)
			if tt.setJSON != "" {
				require.NoError(t, pw.SetSchemaHandlerFromJSON(tt.setJSON))
			}
			require.NoError(t, pw.Write(context.Background(), map[string]any{"M": map[int32]any{1: int32(2), 3: nil}}))
			require.NoError(t, pw.WriteStop(context.Background()))

			type row struct {
				M map[int32]*int32 `parquet:"name=m, type=MAP, keytype=INT32, valuetype=INT32, valuerepetitiontype=OPTIONAL"`
			}
			pf := bytes.NewReader(buf.Bytes())
			pr, err := reader.NewParquetReader(context.Background(), pf, pf.Size(), new(row), reader.WithNP(1),
				reader.WithFooterKey([]byte("0123456789abcdef")))
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()
			m := pr.Footer.Schema[1]
			require.Equal(t, format.ConvertedType_MAP, m.GetConvertedType())
			require.True(t, m.LogicalType.IsSetMAP())
			var names []string
			for _, element := range pr.Footer.Schema[2:] {
				names = append(names, element.GetName())
			}
			require.Equal(t, []string{"key_value", "key", "value"}, names)
			rows, err := pr.ReadByNumber(context.Background(), 1)
			require.NoError(t, err)
			require.Equal(t, []any{row{M: map[int32]*int32{1: common.ToPtr(int32(2)), 3: nil}}}, rows)
		})
	}

	// The writer renames its own copy, so the caller's handler keeps its names.
	require.Equal(t, "entries", customHandler.Infos[2].ExName)
	require.Equal(t, "entries", customHandler.SchemaElements[2].GetName())
	require.Contains(t, customHandler.ExPathToInPath, common.PathToStr([]string{"root", "m", "entries", "v"}))
	// Options name the columns as the file will.
	_, err = NewParquetWriter(context.Background(), new(bytes.Buffer), customJSON,
		WithFooterKey([]byte("0123456789abcdef")), WithColumnEncrypted(common.PathToStr([]string{"m", "entries", "v"})))
	require.ErrorContains(t, err, "path m.entries.v does not match any schema column")
}

func TestNewParquetWriterListNames(t *testing.T) {
	optional, repeated := format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	footerSchema := func(wrapper, element string) []*format.SchemaElement {
		return []*format.SchemaElement{
			{Name: "root", NumChildren: common.ToPtr(int32(1))},
			{Name: "l", RepetitionType: &optional, ConvertedType: common.ToPtr(format.ConvertedType_LIST), NumChildren: common.ToPtr(int32(1))},
			{Name: wrapper, RepetitionType: &repeated, NumChildren: common.ToPtr(int32(1))},
			{Name: element, RepetitionType: &optional, Type: common.ToPtr(format.Type_INT32)},
		}
	}
	customHandler, err := schema.NewSchemaHandlerFromSchemaList(footerSchema("bag", "array_element"))
	require.NoError(t, err)
	const athenaJSON = `{"Tag":"name=root","Fields":[{"Tag":"name=l, repetitiontype=OPTIONAL, convertedtype=LIST","Fields":[
		{"Tag":"name=bag, repetitiontype=REPEATED","Fields":[{"Tag":"name=array_element, type=INT32, repetitiontype=OPTIONAL"}]}]}]}`

	tests := map[string]struct {
		obj     any
		setJSON string
	}{
		"json_list_type": {obj: `{"Tag":"name=root","Fields":[{"Tag":"name=l, type=LIST, repetitiontype=OPTIONAL","Fields":[
			{"Tag":"name=e, type=INT32, repetitiontype=OPTIONAL"}]}]}`},
		"json_group":          {obj: athenaJSON},
		"set_json":            {setJSON: athenaJSON},
		"athena_footer":       {obj: footerSchema("bag", "array_element")},
		"spark_legacy_footer": {obj: footerSchema("bag", "array")},
		"arrow_item_footer":   {obj: footerSchema("list", "item")},
		"custom_handler":      {obj: customHandler},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(context.Background(), &buf, tt.obj, WithNP(1),
				WithFooterKey([]byte("0123456789abcdef")), WithColumnEncrypted(common.PathToStr([]string{"l", "list", "element"})))
			require.NoError(t, err)
			if tt.setJSON != "" {
				require.NoError(t, pw.SetSchemaHandlerFromJSON(tt.setJSON))
			}
			require.NoError(t, pw.Write(context.Background(), map[string]any{"L": []*int32{common.ToPtr(int32(1)), nil}}))
			require.NoError(t, pw.WriteStop(context.Background()))

			type row struct {
				L []*int32 `parquet:"name=l, type=LIST, repetitiontype=OPTIONAL, valuetype=INT32, valuerepetitiontype=OPTIONAL"`
			}
			pf := bytes.NewReader(buf.Bytes())
			pr, err := reader.NewParquetReader(context.Background(), pf, pf.Size(), new(row), reader.WithNP(1),
				reader.WithFooterKey([]byte("0123456789abcdef")))
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()
			var names []string
			for _, element := range pr.Footer.Schema[2:] {
				names = append(names, element.GetName())
			}
			require.Equal(t, []string{"list", "element"}, names)
			rows, err := pr.ReadByNumber(context.Background(), 1)
			require.NoError(t, err)
			require.Equal(t, []any{row{L: []*int32{common.ToPtr(int32(1)), nil}}}, rows)
		})
	}

	// The writer renames its own copy, so the caller's handler keeps its names.
	require.Equal(t, "bag", customHandler.Infos[2].ExName)
	require.Contains(t, customHandler.ExPathToInPath, common.PathToStr([]string{"root", "l", "bag", "array_element"}))
	// Options name the columns as the file will.
	_, err = NewParquetWriter(context.Background(), new(bytes.Buffer), athenaJSON,
		WithFooterKey([]byte("0123456789abcdef")), WithColumnEncrypted(common.PathToStr([]string{"l", "bag", "array_element"})))
	require.ErrorContains(t, err, "path l.bag.array_element does not match any schema column")
}

func TestNewParquetWriterRejectsLegacyLists(t *testing.T) {
	group := func(tag string, fields ...string) string {
		return `{"Tag":"` + tag + `","Fields":[` + strings.Join(fields, ",") + `]}`
	}
	x := `{"Tag":"name=x, type=INT32"}`
	tests := map[string]struct{ list, column string }{
		"array": {list: group("name=l, convertedtype=LIST", group("name=array, repetitiontype=REPEATED", x)), column: "l"},
		"tuple": {list: group("name=l, convertedtype=LIST", group("name=l_tuple, repetitiontype=REPEATED", x)), column: "l"},
		// The inner group stays its LIST's tuple when the writer renames the outer LIST's levels.
		"nested_tuple": {
			list: group("name=l, convertedtype=LIST", group("name=bag, repetitiontype=REPEATED",
				group("name=inner, convertedtype=LIST", group("name=inner_tuple, repetitiontype=REPEATED", x)))),
			column: "l.list.element",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := NewParquetWriter(context.Background(), new(bytes.Buffer), group("name=root", tt.list))
			require.ErrorContains(t, err, "column ["+tt.column+"]: a LIST must be three-level")
		})
	}
}

type spelledEntry struct {
	K string `parquet:"name=k, type=BYTE_ARRAY, convertedtype=UTF8"`
	V *int32 `parquet:"name=v, type=INT32"`
}

type spelledMapRow struct {
	M struct {
		Entries []spelledEntry `parquet:"name=entries, repetitiontype=REPEATED"`
	} `parquet:"name=m, convertedtype=MAP"`
}

type spelledListRow struct {
	L struct {
		Bag []struct {
			Element *int32 `parquet:"name=array_element, type=INT32"`
		} `parquet:"name=bag, repetitiontype=REPEATED"`
	} `parquet:"name=l, convertedtype=LIST"`
}

// writeStructRows writes rows of T and returns the file.
func writeStructRows[T any](t *testing.T, rows ...T) []byte {
	t.Helper()
	var buf bytes.Buffer
	pw, err := NewParquetWriter(context.Background(), &buf, new(T), WithNP(1))
	require.NoError(t, err)
	for _, row := range rows {
		require.NoError(t, pw.Write(context.Background(), row))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

// readStructRows reads every row of data into obj's type, or without a schema when obj is nil.
func readStructRows(t *testing.T, data []byte, obj any) ([]any, []*format.SchemaElement) {
	t.Helper()
	pf := bytes.NewReader(data)
	pr, err := reader.NewParquetReader(context.Background(), pf, pf.Size(), obj, reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	return rows, pr.Footer.Schema
}

func TestNewParquetWriterStructMap(t *testing.T) {
	var row spelledMapRow
	row.M.Entries = []spelledEntry{{K: "a", V: common.ToPtr(int32(1))}, {K: "b"}}
	data := writeStructRows(t, row)

	rows, footer := readStructRows(t, data, new(spelledMapRow))
	require.Equal(t, []any{row}, rows)
	require.Equal(t, format.ConvertedType_MAP, footer[1].GetConvertedType())
	require.True(t, footer[1].LogicalType.IsSetMAP())
	require.Equal(t, []string{"key_value", "key", "value"}, []string{footer[2].GetName(), footer[3].GetName(), footer[4].GetName()})

	// The file's levels are named key_value, key and value, and both structs match them by position.
	type mapRow struct {
		M map[string]*int32 `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	}
	rows, _ = readStructRows(t, data, new(mapRow))
	require.Equal(t, []any{mapRow{M: map[string]*int32{"a": common.ToPtr(int32(1)), "b": nil}}}, rows)
}

type keyOnlyRow struct {
	M struct {
		Entries []struct {
			K string `parquet:"name=k, type=BYTE_ARRAY, logicaltype=STRING"`
		} `parquet:"name=entries, repetitiontype=REPEATED"`
	} `parquet:"name=m, convertedtype=MAP"`
}

// readJSONRows reads every row of data into obj's type, or without a schema when obj is nil, rendered as JSON.
func readJSONRows(t *testing.T, data []byte, obj any) ([]any, *schema.SchemaHandler, string) {
	t.Helper()
	pf := bytes.NewReader(data)
	pr, err := reader.NewParquetReader(context.Background(), pf, pf.Size(), obj, reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	converted, err := reader.ConvertToJSONFriendly(rows, pr.SchemaHandler)
	require.NoError(t, err)
	out, err := json.Marshal(converted)
	require.NoError(t, err)
	return rows, pr.SchemaHandler, string(out)
}

func TestNewParquetWriterStructKeyOnlyMap(t *testing.T) {
	var row keyOnlyRow
	row.M.Entries = append(row.M.Entries, struct {
		K string `parquet:"name=k, type=BYTE_ARRAY, logicaltype=STRING"`
	}{K: "a"}, struct {
		K string `parquet:"name=k, type=BYTE_ARRAY, logicaltype=STRING"`
	}{K: "b"})
	data := writeStructRows(t, row, keyOnlyRow{})
	const want = `[{"m":["a","b"]},{"m":[]}]`

	// The struct reads its file back, matching by position the levels the writer named key_value and key.
	rows, footer := readStructRows(t, data, new(keyOnlyRow))
	require.Equal(t, []any{row, keyOnlyRow{}}, rows)
	require.Equal(t, format.ConvertedType_MAP, footer[1].GetConvertedType())
	require.Equal(t, []string{"key_value", "key"}, []string{footer[2].GetName(), footer[3].GetName()})
	// Without json tags, struct fields render under their Go names.
	_, _, got := readJSONRows(t, data, new(keyOnlyRow))
	require.JSONEq(t, `[{"M":["a","b"]},{"M":[]}]`, got)

	// Rows read without a schema render the same, and write the same file back with the schema they were read with.
	inferred, sh, got := readJSONRows(t, data, nil)
	require.JSONEq(t, want, got)
	var buf bytes.Buffer
	pw, err := NewParquetWriter(context.Background(), &buf, sh, WithNP(1))
	require.NoError(t, err)
	for _, r := range inferred {
		require.NoError(t, pw.Write(context.Background(), r))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	_, _, got = readJSONRows(t, buf.Bytes(), nil)
	require.JSONEq(t, want, got)
}

func TestNewParquetWriterStructList(t *testing.T) {
	var row spelledListRow
	row.L.Bag = []struct {
		Element *int32 `parquet:"name=array_element, type=INT32"`
	}{{Element: common.ToPtr(int32(1))}, {}}
	data := writeStructRows(t, row)

	rows, footer := readStructRows(t, data, new(spelledListRow))
	require.Equal(t, []any{row}, rows)
	require.Equal(t, format.ConvertedType_LIST, footer[1].GetConvertedType())
	require.Equal(t, []string{"list", "element"}, []string{footer[2].GetName(), footer[3].GetName()})

	type listRow struct {
		L []*int32 `parquet:"name=l, type=LIST, valuetype=INT32"`
	}
	rows, _ = readStructRows(t, data, new(listRow))
	require.Equal(t, []any{listRow{L: []*int32{common.ToPtr(int32(1)), nil}}}, rows)
}

func TestNewParquetWriterStructCollectionLayout(t *testing.T) {
	type repeatedFieldRow struct {
		L struct {
			Bag []struct {
				X []int32 `parquet:"name=x, type=INT32, repetitiontype=REPEATED"`
			} `parquet:"name=bag, repetitiontype=REPEATED"`
		} `parquet:"name=l, convertedtype=LIST"`
	}
	type optionalKeyRow struct {
		M struct {
			Entries []struct {
				K *int32 `parquet:"name=k, type=INT32"`
				V int32  `parquet:"name=v, type=INT32"`
			} `parquet:"name=entries, repetitiontype=REPEATED"`
		} `parquet:"name=m, convertedtype=MAP"`
	}
	tests := map[string]struct {
		obj    any
		errMsg string
	}{
		"repeated_field": {obj: new(repeatedFieldRow), errMsg: "column [l]: a LIST must be three-level"},
		"optional_key":   {obj: new(optionalKeyRow), errMsg: "column [m]: a MAP key must be REQUIRED"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := NewParquetWriter(context.Background(), new(bytes.Buffer), tt.obj)
			require.ErrorContains(t, err, tt.errMsg)
		})
	}
}
