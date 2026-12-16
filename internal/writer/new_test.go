package writer

import (
	"bytes"
	"context"
	"io"
	"strconv"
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
