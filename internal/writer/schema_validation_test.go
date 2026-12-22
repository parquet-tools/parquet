package writer

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/internal/schema"
)

// flbaSchemaList builds a one-column schema list whose FLBA column declares length.
func flbaSchemaList(length *int32) []*format.SchemaElement {
	return []*format.SchemaElement{
		{
			Name:           "parquet_go_root",
			NumChildren:    common.ToPtr(int32(1)),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "V",
			Type:           common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
			TypeLength:     length,
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
	}
}

func TestWriterRejectsTypedEmptyRoot(t *testing.T) {
	_, _, err := createTestParquetWriter([]*format.SchemaElement{{Name: "root", Type: common.ToPtr(format.Type_INT32)}})
	require.ErrorContains(t, err, "has physical type INT32")
}

func TestWriterRejectsTypedGroups(t *testing.T) {
	for _, i := range []int{0, 1} {
		elements := []*format.SchemaElement{
			{Name: "root", NumChildren: common.ToPtr(int32(1))},
			{Name: "group", NumChildren: common.ToPtr(int32(1))},
			{Name: "leaf", Type: common.ToPtr(format.Type_INT32)},
		}
		t.Run(elements[i].Name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromSchemaList(elements)
			require.NoError(t, err)
			elements[i].Type = common.ToPtr(format.Type_INT32)
			for _, obj := range []any{elements, sh} {
				_, _, err := createTestParquetWriter(obj)
				require.ErrorContains(t, err, "has physical type INT32")
			}
		})
	}
}

func TestValidateSchemaForWrite(t *testing.T) {
	type withLength struct {
		V []byte `parquet:"name=V, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}
	type withoutLength struct {
		V []byte `parquet:"name=V, type=FIXED_LEN_BYTE_ARRAY"`
	}

	fromObj := func(obj any) func() error {
		return func() error {
			_, _, err := createTestParquetWriter(obj, WithNP(1))
			return err
		}
	}
	fromSchemaList := func(length *int32) func() error {
		return fromObj(flbaSchemaList(length))
	}
	fromSchemaHandler := func(length *int32) func() error {
		sh, err := schema.NewSchemaHandlerFromSchemaList(flbaSchemaList(length))
		require.NoError(t, err)
		return fromObj(sh)
	}
	fromJSONSchema := func(tag string) func() error {
		return fromObj(`{"Tag": "name=parquet-go-root", "Fields": [{"Tag": "` + tag + `"}]}`)
	}
	fromJSONWriter := func(tag string) func() error {
		return func() error {
			var buf bytes.Buffer
			_, err := NewJSONWriter(
				context.Background(), `{"Tag": "name=parquet-go-root", "Fields": [{"Tag": "`+tag+`"}]}`,
				&buf, WithNP(1),
			)
			return err
		}
	}
	fromCSVWriter := func(md string) func() error {
		return func() error {
			var buf bytes.Buffer
			_, err := NewCSVWriter(context.Background(), []string{md}, &buf, WithNP(1))
			return err
		}
	}

	testCases := map[string]struct {
		newWriter func() error
		errMsg    string
	}{
		"struct-tag-length-given": {
			fromObj(new(withLength)), "",
		},
		"struct-tag-length-omitted": {
			fromObj(new(withoutLength)), "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"schema-list-length-given": {
			fromSchemaList(common.ToPtr(int32(4))), "",
		},
		"schema-list-length-nil": {
			fromSchemaList(nil), "column [V]: FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"schema-list-length-zero": {
			fromSchemaList(common.ToPtr(int32(0))), "column [V]: FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"schema-list-length-negative": {
			fromSchemaList(common.ToPtr(int32(-1))), "column [V]: FIXED_LEN_BYTE_ARRAY requires a positive length, got -1",
		},
		"schema-handler-length-given": {
			fromSchemaHandler(common.ToPtr(int32(4))), "",
		},
		"schema-handler-length-nil": {
			fromSchemaHandler(nil), "column [V]: FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"schema-handler-length-zero": {
			fromSchemaHandler(common.ToPtr(int32(0))), "column [V]: FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"schema-handler-length-negative": {
			fromSchemaHandler(common.ToPtr(int32(-1))), "column [V]: FIXED_LEN_BYTE_ARRAY requires a positive length, got -1",
		},
		"json-schema-length-given": {
			fromJSONSchema("name=V, type=FIXED_LEN_BYTE_ARRAY, length=4"), "",
		},
		"json-schema-length-omitted": {
			fromJSONSchema("name=V, type=FIXED_LEN_BYTE_ARRAY"), "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"json-writer-length-given": {
			fromJSONWriter("name=V, type=FIXED_LEN_BYTE_ARRAY, length=4"), "",
		},
		"json-writer-length-omitted": {
			fromJSONWriter("name=V, type=FIXED_LEN_BYTE_ARRAY"), "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"csv-writer-length-given": {
			fromCSVWriter("name=V, type=FIXED_LEN_BYTE_ARRAY, length=4"), "",
		},
		"csv-writer-length-omitted": {
			fromCSVWriter("name=V, type=FIXED_LEN_BYTE_ARRAY"), "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := tc.newWriter()
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func TestValidateSchemaForWrite_SetSchemaHandlerFromJSON(t *testing.T) {
	testCases := map[string]struct {
		tag    string
		errMsg string
	}{
		"length-given": {
			"name=V, type=FIXED_LEN_BYTE_ARRAY, length=4", "",
		},
		"length-omitted": {
			"name=V, type=FIXED_LEN_BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pw, _, err := createTestParquetWriter(nil, WithNP(1))
			require.NoError(t, err)

			err = pw.SetSchemaHandlerFromJSON(`{"Tag": "name=parquet-go-root", "Fields": [{"Tag": "` + tc.tag + `"}]}`)
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func TestValidateSchemaForWrite_AnnotatedRoot(t *testing.T) {
	fields := []*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(1)), LogicalType: &format.LogicalType{MAP: format.NewMapType()}},
		{Name: "key_value", RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED), NumChildren: common.ToPtr(int32(1))},
		{Name: "key", Type: common.ToPtr(format.Type_INT32), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
	}
	_, err := NewParquetWriter(t.Context(), new(bytes.Buffer), fields)
	require.ErrorContains(t, err, "the root cannot carry an annotation")
}

func TestValidateSchemaForWrite_NoSchemaHandler(t *testing.T) {
	pw := new(ParquetWriter)
	require.NoError(t, pw.validateSchemaForWrite())
}

func TestValidateSchemaForWrite_ColumnPathFallback(t *testing.T) {
	// A schema handler carrying no index map still names the column in the error.
	pw := &ParquetWriter{
		SchemaHandler: &schema.SchemaHandler{
			SchemaElements: flbaSchemaList(common.ToPtr(int32(0))),
		},
	}
	err := pw.validateSchemaForWrite()
	require.Error(t, err)
	require.Contains(t, err.Error(), "column [V]: FIXED_LEN_BYTE_ARRAY requires a positive length, got 0")
}

func TestValidateValueEncodings(t *testing.T) {
	type boolDict struct {
		Value bool `parquet:"name=value, type=BOOLEAN, encoding=RLE_DICTIONARY"`
	}
	type int32Dict struct {
		Value int32 `parquet:"name=value, type=INT32, encoding=RLE_DICTIONARY"`
	}
	type boolBitPacked struct {
		Value bool `parquet:"name=value, type=BOOLEAN, encoding=BIT_PACKED"`
	}
	type boolRLE struct {
		Value bool `parquet:"name=value, type=BOOLEAN, encoding=RLE"`
	}
	jsonSchema := func(tag string) string {
		return `{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "` + tag + `"}]}`
	}

	testCases := map[string]struct {
		newWriter func(w io.Writer) error
		errMsg    string
	}{
		"struct-rle-dictionary": {
			newWriter: func(w io.Writer) error {
				_, err := NewParquetWriter(context.Background(), w, new(boolDict), WithNP(1))
				return err
			},
			errMsg: "column [value]: dictionary encoding is not supported for BOOLEAN",
		},
		"struct-int32-dictionary-allowed": {
			newWriter: func(w io.Writer) error {
				_, err := NewParquetWriter(context.Background(), w, new(int32Dict), WithNP(1))
				return err
			},
		},
		"json-schema-string-plain-dictionary": {
			newWriter: func(w io.Writer) error {
				_, err := NewParquetWriter(context.Background(), w, jsonSchema("name=value, type=BOOLEAN, encoding=PLAIN_DICTIONARY"), WithNP(1))
				return err
			},
			errMsg: "dictionary encoding is not supported for BOOLEAN",
		},
		"json-writer": {
			newWriter: func(w io.Writer) error {
				_, err := NewJSONWriter(context.Background(), jsonSchema("name=value, type=BOOLEAN, encoding=RLE_DICTIONARY"), w, WithNP(1))
				return err
			},
			errMsg: "dictionary encoding is not supported for BOOLEAN",
		},
		"csv-writer": {
			newWriter: func(w io.Writer) error {
				_, err := NewCSVWriter(context.Background(), []string{"name=value, type=BOOLEAN, encoding=RLE_DICTIONARY"}, w, WithNP(1))
				return err
			},
			errMsg: "dictionary encoding is not supported for BOOLEAN",
		},
		"struct-bit-packed": {
			newWriter: func(w io.Writer) error {
				_, err := NewParquetWriter(context.Background(), w, new(boolBitPacked), WithNP(1))
				return err
			},
			errMsg: "column [value]: BIT_PACKED encoding is not supported for writes",
		},
		"struct-rle-allowed": {
			newWriter: func(w io.Writer) error {
				_, err := NewParquetWriter(context.Background(), w, new(boolRLE), WithNP(1))
				return err
			},
		},
		"json-writer-bit-packed": {
			newWriter: func(w io.Writer) error {
				_, err := NewJSONWriter(context.Background(), jsonSchema("name=value, type=BOOLEAN, encoding=BIT_PACKED"), w, WithNP(1))
				return err
			},
			errMsg: "BIT_PACKED encoding is not supported for writes",
		},
		"csv-writer-bit-packed": {
			newWriter: func(w io.Writer) error {
				_, err := NewCSVWriter(context.Background(), []string{"name=value, type=BOOLEAN, encoding=BIT_PACKED"}, w, WithNP(1))
				return err
			},
			errMsg: "BIT_PACKED encoding is not supported for writes",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			err := tc.newWriter(&buf)
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
			require.Zero(t, buf.Len())
		})
	}
}

func TestValidateValueEncodings_SetSchemaHandlerFromJSON(t *testing.T) {
	pw := &ParquetWriter{Footer: &WriterFooter{}}
	err := pw.SetSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=value, type=BOOLEAN, encoding=RLE_DICTIONARY"}]}`)
	require.Error(t, err)
	require.Contains(t, err.Error(), "dictionary encoding is not supported for BOOLEAN")
}

func TestValidateValueEncodings_MissingInfos(t *testing.T) {
	elements := []*format.SchemaElement{
		{Name: "parquet_go_root", NumChildren: common.ToPtr(int32(2))},
		{Name: "a", Type: common.ToPtr(format.Type_BOOLEAN)},
		{Name: "b", Type: common.ToPtr(format.Type_BOOLEAN)},
	}
	pw := &ParquetWriter{SchemaHandler: &schema.SchemaHandler{
		SchemaElements: elements,
		Infos:          []*schema.Tag{{}, nil},
	}}
	require.NoError(t, pw.validateValueEncodings())
}

func TestValidateValueEncodings_BitPackedOnAnyType(t *testing.T) {
	// A hand-built schema skips the tag check that limits BIT_PACKED to BOOLEAN.
	for _, typ := range []format.Type{format.Type_BOOLEAN, format.Type_INT32, format.Type_INT64} {
		t.Run(typ.String(), func(t *testing.T) {
			info := &schema.Tag{}
			info.Encoding = format.Encoding_BIT_PACKED
			pw := &ParquetWriter{SchemaHandler: &schema.SchemaHandler{
				SchemaElements: []*format.SchemaElement{
					{Name: "parquet_go_root", NumChildren: common.ToPtr(int32(1))},
					{Name: "v", Type: common.ToPtr(typ)},
				},
				Infos: []*schema.Tag{{}, info},
			}}
			require.ErrorContains(t, pw.validateValueEncodings(), "column [v]: BIT_PACKED encoding is not supported for writes")
		})
	}
}

func TestValidateSchemaForWrite_DuplicateColumnNames(t *testing.T) {
	type row struct {
		A int64  `parquet:"name=value, type=INT64"`
		B string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	schemaList := []*format.SchemaElement{
		{Name: "parquet_go_root", NumChildren: common.ToPtr(int32(2))},
		{Name: "value", Type: common.ToPtr(format.Type_INT32), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
		{Name: "value", Type: common.ToPtr(format.Type_INT64), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
	}

	sh, err := schema.NewSchemaHandlerFromSchemaList(schemaList)
	require.NoError(t, err)
	testCases := map[string]any{
		"struct":         new(row),
		"schema-list":    schemaList,
		"schema-handler": sh,
	}
	for name, obj := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := NewParquetWriter(context.Background(), &buf, obj, WithNP(1))
			require.Error(t, err)
			require.Contains(t, err.Error(), `duplicate column name "value"`)
			require.Zero(t, buf.Len())
		})
	}
}

func TestValidateOptionalFields(t *testing.T) {
	type inner struct {
		V string `parquet:"name=v, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	}
	type innerOK struct {
		V *string `parquet:"name=v, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	}

	testCases := map[string]struct {
		obj    any
		errMsg string
	}{
		"string": {new(struct {
			V string `parquet:"name=v, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got string"},
		"bool": {new(struct {
			V bool `parquet:"name=v, type=BOOLEAN, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got bool"},
		"int64": {new(struct {
			V int64 `parquet:"name=v, type=INT64, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got int64"},
		"byte-slice": {new(struct {
			V []byte `parquet:"name=v, type=BYTE_ARRAY, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got []uint8"},
		"json-raw-message": {new(struct {
			V json.RawMessage `parquet:"name=v, type=BYTE_ARRAY, convertedtype=JSON, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer"},
		"list": {new(struct {
			V []*string `parquet:"name=v, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got []*string"},
		"map": {new(struct {
			V map[string]int32 `parquet:"name=v, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got map[string]int32"},
		"struct": {new(struct {
			V innerOK `parquet:"name=v, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got writer.innerOK"},
		"interface-scalar": {new(struct {
			V any `parquet:"name=v, type=INT32, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got interface {}"},
		"interface-byte-array": {new(struct {
			V any `parquet:"name=v, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
		}), "field [v]: OPTIONAL requires a pointer, got interface {}"},
		"nested-in-pointer-struct": {new(struct {
			S *inner `parquet:"name=s"`
		}), "field [s.v]: OPTIONAL requires a pointer"},
		"nested-in-list": {new(struct {
			L []inner `parquet:"name=l, type=LIST"`
		}), "field [l.v]: OPTIONAL requires a pointer"},
		"nested-in-repeated": {new(struct {
			L []inner `parquet:"name=l, repetitiontype=REPEATED"`
		}), "field [l.v]: OPTIONAL requires a pointer"},
		"nested-in-map-value": {new(struct {
			M map[string]inner `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8"`
		}), "field [m.v]: OPTIONAL requires a pointer"},
		"pointers": {new(struct {
			S  *string           `parquet:"name=s, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
			B  *[]byte           `parquet:"name=b, type=BYTE_ARRAY, repetitiontype=OPTIONAL"`
			L  *[]*string        `parquet:"name=l, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, repetitiontype=OPTIONAL"`
			In *innerOK          `parquet:"name=in"`
			LS []innerOK         `parquet:"name=ls, type=LIST"`
			M  map[string]*int32 `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		}), ""},
		"variant-interface": {new(struct {
			V    any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
			Skip string
		}), ""},
		"required-and-repeated": {new(struct {
			R  string   `parquet:"name=r, type=BYTE_ARRAY, convertedtype=UTF8"`
			RP []string `parquet:"name=rp, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REPEATED"`
			I  int32    `parquet:"name=i, type=INT32"`
		}), ""},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := NewParquetWriter(context.Background(), &buf, tc.obj, WithNP(1))
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
			require.Zero(t, buf.Len())
		})
	}
}

func TestValidateOptionalFields_BadTag(t *testing.T) {
	type row struct {
		V *int32 `parquet:"name=v, type=INT32, repetitiontype=SOMETIMES"`
	}
	err := validateOptionalFields(reflect.TypeOf(new(row)), nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "parse tag for field V")
}

func TestValidateOptionalFields_AcceptedRoundTrip(t *testing.T) {
	type inner struct {
		A int32 `parquet:"name=a, type=INT32"`
	}
	type row struct {
		B *[]byte           `parquet:"name=b, type=BYTE_ARRAY, repetitiontype=OPTIONAL"`
		J *json.RawMessage  `parquet:"name=j, type=BYTE_ARRAY, convertedtype=JSON, repetitiontype=OPTIONAL"`
		L *[]*string        `parquet:"name=l, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, repetitiontype=OPTIONAL"`
		M *map[string]int32 `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, repetitiontype=OPTIONAL"`
		S *inner            `parquet:"name=s, repetitiontype=OPTIONAL"`
		V any               `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	b, j, h := []byte("blob"), json.RawMessage(`{"k":1}`), "hello"
	l, m := []*string{&h, nil}, map[string]int32{"k": 3}
	eb, ej, el, em := []byte{}, json.RawMessage{}, []*string{}, map[string]int32{}
	in := []row{
		{B: &b, J: &j, L: &l, M: &m, S: &inner{A: 4}, V: "v"},
		{B: &eb, J: &ej, L: &el, M: &em, S: &inner{}},
		{},
	}

	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := NewParquetWriter(ctx, &buf, new(row), WithNP(1))
	require.NoError(t, err)
	for _, r := range in {
		require.NoError(t, pw.Write(ctx, r))
	}
	require.NoError(t, pw.WriteStop(ctx))

	pr, err := reader.NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())), new(row), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(ctx) }()
	rows := make([]row, len(in))
	require.NoError(t, pr.Read(ctx, &rows))
	require.Equal(t, in, rows)
}

type (
	variantTree    []variantTree
	variantMap     map[string]variantMap
	variantPointer *variantPointer
	// variantSliceOfMaps reaches itself only through variantMapOfSlices.
	variantSliceOfMaps []variantMapOfSlices
	variantMapOfSlices map[string]variantSliceOfMaps
)

// TestValidateOptionalFieldsRecursiveVariant pins that a recursive type the schema writes whole, as a VARIANT, does not loop the check.
func TestValidateOptionalFieldsRecursiveVariant(t *testing.T) {
	for name, obj := range map[string]any{
		"slice": new(struct {
			V variantTree `parquet:"name=v, type=VARIANT"`
		}),
		"map": new(struct {
			V variantMap `parquet:"name=v, type=VARIANT"`
		}),
		"pointer": new(struct {
			V variantPointer `parquet:"name=v, type=VARIANT"`
		}),
		"indirect": new(struct {
			V variantSliceOfMaps `parquet:"name=v, type=VARIANT"`
		}),
		"list of variants": new(struct {
			V variantTree `parquet:"name=v, type=LIST, valuetype=VARIANT"`
		}),
		"map of variants": new(struct {
			V variantMap `parquet:"name=v, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
		}),
	} {
		t.Run(name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, _, err := createTestParquetWriter(obj, WithNP(1))
				done <- err
			}()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("writer construction did not return")
			}
		})
	}
}

func TestWriterAnnotationCompatibility(t *testing.T) {
	ctx := t.Context()
	for _, leaf := range []*format.SchemaElement{
		{Name: "x", Type: common.ToPtr(format.Type_INT32), LogicalType: &format.LogicalType{STRING: format.NewStringType()}},
		{Name: "x", Type: common.ToPtr(format.Type_INT32), ConvertedType: common.ToPtr(format.ConvertedType_UTF8)},
	} {
		fields := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, leaf}
		sh, err := schema.NewSchemaHandlerFromSchemaList(fields)
		require.NoError(t, err)
		for _, input := range []any{fields, sh} {
			var buf bytes.Buffer
			_, err := NewParquetWriter(ctx, &buf, input)
			require.ErrorContains(t, err, "BYTE_ARRAY")
			require.Zero(t, buf.Len())
		}
	}
}

func TestRejectInvalidIntegerWidths(t *testing.T) {
	for _, tc := range []struct {
		physical format.Type
		width    int8
	}{{format.Type_INT32, 7}, {format.Type_INT64, 48}} {
		var buf bytes.Buffer
		fields := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, {Name: "x", Type: &tc.physical, LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: tc.width}}}}
		_, err := NewParquetWriter(t.Context(), &buf, fields)
		require.ErrorContains(t, err, "invalid INTEGER bit width")
		require.Zero(t, buf.Len())
	}
}

func TestWriterRejectsInvalidLeafTypes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		physical *format.Type
		message  string
	}{
		{"missing", nil, "missing physical type"},
		{"unknown", common.ToPtr(format.Type(999)), "unknown physical type 999"},
		{"negative", common.ToPtr(format.Type(-1)), "unknown physical type -1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fields := []*format.SchemaElement{
				{Name: "root", NumChildren: common.ToPtr(int32(1))},
				{Name: "value", Type: tc.physical},
			}
			sh, err := schema.NewSchemaHandlerFromSchemaList(fields)
			require.NoError(t, err)
			for _, input := range []any{fields, sh} {
				var buf bytes.Buffer
				_, err := NewParquetWriter(ctx, &buf, input)
				require.ErrorContains(t, err, tc.message)
				require.Zero(t, buf.Len())
			}
		})
	}
}
