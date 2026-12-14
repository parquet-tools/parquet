package parquet_test

import (
	"bytes"
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/source/buffer"
)

type testRow struct {
	ID   int64  `parquet:"name=id, type=INT64"`
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func TestRootReaderAndWriterWrappers(t *testing.T) {
	ctx := context.Background()

	// Exercise ParquetWriter (from ParquetFileWriter and io.Writer) and all WriterOptions.
	bf := buffer.NewBufferWriter()
	key := []byte("0123456789012345")
	kr := func([]byte) ([]byte, error) { return key, nil }

	pw, err := parquet.NewParquetWriter(
		ctx, bf, new(testRow),
		nil,
		parquet.WithNP(2),
		parquet.WithPageSize(1024),
		parquet.WithRowGroupSize(1024*1024),
		parquet.WithMaxDictionarySize(1024),
		parquet.WithBinaryMinMaxTruncateLength(32),
		parquet.WithCompressionCodec(format.CompressionCodec_GZIP),
		parquet.WithCompressionLevel(format.CompressionCodec_GZIP, 1),
		parquet.WithDataPageVersion(1),
		parquet.WithWriteCRC(true),
		parquet.WithRowCopy(true),
		parquet.WithEnforceUTF8(true),
		parquet.WithValueMode(parquet.ValueModeInterpreted),
		parquet.WithSortingColumns(&format.SortingColumn{ColumnIdx: 0}),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, testRow{ID: 1, Name: "alice"}))
	require.NoError(t, pw.WriteStop(ctx))

	// Exercise encryption options via NewParquetWriterFromWriter.
	var encBuf bytes.Buffer
	epw, err := parquet.NewParquetWriterFromWriter(
		ctx, &encBuf, new(testRow),
		parquet.WithEncryption(parquet.EncryptionConfig{FooterKey: key}),
		parquet.WithFooterKey(key, []byte("kf")),
		parquet.WithFooterKeyMetadata([]byte("kf")),
		parquet.WithKeyRetriever(kr),
		parquet.WithAADPrefix([]byte("aad")),
		parquet.WithAADFileUnique([]byte("123456789012")),
		parquet.WithSupplyAADPrefix(true),
		parquet.WithPlaintextFooter(false),
		parquet.WithEncryptionAlgorithm(parquet.EncryptionAESGCMV1),
		parquet.WithColumnEncrypted("name", parquet.ColumnFooterKey()),
	)
	require.NoError(t, err)
	require.NoError(t, epw.Write(ctx, testRow{ID: 2, Name: "secret"}))
	require.NoError(t, epw.WriteStop(ctx))

	// Exercise Reader and all ReaderOptions.
	pr, err := parquet.NewReader[testRow](
		ctx, buffer.NewBufferReaderFromBytesNoAlloc(bf.Bytes()),
		nil,
		parquet.WithNP(2),
		parquet.WithByteSlices(false),
		parquet.WithCRCMode(parquet.CRCStrict),
		parquet.WithCaseInsensitive(true),
		parquet.WithMaxPageSize(1<<20),
		parquet.WithMaxDecompressedSize(1<<20),
		parquet.WithMaxDecodedBatchBytes(1<<20),
		parquet.WithRequireEncryption(false),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.CloseContext(ctx)) }()

	rows := make([]testRow, 1)
	n, err := pr.Read(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, []testRow{{ID: 1, Name: "alice"}}, rows)

	// Encrypted read exercising WithFooterKey, WithKeyRetriever, WithAADPrefix, WithColumnKey.
	epr, err := parquet.NewReader[testRow](
		ctx, buffer.NewBufferReaderFromBytesNoAlloc(encBuf.Bytes()),
		parquet.WithFooterKey(key),
		parquet.WithKeyRetriever(nil),
		parquet.WithKeyRetriever(kr),
		parquet.WithAADPrefix([]byte("aad")),
		parquet.WithColumnKey("name", key),
		parquet.WithRequireEncryption(true),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, epr.CloseContext(ctx)) }()
	encRows := make([]testRow, 1)
	n, err = epr.Read(ctx, encRows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, []testRow{{ID: 2, Name: "secret"}}, encRows)

	// Column reader wrapper.
	cr, err := parquet.NewColumnReader(ctx, buffer.NewBufferReaderFromBytesNoAlloc(bf.Bytes()), parquet.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.CloseContext(ctx)) }()
	vals, _, _, err := cr.ReadColumnByIndex(ctx, 0, 1)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, vals)

	// ConvertToJSONFriendly wrapper.
	converted, err := parquet.ConvertToJSONFriendly(
		rows, pr.Schema(),
		nil,
		parquet.WithGeospatialConfig(parquet.NewGeospatialConfig()),
		parquet.WithEnforceUTF8(true),
	)
	require.NoError(t, err)
	require.NotNil(t, converted)

	// CSVWriter and JSONWriter wrappers (both ParquetFileWriter and io.Writer forms).
	strPtr := func(s string) *string { return &s }
	md := []string{"name=id, type=INT64", "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}
	csvBF := buffer.NewBufferWriter()
	cw, err := parquet.NewCSVWriter(ctx, md, csvBF, parquet.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, cw.WriteString(ctx, []*string{strPtr("1"), strPtr("a")}))
	require.NoError(t, cw.WriteStop(ctx))

	var csvOut bytes.Buffer
	cw2, err := parquet.NewCSVWriterFromWriter(ctx, md, &csvOut, parquet.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, cw2.WriteString(ctx, []*string{strPtr("2"), strPtr("b")}))
	require.NoError(t, cw2.WriteStop(ctx))

	jsonSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`
	jsonBF := buffer.NewBufferWriter()
	jw, err := parquet.NewJSONWriter(ctx, jsonSchema, jsonBF, parquet.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, jw.Write(ctx, `{"id":1,"name":"a"}`))
	require.NoError(t, jw.WriteStop(ctx))

	var jsonOut bytes.Buffer
	jw2, err := parquet.NewJSONWriterFromWriter(ctx, jsonSchema, &jsonOut, parquet.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, jw2.Write(ctx, `{"id":2,"name":"b"}`))
	require.NoError(t, jw2.WriteStop(ctx))
}

func TestRootTypesWrappers(t *testing.T) {
	cfg := parquet.NewValueConfig(
		nil,
		parquet.WithValueMode(parquet.ValueModeRaw),
		parquet.WithGeospatialConfig(parquet.DefaultGeospatialConfig()),
		parquet.WithEnforceUTF8(true),
	)
	require.Equal(t, parquet.ValueModeRaw, cfg.Mode)

	pType := format.Type_BYTE_ARRAY
	cType := format.ConvertedType_UTF8
	se := &format.SchemaElement{Name: "s", Type: &pType, ConvertedType: &cType}
	got, err := parquet.ConvertValue("hi", se, parquet.WithValueMode(parquet.ValueModeInterpreted))
	require.NoError(t, err)
	require.Equal(t, "hi", got)

	iType := format.Type_INT32
	v, err := parquet.StrToParquetTypeWithLogical("42", &iType, nil, nil, 0, 0, parquet.WithValueMode(parquet.ValueModeInterpreted))
	require.NoError(t, err)
	require.Equal(t, int32(42), v)

	jv, err := parquet.JSONTypeToParquetTypeWithLogical(reflect.ValueOf(float64(7)), &iType, nil, nil, 0, 0, parquet.WithValueMode(parquet.ValueModeInterpreted))
	require.NoError(t, err)
	require.Equal(t, int32(7), jv)

	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	rawINT96 := parquet.TimeToINT96(now)
	decoded, err := parquet.DecodeINT96(rawINT96)
	require.NoError(t, err)
	require.True(t, decoded.Equal(now))

	require.Equal(t, "1.23", parquet.FormatDecimalBytes([]byte{0x7b}, 4, 2))
	require.Equal(t, "0.000 sec", parquet.FormatInterval(make([]byte, 12)))
}
