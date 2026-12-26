package parquet_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

type testRow struct {
	ID   int64  `parquet:"name=id, type=INT64"`
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func TestRootReaderAndWriterWrappers(t *testing.T) {
	ctx := context.Background()

	// Exercise Writer and all WriterOptions.
	bf := &bytes.Buffer{}
	key := []byte("0123456789012345")
	kr := func(context.Context, []byte) ([]byte, error) { return key, nil }

	pw, err := parquet.NewWriter[testRow](
		ctx, bf,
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
		parquet.WithEnforceUTF8(true),
		parquet.WithValueMode(parquet.ValueModeInterpreted),
		parquet.WithSortingColumns(&format.SortingColumn{ColumnIdx: 0}),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, testRow{ID: 1, Name: "alice"}))
	require.NoError(t, pw.CloseContext(ctx))

	// Exercise encryption options via NewWriter.
	var encBuf bytes.Buffer
	epw, err := parquet.NewWriter[testRow](
		ctx, &encBuf,
		parquet.WithEncryption(parquet.EncryptionConfig{FooterKey: key}),
		parquet.WithFooterKey(key, []byte("kf")),
		parquet.WithFooterKeyMetadata([]byte("kf")),
		parquet.WithKeyRetriever(kr),
		parquet.WithAADPrefix([]byte("aad")),
		parquet.WithAADFileUnique([]byte("123456789012")),
		parquet.WithSupplyAADPrefix(true),
		parquet.WithPlaintextFooter(false),
		parquet.WithEncryptionAlgorithm(parquet.EncryptionAESGCMV1),
		parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnFooterKey()),
	)
	require.NoError(t, err)
	require.NoError(t, epw.Write(ctx, testRow{ID: 2, Name: "secret"}))
	require.NoError(t, epw.CloseContext(ctx))

	// Exercise Reader and all ReaderOptions.
	pr, err := parquet.NewReader[testRow](
		ctx, bytes.NewReader(bf.Bytes()), int64(len(bf.Bytes())),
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
	require.Equal(t, int64(1), n)
	require.Equal(t, []testRow{{ID: 1, Name: "alice"}}, rows)

	// Encrypted read exercising WithFooterKey, WithKeyRetriever, WithAADPrefix, WithColumnKey.
	epr, err := parquet.NewReader[testRow](
		ctx, bytes.NewReader(encBuf.Bytes()), int64(len(encBuf.Bytes())),
		parquet.WithFooterKey(key),
		parquet.WithKeyRetriever(nil),
		parquet.WithKeyRetriever(kr),
		parquet.WithAADPrefix([]byte("aad")),
		parquet.WithColumnKey(parquet.ColumnPath{"name"}, key),
		parquet.WithRequireEncryption(true),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, epr.CloseContext(ctx)) }()
	encRows := make([]testRow, 1)
	n, err = epr.Read(ctx, encRows)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.Equal(t, []testRow{{ID: 2, Name: "secret"}}, encRows)

	// Column reader wrapper.
	cr, err := parquet.NewColumnReader(ctx, bytes.NewReader(bf.Bytes()), int64(len(bf.Bytes())), parquet.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.CloseContext(ctx)) }()
	vals, _, _, err := cr.ReadColumn(ctx, leafAt(cr.Schema(), 0), 1)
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

	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	rawINT96 := parquet.TimeToINT96(now)
	decoded, err := parquet.DecodeINT96(rawINT96)
	require.NoError(t, err)
	require.True(t, decoded.Equal(now))

	decimalText, err := parquet.FormatDecimalBytes([]byte{0x7b}, 4, 2)
	require.NoError(t, err)
	require.Equal(t, "1.23", decimalText)
	intervalText, err := parquet.FormatInterval(make([]byte, 12))
	require.NoError(t, err)
	require.Equal(t, "0.000 sec", intervalText)
}

func TestPlatformSizedIntegerRowFields(t *testing.T) {
	type fixed struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}
	type native struct {
		ID int `parquet:"name=id, type=INT64"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	_, err := parquet.NewWriter[native](ctx, &buf)
	require.ErrorContains(t, err, "fixed-width integer")

	w, err := parquet.NewWriter[any](ctx, &buf, parquet.WithSchema(new(fixed)))
	require.NoError(t, err)
	require.ErrorContains(t, w.Write(ctx, native{ID: 1}), "fixed-width integer")
	require.NoError(t, w.Write(ctx, fixed{ID: 1}))
	require.NoError(t, w.Close())

	src := bytes.NewReader(buf.Bytes())
	_, err = parquet.NewReader[native](ctx, src, src.Size())
	require.ErrorContains(t, err, "fixed-width integer")
	r, err := parquet.NewReader[native](ctx, src, src.Size(), parquet.WithSchema(new(fixed)))
	require.NoError(t, err)
	_, err = r.Read(ctx, make([]native, 1))
	require.ErrorContains(t, err, "fixed-width integer")
	require.NoError(t, r.Close())
}

func TestRejectBinaryStringFields(t *testing.T) {
	type named string
	type binaryRow struct {
		V []byte `parquet:"name=v,type=BYTE_ARRAY"`
	}
	type stringRow struct {
		V string `parquet:"name=v,type=BYTE_ARRAY"`
	}
	type textRow struct {
		V string `parquet:"name=v,type=BYTE_ARRAY,convertedtype=UTF8"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[binaryRow](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, binaryRow{[]byte("abc")}))
	require.NoError(t, w.Close())
	for _, tc := range []struct {
		name string
		obj  any
	}{
		{"raw", new(stringRow)},
		{"fixed", new(struct {
			V *named `parquet:"name=v,type=FIXED_LEN_BYTE_ARRAY,length=3"`
		})},
		{"int96", new(struct {
			V string `parquet:"name=v,type=INT96"`
		})},
		{"bson", new(struct {
			V string `parquet:"name=v,type=BYTE_ARRAY,logicaltype=BSON"`
		})},
		{"list", new(struct {
			V []string `parquet:"name=v,type=LIST,valuetype=BYTE_ARRAY"`
		})},
		{"map", new(struct {
			V map[int32]string `parquet:"name=v,type=MAP,keytype=INT32,valuetype=BYTE_ARRAY"`
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parquet.NewWriter[any](ctx, new(bytes.Buffer), parquet.WithSchema(tc.obj))
			require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
			require.ErrorContains(t, err, "use []byte")
			_, err = parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.WithSchema(tc.obj))
			require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
			require.ErrorContains(t, err, "use []byte")
		})
	}
	t.Run("schema override", func(t *testing.T) {
		override := parquet.WithSchema(new(binaryRow))
		bad, err := parquet.NewWriter[stringRow](ctx, new(bytes.Buffer), override)
		require.NoError(t, err)
		require.ErrorContains(t, bad.Write(ctx, stringRow{"abc"}), "use []byte")
		r, err := parquet.NewReader[stringRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), override)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		_, err = r.Read(ctx, make([]stringRow, 1))
		require.ErrorContains(t, err, "use []byte")
	})
	t.Run("file annotation", func(t *testing.T) {
		r, err := parquet.NewReader[textRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err == nil {
			defer func() { require.NoError(t, r.Close()) }()
			_, err = r.Read(ctx, make([]textRow, 1))
		}
		require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	})
}

func TestTextAnnotations(t *testing.T) {
	type status string
	type row struct {
		Document string `parquet:"name=document,type=BYTE_ARRAY,logicaltype=JSON,encoding=RLE_DICTIONARY"`
		State    status `parquet:"name=state,type=BYTE_ARRAY,convertedtype=ENUM,encoding=RLE_DICTIONARY"`
	}
	ctx := t.Context()
	want := row{`{ "n": 1.00 }`, "READY"}
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, want))
	require.NoError(t, w.Close())
	size := int64(buf.Len())
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), size)
	require.NoError(t, err)
	got := make([]row, 1)
	_, err = r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, want, got[0])
	require.NoError(t, r.Close())
	for _, tc := range []struct {
		name   string
		opts   []parquet.ReaderOption
		values []any
	}{
		{"default", nil, []any{want.Document, string(want.State)}},
		{"byte slices", []parquet.ReaderOption{parquet.WithByteSlices(true)}, []any{[]byte(want.Document), []byte(want.State)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), size, tc.opts...)
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			data := make([]any, 1)
			_, err = rows.Read(ctx, data)
			require.NoError(t, err)
			columns, err := parquet.NewColumnReader(ctx, bytes.NewReader(buf.Bytes()), size, tc.opts...)
			require.NoError(t, err)
			defer func() { require.NoError(t, columns.Close()) }()
			for i, value := range tc.values {
				require.Equal(t, value, reflect.ValueOf(data[0]).Field(i).Interface())
				values, _, _, err := columns.ReadColumn(ctx, leafAt(columns.Schema(), int64(i)), 1)
				require.NoError(t, err)
				require.Equal(t, []any{value}, values)
				dict, err := columns.ReadDictionaryPageValues(ctx, 0, int32(i))
				require.NoError(t, err)
				require.Equal(t, []any{value}, dict)
				footer := columns.Footer()
				lo, hi, err := columns.DecodeStatisticsMinMax(footer.Schema[i+1], footer.RowGroups[0].Columns[i].MetaData.Statistics)
				require.NoError(t, err)
				require.Equal(t, value, lo)
				require.Equal(t, value, hi)
			}
		})
	}
}

func TestCompositeBinaryMapKey(t *testing.T) {
	type nested struct {
		Code string `parquet:"name=code,type=FIXED_LEN_BYTE_ARRAY,length=2"`
	}
	type key struct {
		ID     string `parquet:"name=id,type=BYTE_ARRAY"`
		Nested nested `parquet:"name=nested"`
	}
	type row struct {
		Entries map[key][]byte `parquet:"name=entries,type=MAP,keytype=STRUCT,valuetype=BYTE_ARRAY"`
	}
	type invalidRow struct {
		Entries map[key]nested `parquet:"name=entries,type=MAP,keytype=STRUCT,valuetype=STRUCT"`
	}
	_, err := parquet.NewWriter[invalidRow](t.Context(), &bytes.Buffer{})
	require.ErrorContains(t, err, "field [Code]: FIXED_LEN_BYTE_ARRAY does not accept string")

	want := row{Entries: map[key][]byte{
		{"\x00\xff", nested{"ab"}}:       {1, 2},
		{"\x00\xff", nested{"\xff\x00"}}: {3, 4},
	}}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, want))
	require.NoError(t, w.Close())
	size := int64(buf.Len())
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), size)
	require.NoError(t, err)
	got := make([]row, 1)
	_, err = r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, want, got[0])
	require.NoError(t, r.Close())
	for _, byteSlices := range []bool{false, true} {
		rows, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), size, parquet.WithByteSlices(byteSlices))
		require.NoError(t, err)
		data := make([]any, 1)
		_, err = rows.Read(ctx, data)
		require.NoError(t, err)
		entries := reflect.ValueOf(data[0]).Field(0)
		require.Equal(t, len(want.Entries), entries.Len())
		iter := entries.MapRange()
		for iter.Next() {
			k := iter.Key()
			id := k.Field(0).Interface().(string)
			code := k.Field(1).Field(0).Interface().(string)
			require.Equal(t, want.Entries[key{id, nested{code}}], iter.Value().Interface())
		}
		require.NoError(t, rows.Close())
	}
}

func TestKeyRetrieverDeadline(t *testing.T) {
	key := []byte("0123456789abcdef")
	md := []byte("kms")
	var buf bytes.Buffer
	w, err := parquet.NewWriter[testRow](t.Context(), &buf, parquet.WithFooterKey(key), parquet.WithFooterKeyMetadata(md))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	for _, tc := range []struct {
		name string
		open func(context.Context, parquet.KeyRetriever) error
	}{
		{"reader footer", func(ctx context.Context, get parquet.KeyRetriever) error {
			_, err := parquet.NewReader[testRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.WithKeyRetriever(get))
			return err
		}},
		{"writer footer", func(ctx context.Context, get parquet.KeyRetriever) error {
			_, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{}, parquet.WithFooterKeyMetadata(md), parquet.WithKeyRetriever(get))
			return err
		}},
		{"writer column", func(ctx context.Context, get parquet.KeyRetriever) error {
			_, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{}, parquet.WithFooterKey(key),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKeyByMetadata(md)), parquet.WithKeyRetriever(get))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err := tc.open(ctx, func(lookup context.Context, metadata []byte) ([]byte, error) {
					require.Equal(t, md, metadata)
					require.Same(t, ctx, lookup)
					<-lookup.Done()
					return nil, lookup.Err()
				})
				require.ErrorIs(t, err, context.DeadlineExceeded)
			})
		})
	}
}

func TestEncryptionOptionsCopyAtCall(t *testing.T) {
	footerKey, footerID := []byte("0123456789abcdef"), []byte("footer-id")
	retriever := func(_ context.Context, metadata []byte) ([]byte, error) {
		if !bytes.Equal(metadata, footerID) {
			return nil, errors.New("unknown footer key metadata")
		}
		return bytes.Clone(footerKey), nil
	}
	// keys holds one side's copy of every byte argument.
	type keys struct{ footer, footerID, column, prefix, fileUnique []byte }
	fresh := func() keys {
		return keys{bytes.Clone(footerKey), bytes.Clone(footerID), []byte("fedcba9876543210"), []byte("prefix"), []byte("file-unique1")}
	}
	scribble := func(k keys, c byte) {
		for _, b := range [][]byte{k.footer, k.footerID, k.column, k.prefix, k.fileUnique} {
			b[0] = c
		}
	}
	tests := []struct {
		name   string
		writer func(keys) []parquet.WriterOption
		reader func(keys) []parquet.ReaderOption
	}{
		{
			"footer key",
			func(k keys) []parquet.WriterOption { return []parquet.WriterOption{parquet.WithFooterKey(k.footer)} },
			func(k keys) []parquet.ReaderOption { return []parquet.ReaderOption{parquet.WithFooterKey(k.footer)} },
		},
		{
			"encryption config",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithEncryption(parquet.EncryptionConfig{FooterKey: k.footer})}
			},
			func(k keys) []parquet.ReaderOption { return []parquet.ReaderOption{parquet.WithFooterKey(k.footer)} },
		},
		{
			"footer key metadata",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithFooterKeyMetadata(k.footerID), parquet.WithKeyRetriever(retriever)}
			},
			func(keys) []parquet.ReaderOption { return []parquet.ReaderOption{parquet.WithKeyRetriever(retriever)} },
		},
		{
			"supplied AAD prefix",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithFooterKey(k.footer), parquet.WithAADPrefix(k.prefix), parquet.WithSupplyAADPrefix(true)}
			},
			func(k keys) []parquet.ReaderOption {
				return []parquet.ReaderOption{parquet.WithFooterKey(k.footer), parquet.WithAADPrefix(k.prefix)}
			},
		},
		{
			"column key",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithFooterKey(k.footer), parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKey(k.column))}
			},
			func(k keys) []parquet.ReaderOption {
				return []parquet.ReaderOption{parquet.WithFooterKey(k.footer), parquet.WithColumnKey(parquet.ColumnPath{"name"}, k.column)}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Each side changes its bytes differently once its options exist, so a late copy fails the round trip.
			w := fresh()
			writerOpts := append(tc.writer(w), parquet.WithAADFileUnique(w.fileUnique))
			scribble(w, 'X')
			var buf bytes.Buffer
			pw, err := parquet.NewWriter[testRow](t.Context(), &buf, writerOpts...)
			require.NoError(t, err)
			require.NoError(t, pw.Write(t.Context(), testRow{ID: 1, Name: "a"}))
			require.NoError(t, pw.Close())

			r := fresh()
			readerOpts := tc.reader(r)
			scribble(r, 'Y')
			pr, err := parquet.NewReader[testRow](t.Context(), bytes.NewReader(buf.Bytes()), int64(buf.Len()), readerOpts...)
			require.NoError(t, err)
			rows := make([]testRow, 2)
			n, err := pr.Read(t.Context(), rows)
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, []testRow{{ID: 1, Name: "a"}}, rows[:n])
			require.Equal(t, []byte("file-unique1"), pr.FileCryptoMetaData().GetEncryptionAlgorithm().GetAES_GCM_V1().GetAadFileUnique())
			require.NoError(t, pr.Close())
		})
	}
}

func TestEnforceUTF8Rows(t *testing.T) {
	type row struct {
		Raw  []byte `parquet:"name=raw,type=BYTE_ARRAY,encoding=RLE_DICTIONARY"`
		Text string `parquet:"name=text,type=BYTE_ARRAY,convertedtype=UTF8,encoding=RLE_DICTIONARY"`
	}
	ctx := t.Context()
	bad := row{[]byte{0xff}, "\xff"}
	good := row{[]byte{0xfe, 0}, "世界"}
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf, parquet.WithEnforceUTF8(true))
	require.NoError(t, err)
	require.ErrorIs(t, w.Write(ctx, bad), parquet.ErrUnrenderable)
	require.NoError(t, w.Write(ctx, good))
	require.NoError(t, w.Close())
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.WithEnforceUTF8(true))
	require.NoError(t, err)
	got := make([]row, 1)
	_, err = r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, good, got[0])
	require.Equal(t, int64(1), r.Footer().NumRows)
	require.NoError(t, r.Close())
}

func TestEnforceUTF8Read(t *testing.T) {
	type row struct {
		Text string `parquet:"name=text,type=BYTE_ARRAY,convertedtype=UTF8,encoding=RLE_DICTIONARY"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, row{"\xff"}))
	require.NoError(t, w.Close())
	size := int64(buf.Len())
	opts := []parquet.ReaderOption{parquet.WithEnforceUTF8(true), parquet.WithByteSlices(true)}
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), size, opts...)
	require.NoError(t, err)
	_, err = r.Read(ctx, make([]row, 1))
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	require.NoError(t, r.Close())
	c, err := parquet.NewColumnReader(ctx, bytes.NewReader(buf.Bytes()), size, opts...)
	require.NoError(t, err)
	_, _, _, err = c.ReadColumn(ctx, leafAt(c.Schema(), 0), 1)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	_, err = c.ReadDictionaryPageValues(ctx, 0, 0)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	_, _, err = c.DecodeStatisticsMinMax(c.Footer().Schema[1], c.Footer().RowGroups[0].Columns[0].MetaData.Statistics)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	require.NoError(t, c.Close())
}
