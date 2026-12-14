package parquet_test

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/types"
)

func TestWriterGenericAndOptions(t *testing.T) {
	ctx := context.Background()

	type row struct {
		ID   int64  `parquet:"name=id, type=INT64, encoding=PLAIN"`
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
		Code string `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}

	t.Run("value_pointer_and_any_writers", func(t *testing.T) {
		var buf bytes.Buffer
		w, err := parquet.NewWriter[row](
			ctx, &buf,
			parquet.WithNP(2),
			parquet.WithPageSize(parquet.DefaultPageSize),
			parquet.WithRowGroupSize(parquet.DefaultRowGroupSize),
			parquet.WithWriteMemoryLimit(1<<20),
			parquet.WithMaxDictionarySize(parquet.DefaultMaxDictionarySize),
			parquet.WithBinaryMinMaxTruncateLength(16),
			parquet.WithCompressionCodec(format.CompressionCodec_ZSTD),
			parquet.WithCompressionLevel(format.CompressionCodec_ZSTD, 3),
			parquet.WithDataPageVersion(2),
			parquet.WithWriteCRC(true),
			parquet.WithSortingColumns(&format.SortingColumn{ColumnIdx: 0}),
		)
		require.NoError(t, err)
		require.NotNil(t, w.Footer())
		require.NotNil(t, w.Schema())

		require.NoError(t, w.Write(ctx, row{ID: 1, Name: "alice", Code: "A001"}))
		// Bad row returns *parquet.RowError and writer stays usable.
		err = w.Write(ctx, row{ID: 2, Name: "bad", Code: "X"})
		var rowErr *parquet.RowError
		require.ErrorAs(t, err, &rowErr)
		require.Equal(t, int64(1), rowErr.Row)
		require.Contains(t, rowErr.Error(), "row 1:")
		require.NotNil(t, errors.Unwrap(rowErr))

		require.NoError(t, w.Write(ctx, row{ID: 3, Name: "bob", Code: "B002"}))
		require.NoError(t, w.SetDistinctCount("id", 2))
		require.NoError(t, w.Flush(ctx))
		require.NoError(t, w.Close(ctx))
		require.ErrorIs(t, w.Write(ctx, row{ID: 4, Name: "late", Code: "C003"}), parquet.ErrWriterClosed)

		r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		require.Equal(t, int64(2), r.NumRows())
		require.NotNil(t, r.Footer().RowGroups[0].Columns[0].MetaData.Statistics.DistinctCount)
		require.Equal(t, int64(2), *r.Footer().RowGroups[0].Columns[0].MetaData.Statistics.DistinctCount)

		// Pointer writer & CreateFile.
		path := filepath.Join(t.TempDir(), "ptr.parquet")
		pw, err := parquet.CreateFile[*row](ctx, path, parquet.WithNP(1))
		require.NoError(t, err)
		require.NoError(t, pw.Write(ctx, &row{ID: 10, Name: "ptr", Code: "P010"}))
		require.NoError(t, pw.Close(ctx))
		require.NoError(t, pw.Close(ctx)) // idempotent

		pr, err := parquet.OpenFile[row](ctx, path)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.Close()) }()
		got := make([]row, 1)
		n, err := pr.Read(ctx, got)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, "ptr", got[0].Name)

		// Dynamic any writer with WithSchema and SetSchemaFromJSON.
		jsonSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"}]}`
		var dynBuf bytes.Buffer
		dw, err := parquet.NewWriter[any](ctx, &dynBuf, parquet.WithSchema(jsonSchema))
		require.NoError(t, err)
		require.NoError(t, dw.Write(ctx, map[string]any{"Id": int64(42)}))
		require.NoError(t, dw.Close(ctx))

		var lateBuf bytes.Buffer
		lw, err := parquet.NewWriter[any](ctx, &lateBuf)
		require.NoError(t, err)
		require.NoError(t, lw.SetSchemaFromJSON(jsonSchema))
		require.NoError(t, lw.Write(ctx, map[string]any{"Id": int64(99)}))
		require.NoError(t, lw.Close(ctx))

		// Struct writer with explicit WithSchema override.
		var ovBuf bytes.Buffer
		ow, err := parquet.NewWriter[row](ctx, &ovBuf, parquet.WithSchema(w.Schema()))
		require.NoError(t, err)
		require.NoError(t, ow.Write(ctx, row{ID: 5, Name: "ov", Code: "O005"}))
		require.NoError(t, ow.Close(ctx))
	})

	t.Run("encryption_options", func(t *testing.T) {
		key := []byte("0123456789012345")
		colKey := []byte("1234567890123450")
		aad := []byte("aad")
		unique := []byte("0123456789ab")
		retriever := parquet.KeyRetriever(func(meta []byte) ([]byte, error) {
			if string(meta) == "fk" {
				return key, nil
			}
			return colKey, nil
		})

		var buf1 bytes.Buffer
		w1, err := parquet.NewWriter[row](
			ctx, &buf1,
			parquet.WithEncryption(parquet.EncryptionConfig{
				Algorithm:         parquet.EncryptionAESGCMCTRV1,
				FooterKeyMetadata: []byte("fk"),
				ColumnKeys:        map[string]parquet.EncryptionColumnKey{"name": {KeyMetadata: []byte("ck")}},
				AADPrefix:         aad,
				AADFileUnique:     unique,
				PlaintextFooter:   true,
				KeyRetriever:      retriever,
			}),
		)
		require.NoError(t, err)
		require.NoError(t, w1.Write(ctx, row{ID: 1, Name: "enc", Code: "E001"}))
		require.NoError(t, w1.Close(ctx))

		r1, err := parquet.NewReader[row](ctx, bytes.NewReader(buf1.Bytes()), int64(buf1.Len()),
			parquet.WithKeyRetriever(retriever),
			parquet.WithAADPrefix(aad),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r1.Close()) }()
		got := make([]row, 1)
		n, err := r1.Read(ctx, got)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, "enc", got[0].Name)

		var buf2 bytes.Buffer
		w2, err := parquet.NewWriter[row](
			ctx, &buf2,
			parquet.WithFooterKeyMetadata([]byte("fk")),
			parquet.WithKeyRetriever(retriever),
			parquet.WithAADPrefix(aad),
			parquet.WithAADFileUnique(unique),
			parquet.WithSupplyAADPrefix(true),
			parquet.WithPlaintextFooter(false),
			parquet.WithEncryptionAlgorithm(parquet.EncryptionAESGCMV1),
			parquet.WithColumnEncrypted("name", parquet.ColumnKeyByMetadata([]byte("ck"))),
			parquet.WithColumnEncrypted("code", parquet.ColumnFooterKey()),
		)
		require.NoError(t, err)
		require.NoError(t, w2.Write(ctx, row{ID: 2, Name: "enc2", Code: "E002"}))
		require.NoError(t, w2.Close(ctx))
	})

	t.Run("csv_and_json_writers", func(t *testing.T) {
		csvPath := filepath.Join(t.TempDir(), "out.csv.parquet")
		md := []string{"name=id, type=INT32", "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}
		cw, err := parquet.CreateCSVFile(ctx, csvPath, md, parquet.WithNP(1), parquet.WithValueMode(types.ValueModeInterpreted), parquet.WithEnforceUTF8(true))
		require.NoError(t, err)
		require.NoError(t, cw.Write(ctx, []any{int32(1), "alice"}))
		id2, name2 := "2", "bob"
		require.NoError(t, cw.WriteString(ctx, []*string{&id2, &name2}))
		require.NoError(t, cw.Close(ctx))

		cr, err := parquet.OpenFile[any](ctx, csvPath)
		require.NoError(t, err)
		defer func() { require.NoError(t, cr.Close()) }()
		require.Equal(t, int64(2), cr.NumRows())

		jsonPath := filepath.Join(t.TempDir(), "out.json.parquet")
		jSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT32"},{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`
		jw, err := parquet.CreateJSONFile(ctx, jsonPath, jSchema, parquet.WithNP(1), parquet.WithEnforceUTF8(true))
		require.NoError(t, err)
		require.NoError(t, jw.Write(ctx, `{"id":1,"name":"alice"}`))
		var rowErr *parquet.RowError
		require.ErrorAs(t, jw.Write(ctx, `{"id":"bad"}`), &rowErr)
		require.Equal(t, int64(1), rowErr.Row)
		require.NoError(t, jw.Write(ctx, `{"id":2,"name":"bob"}`))
		require.NoError(t, jw.Close(ctx))

		jr, err := parquet.OpenFile[any](ctx, jsonPath)
		require.NoError(t, err)
		defer func() { require.NoError(t, jr.Close()) }()
		require.Equal(t, int64(2), jr.NumRows())
	})

	t.Run("constructor_and_option_errors", func(t *testing.T) {
		var buf bytes.Buffer
		_, err := parquet.NewWriter[int](ctx, &buf)
		require.ErrorIs(t, err, parquet.ErrSchemaMismatch)

		_, err = parquet.NewWriter[row](ctx, &buf, parquet.WithFooterKey([]byte("0123456789012345"), []byte("a"), []byte("b")))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)

		_, err = parquet.NewReader[row](ctx, bytes.NewReader(make([]byte, 16)), 16, parquet.WithFooterKey([]byte("0123456789012345"), []byte("a"), []byte("b")))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)

		_, err = parquet.NewWriter[row](ctx, &buf, parquet.WithKeyRetriever(nil))
		require.Error(t, err)

		//nolint:staticcheck // testing nil context guard
		_, err = parquet.CreateFile[row](nil, filepath.Join(t.TempDir(), "x.parquet"))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = parquet.CreateFile[row](canceled, filepath.Join(t.TempDir(), "x.parquet"))
		require.ErrorIs(t, err, context.Canceled)

		_, err = parquet.CreateFile[row](ctx, filepath.Join(t.TempDir(), "no-such-dir", "x.parquet"))
		require.Error(t, err)

		_, err = parquet.CreateFile[row](ctx, filepath.Join(t.TempDir(), "bad.parquet"), parquet.WithNP(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)

		_, err = parquet.NewCSVWriter(ctx, []string{"name=id, type=INT32"}, &buf, parquet.WithNP(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.NewCSVWriter(ctx, []string{"name=id, type=INT32"}, &buf, parquet.WithFooterKey([]byte("0123456789012345"), []byte("a"), []byte("b")))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.CreateCSVFile(ctx, filepath.Join(t.TempDir(), "no-dir", "c.parquet"), []string{"name=id, type=INT32"})
		require.Error(t, err)
		_, err = parquet.CreateCSVFile(ctx, filepath.Join(t.TempDir(), "c.parquet"), []string{"name=id, type=INT32"}, parquet.WithNP(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)

		_, err = parquet.NewJSONWriter(ctx, `{"Tag":"name=root","Fields":[]}`, &buf, parquet.WithNP(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.NewJSONWriter(ctx, `{"Tag":"name=root","Fields":[]}`, &buf, parquet.WithFooterKey([]byte("0123456789012345"), []byte("a"), []byte("b")))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.CreateJSONFile(ctx, filepath.Join(t.TempDir(), "no-dir", "j.parquet"), `{"Tag":"name=root","Fields":[]}`)
		require.Error(t, err)
		_, err = parquet.CreateJSONFile(ctx, filepath.Join(t.TempDir(), "j.parquet"), `{"Tag":"name=root","Fields":[]}`, parquet.WithNP(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)

		// Incomplete file sentinel propagated through root Writer.
		_, err = parquet.NewWriter[row](ctx, &errWriter{})
		require.Error(t, err)
		wInc, err := parquet.NewWriter[row](ctx, &failAfterHeaderWriter{limit: 4}, parquet.WithNP(1))
		require.NoError(t, err)
		require.NoError(t, wInc.Write(ctx, row{ID: 1, Name: "a", Code: "A001"}))
		require.ErrorIs(t, wInc.Flush(ctx), parquet.ErrIncompleteFile)
		require.ErrorIs(t, wInc.Close(ctx), parquet.ErrIncompleteFile)
	})
}

type errWriter struct{}

func (*errWriter) Write([]byte) (int, error) { return 0, errors.New("write fail") }

type failAfterHeaderWriter struct {
	written int
	limit   int
}

func (w *failAfterHeaderWriter) Write(p []byte) (int, error) {
	if w.written >= w.limit {
		return 0, errors.New("disk full")
	}
	w.written += len(p)
	return len(p), nil
}
