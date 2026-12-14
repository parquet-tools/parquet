package parquet_test

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/schema"
	phttp "github.com/parquet-tools/parquet/source/http"
	"github.com/parquet-tools/parquet/types"
	"github.com/parquet-tools/parquet/writer"
)

type sampleStudent struct {
	ID   int64   `parquet:"name=id, type=INT64, bloomfilter=true"`
	Name string  `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Age  *int32  `parquet:"name=age, type=INT32"`
	Rate float64 `parquet:"name=rate, type=DOUBLE"`
}

func writeSampleStudents(t *testing.T, n int) []byte {
	t.Helper()
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(
		ctx, &buf, new(sampleStudent),
		writer.WithNP(1),
		writer.WithPageSize(256),
		writer.WithWriteCRC(true),
		writer.WithSortingColumns(&format.SortingColumn{ColumnIdx: 0}),
	)
	require.NoError(t, err)
	for i := range n {
		var age *int32
		if i%3 != 0 {
			v := int32(20 + i%10)
			age = &v
		}
		require.NoError(t, pw.Write(ctx, sampleStudent{
			ID:   int64(i),
			Name: "stu_" + string(rune('a'+(i%26))),
			Age:  age,
			Rate: float64(i) * 0.5,
		}))
	}
	require.NoError(t, pw.WriteStop(ctx))
	return buf.Bytes()
}

func TestReaderTypedPointerAndDynamic(t *testing.T) {
	ctx := context.Background()
	data := writeSampleStudents(t, 25)

	t.Run("typed_struct_read_skip_rows_reset", func(t *testing.T) {
		r, err := parquet.NewReader[sampleStudent](
			ctx, bytes.NewReader(data), int64(len(data)),
			parquet.WithNP(2),
			parquet.WithBatchSize(4),
			parquet.WithCRCMode(parquet.CRCStrict),
			parquet.WithMaxPageSize(1<<20),
			parquet.WithMaxDecompressedSize(1<<20),
			parquet.WithMaxDecodedBatchBytes(1<<20),
			parquet.WithTailPrefetchSize(4096),
			parquet.WithReadCoalesceGap(4096),
			parquet.WithMaxReadSpan(1<<20),
			parquet.WithReadMemoryLimit(4<<20),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		require.Equal(t, int64(25), r.NumRows())
		require.NotNil(t, r.Footer())
		require.NotNil(t, r.Schema())

		// Nil / canceled context guards.
		var nilCtx context.Context
		_, err = r.Read(nilCtx, make([]sampleStudent, 1))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		require.ErrorIs(t, r.SkipRows(nilCtx, 1), parquet.ErrInvalidOption)

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = r.Read(canceled, make([]sampleStudent, 1))
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, r.SkipRows(canceled, 1), context.Canceled)

		// Zero-length read & non-positive skip are no-ops.
		n, err := r.Read(ctx, nil)
		require.NoError(t, err)
		require.Zero(t, n)
		require.NoError(t, r.SkipRows(ctx, 0))

		// Stream first 3 rows with Rows(ctx), break early, then resume via Read and SkipRows.
		var first3 []sampleStudent
		for row, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			first3 = append(first3, row)
			if len(first3) == 3 {
				break
			}
		}
		require.Len(t, first3, 3)
		require.Equal(t, int64(2), first3[2].ID)

		// Skip 2 rows (1 from pending + 1 from underlying) -> next row is ID 5.
		require.NoError(t, r.SkipRows(ctx, 2))
		batch := make([]sampleStudent, 3)
		n, err = r.Read(ctx, batch)
		require.NoError(t, err)
		require.Equal(t, 3, n)
		require.Equal(t, int64(5), batch[0].ID)
		require.Equal(t, int64(7), batch[2].ID)

		// Drain remainder with Rows(ctx).
		var rest []sampleStudent
		for row, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			rest = append(rest, row)
		}
		require.Len(t, rest, 17)
		require.Equal(t, int64(8), rest[0].ID)
		require.Equal(t, int64(24), rest[16].ID)

		// Subsequent Read returns (0, io.EOF); SkipRows at EOF is no-op.
		n, err = r.Read(ctx, make([]sampleStudent, 2))
		require.ErrorIs(t, err, io.EOF)
		require.Zero(t, n)
		require.NoError(t, r.SkipRows(ctx, 5))

		// Reset restarts at row 0.
		require.NoError(t, r.Reset(ctx))
		one := make([]sampleStudent, 1)
		n, err = r.Read(ctx, one)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, int64(0), one[0].ID)

		// Inspection methods on Reader[T].
		sortCols, err := r.RowGroupSortingColumns(0)
		require.NoError(t, err)
		require.Len(t, sortCols, 1)
		colIdx, err := r.ReadColumnIndex(ctx, 0, 0)
		require.NoError(t, err)
		require.NotNil(t, colIdx)
		offIdx, err := r.ReadOffsetIndex(ctx, 0, 0)
		require.NoError(t, err)
		require.NotNil(t, offIdx)
		found, err := r.BloomFilterCheck(ctx, "id", 0, int64(10))
		require.NoError(t, err)
		require.True(t, found)
		bfSize, err := r.BloomFilterSize(ctx, "id", 0)
		require.NoError(t, err)
		require.Positive(t, bfSize)
		headers, err := r.GetAllPageHeaders(ctx, 0, 1)
		require.NoError(t, err)
		require.NotEmpty(t, headers)
		_, err = r.GetAllPageHeaders(ctx, 99, 0)
		require.Error(t, err)
		firstHdr, err := r.GetFirstDataPageHeader(ctx, 0, 1)
		require.NoError(t, err)
		require.NotNil(t, firstHdr)
		_, err = r.GetFirstDataPageHeader(ctx, 99, 0)
		require.Error(t, err)
		dictVals, err := r.ReadDictionaryPageValues(ctx, 0, 1)
		require.NoError(t, err)
		require.NotEmpty(t, dictVals)

		// Read satisfied purely from pending buffer + SkipRows past EOF with filter.
		require.NoError(t, r.Reset(ctx))
		for _, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			break // leaves 3 rows pending in batchSize=4
		}
		oneFromPending := make([]sampleStudent, 1)
		n, err = r.Read(ctx, oneFromPending)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, int64(1), oneFromPending[0].ID)
		require.NoError(t, r.SkipRows(ctx, 1)) // skipped purely inside pending!

		rFilt, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithFilter(parquet.Ge("id", 0)))
		require.NoError(t, err)
		defer func() { require.NoError(t, rFilt.Close()) }()
		require.NoError(t, rFilt.SkipRows(ctx, 1000)) // skips past EOF cleanly
		n, err = rFilt.Read(ctx, make([]sampleStudent, 2))
		require.ErrorIs(t, err, io.EOF)
		require.Zero(t, n)
	})

	t.Run("pointer_struct_and_any_with_schema", func(t *testing.T) {
		prPtr, err := parquet.NewReader[*sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, prPtr.CloseContext(ctx)) }()

		gotPtrs := make([]*sampleStudent, 30)
		n, err := prPtr.Read(ctx, gotPtrs)
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 25, n)
		require.Equal(t, int64(0), gotPtrs[0].ID)
		require.Equal(t, int64(24), gotPtrs[24].ID)

		// Dynamic Reader[any] without schema, plus ConvertToJSONFriendly.
		prAny, err := parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithByteSlices(true), parquet.WithCaseInsensitive(true))
		require.NoError(t, err)
		defer func() { require.NoError(t, prAny.Close()) }()

		var dynRows []any
		for row, iterErr := range prAny.Rows(ctx) {
			require.NoError(t, iterErr)
			dynRows = append(dynRows, row)
		}
		require.Len(t, dynRows, 25)
		friendly, err := parquet.ConvertToJSONFriendly(
			dynRows, prAny.Schema(),
			parquet.WithGeospatialConfig(types.NewGeospatialConfig()),
			parquet.WithEnforceUTF8(true),
		)
		require.NoError(t, err)
		require.Len(t, friendly, 25)

		// Reader[any] with explicit JSON schema projection via WithSchema.
		projJSON := `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"}]}`
		prJSON, err := parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithSchema(projJSON))
		require.NoError(t, err)
		defer func() { require.NoError(t, prJSON.Close()) }()
		one := make([]any, 1)
		n, err = prJSON.Read(ctx, one)
		require.NoError(t, err)
		require.Equal(t, 1, n)

		// Reader with *schema.SchemaHandler via WithSchema.
		sh, err := schema.NewSchemaHandlerFromJSON(projJSON)
		require.NoError(t, err)
		prSH, err := parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithSchema(sh))
		require.NoError(t, err)
		defer func() { require.NoError(t, prSH.Close()) }()
		n, err = prSH.Read(ctx, one)
		require.NoError(t, err)
		require.Equal(t, 1, n)
	})

	t.Run("open_file_and_column_reader", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "students.parquet")
		pw, err := writer.CreateFile(ctx, path, new(sampleStudent), writer.WithCompressionCodec(format.CompressionCodec_SNAPPY))
		require.NoError(t, err)
		for i := range 10 {
			require.NoError(t, pw.Write(ctx, sampleStudent{ID: int64(i), Name: "s"}))
		}
		require.NoError(t, pw.WriteStop(ctx))

		r, err := parquet.OpenFile[sampleStudent](ctx, path, parquet.WithNP(2))
		require.NoError(t, err)
		all := make([]sampleStudent, r.NumRows())
		n, err := r.Read(ctx, all)
		require.NoError(t, err)
		require.Equal(t, 10, n)
		require.NoError(t, r.Close())

		_, err = parquet.OpenFile[sampleStudent](ctx, path, parquet.WithBatchSize(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.OpenFile[sampleStudent](ctx, filepath.Join(t.TempDir(), "missing.parquet"))
		require.Error(t, err)

		// ColumnReader via OpenColumnFile and NewColumnReader.
		cr, err := parquet.OpenColumnFile(ctx, path, parquet.WithNP(2))
		require.NoError(t, err)
		require.Equal(t, int64(10), cr.NumRows())
		require.NoError(t, cr.SkipRowsByPath(ctx, schema.PathToStr([]string{"parquet_go_root", "id"}), 3))
		vals, _, _, err := cr.ReadColumnByPath(ctx, schema.PathToStr([]string{"parquet_go_root", "id"}), 4)
		require.NoError(t, err)
		require.Equal(t, []any{int64(3), int64(4), int64(5), int64(6)}, vals)

		require.NoError(t, cr.SkipRowsByIndex(ctx, 1, 2))
		names, _, _, err := cr.ReadColumnByIndex(ctx, 1, 2)
		require.NoError(t, err)
		require.Equal(t, []any{"s", "s"}, names)

		require.NoError(t, cr.Reset(ctx))
		vals, _, _, err = cr.ReadColumnByIndex(ctx, 0, 2)
		require.NoError(t, err)
		require.Equal(t, []any{int64(0), int64(1)}, vals)
		require.NoError(t, cr.Close())

		crMem, err := parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
		require.NoError(t, err)
		require.NoError(t, crMem.Close())

		_, err = parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)), parquet.WithBatchSize(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.NewColumnReader(ctx, nil, 0)
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.OpenColumnFile(ctx, path, parquet.WithBatchSize(0))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.OpenColumnFile(ctx, path, parquet.WithFilter(parquet.Eq("id", 1)))
		require.ErrorIs(t, err, parquet.ErrInvalidOption)
		_, err = parquet.OpenColumnFile(ctx, filepath.Join(t.TempDir(), "missing.parquet"))
		require.Error(t, err)
	})

	t.Run("encryption_options_and_rows_error", func(t *testing.T) {
		key := []byte("0123456789012345")
		colKey := []byte("1234567890123450")
		aad := []byte("aad-prefix")
		var encBuf bytes.Buffer
		pw, err := writer.NewParquetWriter(
			ctx, &encBuf, new(sampleStudent),
			writer.WithNP(1),
			writer.WithFooterKey(key, []byte("kf")),
			writer.WithColumnEncrypted("name", writer.ColumnKey(colKey, []byte("kn"))),
			writer.WithAADPrefix(aad),
			writer.WithSupplyAADPrefix(true),
		)
		require.NoError(t, err)
		require.NoError(t, pw.Write(ctx, sampleStudent{ID: 7, Name: "secret"}))
		require.NoError(t, pw.WriteStop(ctx))
		encData := encBuf.Bytes()

		r, err := parquet.NewReader[sampleStudent](
			ctx, bytes.NewReader(encData), int64(len(encData)),
			parquet.WithFooterKey(key),
			parquet.WithColumnKey("name", colKey),
			parquet.WithAADPrefix(aad),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		got := make([]sampleStudent, 1)
		n, err := r.Read(ctx, got)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, "secret", got[0].Name)

		// KeyRetriever option.
		kr := func(meta []byte) ([]byte, error) {
			if string(meta) == "kf" {
				return key, nil
			}
			return colKey, nil
		}
		r2, err := parquet.NewReader[sampleStudent](
			ctx, bytes.NewReader(encData), int64(len(encData)),
			parquet.WithKeyRetriever(nil),
			parquet.WithKeyRetriever(kr),
			parquet.WithAADPrefix(aad),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r2.Close()) }()
		for row, iterErr := range r2.Rows(ctx) {
			require.NoError(t, iterErr)
			require.Equal(t, "secret", row.Name)
		}

		// Rows surfaces context cancellation error cleanly.
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.NoError(t, r2.Reset(ctx))
		var gotErr error
		for _, iterErr := range r2.Rows(canceled) {
			gotErr = iterErr
			break
		}
		require.ErrorIs(t, gotErr, context.Canceled)

		// Read surfaces underlying I/O errors for struct, pointer, and any readers.
		plainData := writeSampleStudents(t, 4)
		for _, tc := range []struct {
			name string
			fn   func(r *failingReaderAt) error
		}{
			{"struct", func(f *failingReaderAt) error {
				r, openErr := parquet.NewReader[sampleStudent](ctx, f, int64(len(plainData)), parquet.WithTailPrefetchSize(-1))
				require.NoError(t, openErr)
				defer func() { require.NoError(t, r.Close()) }()
				f.fail = true
				_, readErr := r.Read(ctx, make([]sampleStudent, 2))
				return readErr
			}},
			{"ptr", func(f *failingReaderAt) error {
				r, openErr := parquet.NewReader[*sampleStudent](ctx, f, int64(len(plainData)), parquet.WithTailPrefetchSize(-1))
				require.NoError(t, openErr)
				defer func() { require.NoError(t, r.Close()) }()
				f.fail = true
				_, readErr := r.Read(ctx, make([]*sampleStudent, 2))
				return readErr
			}},
			{"any", func(f *failingReaderAt) error {
				r, openErr := parquet.NewReader[any](ctx, f, int64(len(plainData)), parquet.WithTailPrefetchSize(-1))
				require.NoError(t, openErr)
				defer func() { require.NoError(t, r.Close()) }()
				f.fail = true
				_, readErr := r.Read(ctx, make([]any, 2))
				return readErr
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := &failingReaderAt{r: bytes.NewReader(plainData)}
				require.Error(t, tc.fn(f))
			})
		}
	})
}

type failingReaderAt struct {
	r    *bytes.Reader
	fail bool
}

func (f *failingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if f.fail {
		return 0, io.ErrUnexpectedEOF
	}
	return f.r.ReadAt(p, off)
}

func TestBloomFilterInteropHTTP(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		url     string
		wantLen bool
	}{
		{"parquet_mr", "https://github.com/apache/parquet-testing/raw/refs/heads/master/data/data_index_bloom_encoding_stats.parquet", false},
		{"with_length", "https://github.com/apache/parquet-testing/raw/refs/heads/master/data/data_index_bloom_encoding_with_length.parquet", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			httpReader, err := phttp.NewReader(ctx, tc.url)
			require.NoError(t, err)
			defer func() { _ = httpReader.Close() }()

			pr, err := parquet.NewReader[any](ctx, httpReader, httpReader.Size(), parquet.WithNP(1))
			require.NoError(t, err)
			defer func() { _ = pr.Close() }()

			require.NotEmpty(t, pr.Footer().RowGroups)
			found := false
			for _, cc := range pr.Footer().RowGroups[0].Columns {
				if !cc.MetaData.IsSetBloomFilterOffset() {
					continue
				}
				found = true
				if tc.wantLen {
					require.NotNil(t, cc.MetaData.BloomFilterLength)
					require.Greater(t, *cc.MetaData.BloomFilterLength, int32(0))
				}
				sz, szErr := pr.BloomFilterSize(ctx, schema.PathToStr(cc.MetaData.PathInSchema), 0)
				require.NoError(t, szErr)
				require.Greater(t, sz, int32(0))
			}
			require.True(t, found)
		})
	}
}
