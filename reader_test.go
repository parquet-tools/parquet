package parquet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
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
	bf := &bytes.Buffer{}
	pw, err := parquet.NewWriter[sampleStudent](
		ctx, bf,
		parquet.WithNP(1),
		parquet.WithPageSize(256),
		parquet.WithWriteCRC(true),
		parquet.WithSortingColumns(&format.SortingColumn{ColumnIdx: 0}),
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
	require.NoError(t, pw.CloseContext(ctx))
	return bf.Bytes()
}

func TestReaderTypedPointerAndDynamic(t *testing.T) {
	ctx := context.Background()
	data := writeSampleStudents(t, 25)

	t.Run("typed_struct_read_skip_rows_and_reset", func(t *testing.T) {
		r, err := parquet.NewReader[sampleStudent](
			ctx, bytes.NewReader(data), int64(len(data)),
			nil,
			parquet.WithNP(2),
			parquet.WithBatchSize(4),
			parquet.WithCRCMode(parquet.CRCStrict),
			parquet.WithMaxPageSize(1<<20),
			parquet.WithMaxDecompressedSize(1<<20),
			parquet.WithMaxDecodedBatchBytes(1<<20),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()

		// Nil / canceled context guards.
		var nilCtx context.Context
		_, err = r.Read(nilCtx, make([]sampleStudent, 1))
		require.Error(t, err)
		require.Error(t, r.SkipRows(nilCtx, 1))

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = r.Read(canceled, make([]sampleStudent, 1))
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, r.SkipRows(canceled, 1), context.Canceled)

		// Zero-length read and non-positive skip are no-ops.
		n, err := r.Read(ctx, nil)
		require.NoError(t, err)
		require.Zero(t, n)
		require.NoError(t, r.SkipRows(ctx, 0))

		// Stream first 3 rows with Rows(ctx), break early, then resume via SkipRows and Read.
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
		require.Equal(t, int64(3), n)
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
		require.Equal(t, int64(1), n)
		require.Equal(t, int64(0), one[0].ID)

		// Read and SkipRows satisfied purely from pending buffer.
		require.NoError(t, r.Reset(ctx))
		for _, iterErr := range r.Rows(ctx) {
			require.NoError(t, iterErr)
			break // leaves 3 rows pending in batchSize=4
		}
		oneFromPending := make([]sampleStudent, 1)
		n, err = r.Read(ctx, oneFromPending)
		require.NoError(t, err)
		require.Equal(t, int64(1), n)
		require.Equal(t, int64(1), oneFromPending[0].ID)
		require.NoError(t, r.SkipRows(ctx, 1))
	})

	t.Run("pointer_struct_and_any_with_schema", func(t *testing.T) {
		prPtr, err := parquet.NewReader[*sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, prPtr.CloseContext(ctx)) }()

		gotPtrs := make([]*sampleStudent, 30)
		n, err := prPtr.Read(ctx, gotPtrs)
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, int64(25), n)
		require.Equal(t, int64(0), gotPtrs[0].ID)
		require.Equal(t, int64(24), gotPtrs[24].ID)

		// Dynamic Reader[any] without schema.
		prAny, err := parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithByteSlices(true), parquet.WithCaseInsensitive(true))
		require.NoError(t, err)
		defer func() { require.NoError(t, prAny.Close()) }()

		var dynRows []any
		for row, iterErr := range prAny.Rows(ctx) {
			require.NoError(t, iterErr)
			dynRows = append(dynRows, row)
		}
		require.Len(t, dynRows, 25)

		// Reader[any] with WithSchema and SetSchemaFromJSON.
		projJSON := `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"}]}`
		prJSON, err := parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithSchema(projJSON))
		require.NoError(t, err)
		defer func() { require.NoError(t, prJSON.Close()) }()
		one := make([]any, 1)
		n, err = prJSON.Read(ctx, one)
		require.NoError(t, err)
		require.Equal(t, int64(1), n)

		require.NoError(t, prJSON.SetSchemaFromJSON(projJSON))
		require.Error(t, prJSON.SetSchemaFromJSON("not-json"))
	})

	t.Run("validation_and_error_paths", func(t *testing.T) {
		_, err := parquet.NewReader[int](ctx, bytes.NewReader(data), int64(len(data)))
		require.Error(t, err)
		_, err = parquet.NewReader[*int](ctx, bytes.NewReader(data), int64(len(data)))
		require.Error(t, err)
		_, err = parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithBatchSize(0))
		require.Error(t, err)
		_, err = parquet.NewReader[sampleStudent](ctx, nil, 0)
		require.ErrorContains(t, err, "reader is nil")
		var typedNil *bytes.Reader
		_, err = parquet.NewReader[sampleStudent](ctx, typedNil, 0)
		require.ErrorContains(t, err, "reader is nil")

		// Rows surfaces context cancellation error cleanly.
		r2, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)))
		require.NoError(t, err)
		defer func() { require.NoError(t, r2.Close()) }()
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		var gotErr error
		for _, iterErr := range r2.Rows(canceled) {
			gotErr = iterErr
			break
		}
		require.ErrorIs(t, gotErr, context.Canceled)

		// Read and Rows surface underlying I/O errors for struct, pointer, and any readers.
		for _, tc := range []struct {
			name string
			fn   func(f *failingReaderAt) error
		}{
			{"struct", func(f *failingReaderAt) error {
				r, openErr := parquet.NewReader[sampleStudent](ctx, f, f.size, uncachedReads...)
				require.NoError(t, openErr)
				defer func() { _ = r.Close() }()
				*f.fail = true
				_, readErr := r.Read(ctx, make([]sampleStudent, 2))
				return readErr
			}},
			{"ptr", func(f *failingReaderAt) error {
				r, openErr := parquet.NewReader[*sampleStudent](ctx, f, f.size, uncachedReads...)
				require.NoError(t, openErr)
				defer func() { _ = r.Close() }()
				*f.fail = true
				_, readErr := r.Read(ctx, make([]*sampleStudent, 2))
				return readErr
			}},
			{"any", func(f *failingReaderAt) error {
				r, openErr := parquet.NewReader[any](ctx, f, f.size, uncachedReads...)
				require.NoError(t, openErr)
				defer func() { _ = r.Close() }()
				*f.fail = true
				_, readErr := r.Read(ctx, make([]any, 2))
				return readErr
			}},
			{"rows", func(f *failingReaderAt) error {
				r, openErr := parquet.NewReader[sampleStudent](ctx, f, f.size, uncachedReads...)
				require.NoError(t, openErr)
				defer func() { _ = r.Close() }()
				*f.fail = true
				for _, iterErr := range r.Rows(ctx) {
					return iterErr
				}
				return nil
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fail := false
				f := &failingReaderAt{r: bytes.NewReader(data), size: int64(len(data)), fail: &fail}
				err := tc.fn(f)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				require.ErrorIs(t, err, parquet.ErrInvalidFile)
			})
		}
	})
}

// uncachedReads turns off prefetching and coalescing so every page read reaches the underlying io.ReaderAt.
var uncachedReads = []parquet.ReaderOption{parquet.WithTailPrefetchSize(-1), parquet.WithReadCoalesceGap(-1)}

// failingReaderAt fails every ReadAt while *fail is set.
type failingReaderAt struct {
	r    io.ReaderAt
	size int64
	fail *bool
}

func (f *failingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if *f.fail {
		return 0, io.ErrUnexpectedEOF
	}
	return f.r.ReadAt(p, off)
}

// cancelAfterChecks reports cancellation once Err has been checked n times, like a context cancelled partway through an operation.
type cancelAfterChecks struct {
	context.Context
	n int
}

func (c *cancelAfterChecks) Err() error {
	if c.n <= 0 {
		return context.Canceled
	}
	c.n--
	return nil
}

func TestReaderResetFailure(t *testing.T) {
	data := writeSampleStudents(t, 10)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	// Reader.Reset and the internal reset each check ctx before starting, so the third check fails after the reset has begun.
	midReset := func() context.Context { return &cancelAfterChecks{Context: context.Background(), n: 2} }
	testCases := map[string]struct {
		drain    bool // read to EOF first instead of leaving rows 1 to 3 buffered
		resetCtx func() context.Context
		resetErr error
		readErr  error
		wantIDs  []int64
	}{
		"refused-before-start-keeps-buffered-rows": {
			resetCtx: func() context.Context { return canceled },
			resetErr: context.Canceled,
			wantIDs:  []int64{1, 2},
		},
		"failed-after-start-drops-buffered-rows": {
			resetCtx: midReset,
			resetErr: parquet.ErrResetRequired,
			readErr:  parquet.ErrResetRequired,
		},
		"failed-after-start-at-eof": {
			drain:    true,
			resetCtx: midReset,
			resetErr: parquet.ErrResetRequired,
			readErr:  parquet.ErrResetRequired,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			r, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithBatchSize(4))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			if tc.drain {
				n, err := r.Read(ctx, make([]sampleStudent, 20))
				require.ErrorIs(t, err, io.EOF)
				require.Equal(t, int64(10), n)
			} else {
				primeRows(t, r)
			}

			require.ErrorIs(t, r.Reset(tc.resetCtx()), tc.resetErr)
			got := make([]sampleStudent, 2)
			n, err := r.Read(ctx, got)
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
				require.Zero(t, n)
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(2), n)
				require.Equal(t, tc.wantIDs, []int64{got[0].ID, got[1].ID})
			}

			// A reset that succeeds afterwards restarts at row zero.
			require.NoError(t, r.Reset(ctx))
			n, err = r.Read(ctx, got)
			require.NoError(t, err)
			require.Equal(t, int64(2), n)
			require.Equal(t, []int64{0, 1}, []int64{got[0].ID, got[1].ID})
		})
	}
}

// primeRows leaves rows 1 to 3 buffered by consuming row 0 through Rows with a batch size of 4.
func primeRows(t *testing.T, r *parquet.Reader[sampleStudent]) {
	t.Helper()
	for row, iterErr := range r.Rows(context.Background()) {
		require.NoError(t, iterErr)
		require.Equal(t, int64(0), row.ID)
		break
	}
}

func TestReaderRowsChecksContextPerRow(t *testing.T) {
	data := writeSampleStudents(t, 10)
	testCases := map[string]struct {
		prime    bool
		ctx      func() (context.Context, context.CancelFunc)
		cancelAt int // cancel after yielding this many rows; 0 never cancels
		wantIDs  []int64
		wantErr  error
		errMsg   string
	}{
		"cancel-after-first-row": {
			ctx:      func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) },
			cancelAt: 1,
			wantIDs:  []int64{0},
			wantErr:  context.Canceled,
		},
		"canceled-with-buffered-rows": {
			prime: true,
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
		"nil-with-buffered-rows": {
			prime:  true,
			ctx:    func() (context.Context, context.CancelFunc) { return nil, func() {} },
			errMsg: "context is nil",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			r, err := parquet.NewReader[sampleStudent](context.Background(), bytes.NewReader(data), int64(len(data)), parquet.WithBatchSize(4))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			if tc.prime {
				primeRows(t, r)
			}

			ctx, cancel := tc.ctx()
			defer cancel()
			var gotIDs []int64
			var gotErr error
			for row, iterErr := range r.Rows(ctx) {
				if iterErr != nil {
					gotErr = iterErr
					break
				}
				gotIDs = append(gotIDs, row.ID)
				if len(gotIDs) == tc.cancelAt {
					cancel()
				}
			}
			require.Equal(t, tc.wantIDs, gotIDs)
			if tc.errMsg != "" {
				require.EqualError(t, gotErr, tc.errMsg)
			} else {
				require.ErrorIs(t, gotErr, tc.wantErr)
			}

			// The rows still buffered when the iterator stopped are read next.
			got := make([]sampleStudent, 2)
			n, err := r.Read(context.Background(), got)
			require.NoError(t, err)
			require.Equal(t, int64(2), n)
			require.Equal(t, []int64{1, 2}, []int64{got[0].ID, got[1].ID})
		})
	}
}

func TestReaderAfterClose(t *testing.T) {
	ctx := context.Background()
	data := writeSampleStudents(t, 10)
	testCases := map[string]func(r *parquet.Reader[sampleStudent]) error{
		"read": func(r *parquet.Reader[sampleStudent]) error {
			_, err := r.Read(ctx, make([]sampleStudent, 2))
			return err
		},
		"rows": func(r *parquet.Reader[sampleStudent]) error {
			for _, iterErr := range r.Rows(ctx) {
				return iterErr
			}
			return nil
		},
		"skip-rows": func(r *parquet.Reader[sampleStudent]) error {
			return r.SkipRows(ctx, 1)
		},
		"reset": func(r *parquet.Reader[sampleStudent]) error {
			return r.Reset(ctx)
		},
		"set-schema-from-json": func(r *parquet.Reader[sampleStudent]) error {
			return r.SetSchemaFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"}]}`)
		},
	}

	for name, op := range testCases {
		t.Run(name, func(t *testing.T) {
			r, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithBatchSize(4))
			require.NoError(t, err)
			primeRows(t, r)
			require.NoError(t, r.Close())

			// Buffered rows are released with the reader, so they are not returned either.
			require.EqualError(t, op(r), "reader closed")
			require.EqualError(t, op(r), "reader closed")
			require.NoError(t, r.Close())
		})
	}
}

func TestReaderWithSchema(t *testing.T) {
	ctx := context.Background()
	data := writeSampleStudents(t, 3)
	file, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()

	// Rows of an inferred type convert with the file's column names, rows of a Go struct with its field names.
	testCases := map[string]struct {
		schema any
		idKey  string
		errMsg string
	}{
		"json":               {schema: `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"}]}`, idKey: "id"},
		"schema-elements":    {schema: file.Footer().Schema, idKey: "id"},
		"schema-handler":     {schema: file.Schema(), idKey: "id"},
		"struct-pointer":     {schema: new(sampleStudent), idKey: "ID"},
		"nil-schema-handler": {schema: (*parquet.SchemaHandler)(nil), errMsg: "schema handler is nil"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			r, err := parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithSchema(tc.schema))
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()

			rows := make([]any, 3)
			n, err := r.Read(ctx, rows)
			require.NoError(t, err)
			require.Equal(t, int64(3), n)
			converted, err := parquet.ConvertToJSONFriendly(rows, r.Schema())
			require.NoError(t, err)
			var ids []any
			for _, row := range converted.([]any) {
				ids = append(ids, row.(map[string]any)[tc.idKey])
			}
			require.Equal(t, []any{int64(0), int64(1), int64(2)}, ids)
		})
	}
}

// readRows reads every row of data as T.
func readRows[T any](ctx context.Context, data []byte, opts ...parquet.ReaderOption) ([]T, error) {
	r, err := parquet.NewReader[T](ctx, bytes.NewReader(data), int64(len(data)), opts...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()
	var rows []T
	for v, err := range r.Rows(ctx) {
		if err != nil {
			return nil, err
		}
		rows = append(rows, v)
	}
	return rows, nil
}

func TestReaderAnyRepeatedVariant(t *testing.T) {
	// Reader[any] infers a REPEATED VARIANT as a slice, as it does any other REPEATED field.
	ctx := context.Background()
	type inner struct {
		W []any `parquet:"name=w, type=VARIANT, repetitiontype=REPEATED"`
	}
	type row struct {
		ID int32   `parquet:"name=id, type=INT32"`
		V  []any   `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
		G  []inner `parquet:"name=g, repetitiontype=REPEATED"`
	}
	var buf bytes.Buffer
	require.NoError(t, writeAll(ctx, &buf, []row{
		{ID: 1, V: []any{"a", int64(2), nil, []any{int64(3)}}, G: []inner{{W: []any{true, int64(7)}}, {}, {W: []any{"b", nil}}}},
		{ID: 2},
		{ID: 3, V: []any{int64(4)}, G: []inner{{W: []any{int64(5)}}}},
	}))
	got, err := readRows[any](ctx, buf.Bytes())
	require.NoError(t, err)
	out, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, `[
		{"id":1,"v":["a",2,null,[3]],"g":[{"w":[true,7]},{"w":null},{"w":["b",null]}]},
		{"id":2,"v":null,"g":null},
		{"id":3,"v":[4],"g":[{"w":[5]}]}
	]`, string(out))
}

// A struct's VARIANT field reads a shredded VARIANT, whose value column the file declares OPTIONAL or omits.
func TestReaderShreddedVariant(t *testing.T) {
	type row struct {
		ID      int32            `parquet:"name=id, type=INT32"`
		Payload *parquet.Variant `parquet:"name=var, type=VARIANT"`
	}
	type decodedRow struct {
		ID      int32 `parquet:"name=id, type=INT32"`
		Decoded *any  `parquet:"name=var, type=VARIANT"`
	}
	tests := map[string]struct {
		file string
		want any
	}{
		"typed_date":    {file: "case-018.parquet", want: "2024-11-07"},
		"missing_value": {file: "case-041-INVALID.parquet", want: []any{"comedy", "drama"}},
	}
	ctx := context.Background()
	for name, tc := range tests {
		path := filepath.Join("build", "testdata", "shredded_variant", tc.file)
		t.Run(name+"/variant", func(t *testing.T) {
			r, err := parquet.OpenFile[row](ctx, path)
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			rows := make([]row, 1)
			n, err := r.Read(ctx, rows)
			require.NoError(t, err)
			require.EqualValues(t, 1, n)
			got, err := parquet.ConvertVariantValue(*rows[0].Payload)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(name+"/any", func(t *testing.T) {
			r, err := parquet.OpenFile[decodedRow](ctx, path)
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			rows := make([]decodedRow, 1)
			n, err := r.Read(ctx, rows)
			require.NoError(t, err)
			require.EqualValues(t, 1, n)
			require.Equal(t, tc.want, *rows[0].Decoded)
		})
	}
}

func TestReaderPromotedFields(t *testing.T) {
	// A schema can name a field promoted through a nil embedded pointer, which the reader allocates as encoding/json does.
	ctx := context.Background()
	type flat struct {
		A int32  `parquet:"name=a, type=INT32"`
		B *int32 `parquet:"name=b, type=INT32"`
		V any    `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	two := int32(2)
	var buf bytes.Buffer
	require.NoError(t, writeAll(ctx, &buf, []flat{{A: 1, B: &two, V: "x"}, {A: 3}}))
	data := buf.Bytes()
	var nullBuf bytes.Buffer
	require.NoError(t, writeAll(ctx, &nullBuf, []flat{{A: 3}}))
	plainSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=a, inname=A, type=INT32"},{"Tag":"name=b, inname=B, type=INT32, repetitiontype=OPTIONAL"}]}`
	variantSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=a, inname=A, type=INT32"},
		{"Tag":"name=v, inname=V, type=VARIANT, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=metadata, inname=Metadata, type=BYTE_ARRAY"},{"Tag":"name=value, inname=Value, type=BYTE_ARRAY"}]}]}`

	type Inner struct {
		B *int32
		V any
	}
	type row struct {
		A int32
		*Inner
	}
	type hidden struct {
		B *int32
		V any
	}
	type hiddenRow struct {
		A int32
		*hidden
	}
	t.Run("plain", func(t *testing.T) {
		got, err := readRows[row](ctx, data, parquet.WithSchema(plainSchema))
		require.NoError(t, err)
		// A null field leaves the embedded pointer nil.
		require.Equal(t, []row{{A: 1, Inner: &Inner{B: &two}}, {A: 3}}, got)
	})
	t.Run("variant", func(t *testing.T) {
		got, err := readRows[row](ctx, data, parquet.WithSchema(variantSchema))
		require.NoError(t, err)
		require.Equal(t, []row{{A: 1, Inner: &Inner{V: "x"}}, {A: 3}}, got)
	})
	for name, schema := range map[string]string{"unexported-plain": plainSchema, "unexported-variant": variantSchema} {
		t.Run(name, func(t *testing.T) {
			_, err := readRows[hiddenRow](ctx, data, parquet.WithSchema(schema))
			require.ErrorContains(t, err, "cannot set embedded pointer to unexported struct")
			// Rows that leave the field null never need the pointer.
			got, err := readRows[hiddenRow](ctx, nullBuf.Bytes(), parquet.WithSchema(schema))
			require.NoError(t, err)
			require.Equal(t, []hiddenRow{{A: 3}}, got)
		})
	}
}

func TestConvertToJSONFriendlyValueMode(t *testing.T) {
	type priced struct {
		Price int32 `parquet:"name=price, type=INT32, convertedtype=DECIMAL, scale=2, precision=9"`
		Day   int32 `parquet:"name=day, type=INT32, convertedtype=DATE"`
	}
	ctx := context.Background()
	var buf bytes.Buffer
	require.NoError(t, writeAll(ctx, &buf, []priced{{Price: 12345, Day: 19000}}))
	r, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	rows := make([]any, 1)
	n, err := r.Read(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	testCases := map[string]struct {
		opts    []parquet.JSONConvertOption
		want    map[string]any
		wantErr error
	}{
		"raw": {
			opts: []parquet.JSONConvertOption{parquet.WithValueMode(parquet.ValueModeRaw)},
			want: map[string]any{"price": int32(12345), "day": int32(19000)},
		},
		"interpreted": {
			opts: []parquet.JSONConvertOption{parquet.WithValueMode(parquet.ValueModeInterpreted)},
		},
		"unsupported": {
			opts:    []parquet.JSONConvertOption{parquet.WithValueMode(parquet.ValueMode(7))},
			wantErr: parquet.ErrUnsupportedValueMode,
		},
	}
	defaultRows, err := parquet.ConvertToJSONFriendly(rows, r.Schema())
	require.NoError(t, err)

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			converted, err := parquet.ConvertToJSONFriendly(rows, r.Schema(), tc.opts...)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.want == nil {
				require.Equal(t, defaultRows, converted)
				return
			}
			require.Equal(t, []any{tc.want}, converted)
		})
	}
}

// writeSampleFile writes n sample students to a temporary Parquet file and returns its path.
func writeSampleFile(t *testing.T, n int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "students.parquet")
	require.NoError(t, os.WriteFile(path, writeSampleStudents(t, n), 0o600))
	return path
}

func TestOpenFile(t *testing.T) {
	path := writeSampleFile(t, 25)
	var nilCtx context.Context
	testCases := map[string]struct {
		ctx    context.Context
		path   string
		opts   []parquet.ReaderOption
		errMsg string
	}{
		"valid":        {ctx: context.Background(), path: path},
		"missing-file": {ctx: context.Background(), path: filepath.Join(t.TempDir(), "missing.parquet"), errMsg: "no such file or directory"},
		"nil-context":  {ctx: nilCtx, path: path, errMsg: "context is nil"},
		"bad-option":   {ctx: context.Background(), path: path, opts: []parquet.ReaderOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			r, err := parquet.OpenFile[sampleStudent](tc.ctx, tc.path, tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, r)
				return
			}
			require.NoError(t, err)
			rows := make([]sampleStudent, 30)
			n, err := r.Read(context.Background(), rows)
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, int64(25), n)
			require.Equal(t, int64(24), rows[24].ID)
			require.NoError(t, r.Close())
			require.NoError(t, r.Close())
		})
	}

	_, err := parquet.OpenFile[int](context.Background(), path)
	require.EqualError(t, err, "reader type int must be a struct, pointer to struct, or any")
}

func TestReaderIOOptions(t *testing.T) {
	data := writeSampleStudents(t, 25)
	testCases := map[string]struct {
		opt    parquet.ReaderOption
		errMsg string
	}{
		"tail-prefetch-off":     {opt: parquet.WithTailPrefetchSize(-1)},
		"tail-prefetch-small":   {opt: parquet.WithTailPrefetchSize(16)},
		"tail-prefetch-zero":    {opt: parquet.WithTailPrefetchSize(0), errMsg: "WithTailPrefetchSize: value must be positive or -1, got 0"},
		"coalesce-off":          {opt: parquet.WithReadCoalesceGap(-1)},
		"coalesce-adjacent":     {opt: parquet.WithReadCoalesceGap(0)},
		"coalesce-negative":     {opt: parquet.WithReadCoalesceGap(-2), errMsg: "WithReadCoalesceGap: value must be non-negative or -1, got -2"},
		"read-span-small":       {opt: parquet.WithMaxReadSpan(64)},
		"read-span-zero":        {opt: parquet.WithMaxReadSpan(0), errMsg: "WithMaxReadSpan: value must be positive, got 0"},
		"read-memory-unlimited": {opt: parquet.WithReadMemoryLimit(-1)},
		"read-memory-small":     {opt: parquet.WithReadMemoryLimit(128)},
		"read-memory-zero":      {opt: parquet.WithReadMemoryLimit(0), errMsg: "WithReadMemoryLimit: value must be positive or -1, got 0"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			r, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), tc.opt)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, r)
				return
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			var ids []int64
			for row, err := range r.Rows(ctx) {
				require.NoError(t, err)
				ids = append(ids, row.ID)
			}
			require.Len(t, ids, 25)
			require.Equal(t, int64(24), ids[24])
		})
	}
}

// The parquet-tools cat fixture declares five values for a chunk with one three-row page.
func TestTruncatedColumnChunk(t *testing.T) {
	ctx := t.Context()
	for _, operation := range []string{"Read", "Rows", "SkipRows", "ReadColumn", "SkipColumn"} {
		t.Run(operation, func(t *testing.T) {
			const path = "testdata/column-chunk.parquet.truncated"
			var err error
			switch operation {
			case "ReadColumn", "SkipColumn":
				r, openErr := parquet.OpenColumnFile(ctx, path)
				require.NoError(t, openErr)
				t.Cleanup(func() { require.NoError(t, r.Close()) })
				if operation == "ReadColumn" {
					_, _, _, err = r.ReadColumn(ctx, leafAt(r.Schema(), 0), 5)
				} else {
					err = r.SkipColumnRows(ctx, leafAt(r.Schema(), 0), 5)
				}
			default:
				r, openErr := parquet.OpenFile[any](ctx, path, parquet.WithNP(1))
				require.NoError(t, openErr)
				t.Cleanup(func() { require.NoError(t, r.Close()) })
				switch operation {
				case "Read":
					_, err = r.Read(ctx, make([]any, 5))
				case "SkipRows":
					err = r.SkipRows(ctx, 5)
				case "Rows":
					for _, rowErr := range r.Rows(ctx) {
						err = rowErr
					}
				}
			}
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.ErrorIs(t, err, parquet.ErrInvalidFile)
			require.NotErrorIs(t, err, io.EOF)
		})
	}
}

func TestNamedBinaryAndByteList(t *testing.T) {
	type octet byte
	type data []octet
	type row struct {
		Raw  data    `parquet:"name=raw,type=BYTE_ARRAY"`
		List []uint8 `parquet:"name=list,type=LIST,valuetype=INT32,valueconvertedtype=UINT_8"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	want := []row{{data{0, 255}, []byte{0, 128, 255}}, {data{}, []byte{}}}
	for _, v := range want {
		require.NoError(t, w.Write(ctx, v))
	}
	require.NoError(t, w.Close())
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	got := make([]row, len(want))
	n, err := r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, int64(len(want)), n)
	require.Equal(t, want, got)
}
