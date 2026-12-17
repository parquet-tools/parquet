package writer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/internal/schema"
)

func TestWriteStopRetriesAfterSchemaRepair(t *testing.T) {
	type record struct {
		X int32 `parquet:"name=x, type=INT32"`
		Y int32 `parquet:"name=y, type=INT32"`
	}
	for _, tc := range []struct {
		name string
		edit func(*ParquetWriter)
		want string
	}{
		{"typed-root", func(pw *ParquetWriter) { pw.Footer.Schema[0].Type = common.ToPtr(format.Type_INT32) }, "has physical type"},
		{"missing-child", func(pw *ParquetWriter) { pw.Footer.Schema[0].NumChildren = common.ToPtr(int32(3)) }, "unfulfilled child"},
		{"nil-element", func(pw *ParquetWriter) { pw.Footer.Schema[1] = nil }, "element 1 is nil"},
		{"duplicate-external-name", func(pw *ParquetWriter) { pw.SchemaHandler.Infos[2].ExName = pw.SchemaHandler.Infos[1].ExName }, "duplicate column name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pw, buf, err := createTestParquetWriter(new(record))
			require.NoError(t, err)
			row := record{X: 5, Y: 8}
			require.NoError(t, pw.Write(ctx, row))
			require.NoError(t, pw.Flush(ctx, true))
			before := bytes.Clone(buf.Bytes())
			// Edit a copy so the original footer can be restored for the retry.
			original := pw.Footer.Schema
			pw.Footer.Schema = make([]*format.SchemaElement, len(original))
			for i, se := range original {
				clone := *se
				pw.Footer.Schema[i] = &clone
			}
			name := pw.SchemaHandler.Infos[2].ExName
			tc.edit(pw)
			require.ErrorContains(t, pw.WriteStop(ctx), tc.want)
			require.False(t, pw.Stopped())
			require.Equal(t, before, buf.Bytes())
			pw.Footer.Schema = original
			pw.SchemaHandler.Infos[2].ExName = name
			require.NoError(t, pw.WriteStop(ctx))
			require.True(t, pw.Stopped())
			pr, _, err := createTestParquetReader(buf.Bytes(), new(record))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			got := make([]record, 1)
			require.NoError(t, pr.Read(ctx, &got))
			require.Equal(t, row, got[0])
		})
	}
}

func TestWriteStopUsesExternalNames(t *testing.T) {
	type record struct {
		X int32 `parquet:"name=x, type=INT32"`
		Y int32 `parquet:"name=y, type=INT32"`
	}
	pw, buf, err := createTestParquetWriter(new(record))
	require.NoError(t, err)
	row := record{X: 3, Y: 7}
	ctx := t.Context()
	require.NoError(t, pw.Write(ctx, row))
	require.NoError(t, pw.Flush(ctx, true))
	pw.Footer.Schema[2].Name = pw.Footer.Schema[1].Name
	require.NoError(t, pw.WriteStop(ctx))
	pr, _, err := createTestParquetReader(buf.Bytes(), new(record))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
	require.Equal(t, "x", pr.Footer.Schema[1].Name)
	require.Equal(t, "y", pr.Footer.Schema[2].Name)
	got := make([]record, 1)
	require.NoError(t, pr.Read(ctx, &got))
	require.Equal(t, row, got[0])
}

func TestWriteStopAcceptsEmptyColumnName(t *testing.T) {
	type finalizer interface{ WriteStop(context.Context) error }
	ctx := t.Context()
	for _, tc := range []struct {
		name string
		open func(io.Writer) (finalizer, error)
	}{
		{"raw", func(f io.Writer) (finalizer, error) {
			elements := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, {Name: "", Type: common.ToPtr(format.Type_INT32)}}
			return NewParquetWriter(ctx, f, elements)
		}},
		{"json", func(f io.Writer) (finalizer, error) {
			return NewJSONWriter(ctx, `{"Tag":"name=root","Fields":[{"Tag":"name=, type=INT32"}]}`, f)
		}},
		{"csv", func(f io.Writer) (finalizer, error) {
			return NewCSVWriter(ctx, []string{"name=, type=INT32"}, f)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := tc.open(&buf)
			require.NoError(t, err)
			require.NoError(t, pw.WriteStop(ctx))
			pr, err := reader.NewParquetColumnReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			require.NoError(t, err)
			require.Len(t, pr.Footer.Schema, 2)
			require.Empty(t, pr.Footer.Schema[1].Name)
		})
	}
}

func TestColumnOrders(t *testing.T) {
	t.Run("struct_writer", func(t *testing.T) {
		type Entry struct {
			Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
			Age   int32  `parquet:"name=age, type=INT32"`
			Score int64  `parquet:"name=score, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(context.Background(), Entry{Name: "alice", Age: 30, Score: 100}))
		require.NoError(t, pw.WriteStop(context.Background()))

		pr, _, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)

		require.NotNil(t, pr.Footer.ColumnOrders, "ColumnOrders should be set in footer")
		require.Equal(t, 3, len(pr.Footer.ColumnOrders), "one ColumnOrder per leaf column")
		for i, co := range pr.Footer.ColumnOrders {
			require.NotNil(t, co.TYPE_ORDER, "ColumnOrder[%d] should have TYPE_ORDER set", i)
		}
	})

	t.Run("zero_rows", func(t *testing.T) {
		type Entry struct {
			X int32  `parquet:"name=x, type=INT32"`
			Y string `parquet:"name=y, type=BYTE_ARRAY, convertedtype=UTF8"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.WriteStop(context.Background()))

		pr, _, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)

		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 2, len(pr.Footer.ColumnOrders))
	})

	t.Run("nested_schema", func(t *testing.T) {
		type Inner struct {
			A int32 `parquet:"name=a, type=INT32"`
			B int32 `parquet:"name=b, type=INT32"`
		}
		type Outer struct {
			Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
			Inner Inner  `parquet:"name=inner"`
		}

		pw, buf, err := createTestParquetWriter(new(Outer), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(context.Background(), Outer{Name: "test", Inner: Inner{A: 1, B: 2}}))
		require.NoError(t, pw.WriteStop(context.Background()))

		pr, _, err := createTestParquetReader(buf.Bytes(), new(Outer), reader.WithNP(1))
		require.NoError(t, err)

		// 3 leaf columns: name, inner.a, inner.b
		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 3, len(pr.Footer.ColumnOrders))
	})

	t.Run("csv_writer", func(t *testing.T) {
		md := []string{
			"name=name, type=BYTE_ARRAY, convertedtype=UTF8",
			"name=age, type=INT32",
		}

		var buf bytes.Buffer
		fw := &buf
		cw, err := NewCSVWriter(context.Background(), md, fw, WithNP(1))
		require.NoError(t, err)

		name := "alice"
		age := "30"
		require.NoError(t, cw.WriteString(context.Background(), []*string{&name, &age}))
		require.NoError(t, cw.WriteStop(context.Background()))

		pf := bytes.NewReader(buf.Bytes())
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(context.Background(), pf, pf.Size(), nil, reader.WithNP(1))
		require.NoError(t, err)

		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 2, len(pr.Footer.ColumnOrders))
	})

	t.Run("json_writer", func(t *testing.T) {
		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
				{"Tag": "name=age, type=INT32"}
			]
		}`

		var buf bytes.Buffer
		fw := &buf
		jw, err := NewJSONWriter(context.Background(), jsonSchema, fw, WithNP(1))
		require.NoError(t, err)

		require.NoError(t, jw.Write(context.Background(), `{"name":"alice","age":30}`))
		require.NoError(t, jw.WriteStop(context.Background()))

		pf := bytes.NewReader(buf.Bytes())
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(context.Background(), pf, pf.Size(), nil, reader.WithNP(1))
		require.NoError(t, err)

		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 2, len(pr.Footer.ColumnOrders))
	})
}

func TestWrite_AfterStop(t *testing.T) {
	type SimpleStruct struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	pw, _, err := createTestParquetWriter(new(SimpleStruct), WithNP(1))
	require.NoError(t, err)

	require.NoError(t, pw.Write(context.Background(), SimpleStruct{Name: "test"}))
	require.NoError(t, pw.WriteStop(context.Background()))

	// Writing after stop should return error
	err = pw.Write(context.Background(), SimpleStruct{Name: "after_stop"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "stopped")
}

func TestWrite_NilSchemaHandler(t *testing.T) {
	var buf bytes.Buffer
	pw, err := NewParquetWriter(context.Background(), &buf, nil, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, pw)

	// Write should return an error, not panic, when SchemaHandler is nil
	err = pw.Write(context.Background(), "some data")
	require.Error(t, err)
	require.Contains(t, err.Error(), "schema handler not initialized")
}

// TestNewParquetWriter_SchemaHandlerInput covers the *schema.SchemaHandler branch.

func TestWrite_PointerInput(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	pw, _, err := createTestParquetWriter(new(S), WithNP(1))
	require.NoError(t, err)

	val := S{ID: 99}
	// Pass a pointer — Write should dereference it.
	require.NoError(t, pw.Write(context.Background(), &val))
	require.NoError(t, pw.WriteStop(context.Background()))
}

func TestWrite_CopiesCallerValues(t *testing.T) {
	type inner struct {
		S []byte `parquet:"name=s, type=BYTE_ARRAY"`
	}
	type record struct {
		Bytes     []byte           `parquet:"name=bytes, type=BYTE_ARRAY"`
		Opt       *int32           `parquet:"name=opt, type=INT32, repetitiontype=OPTIONAL"`
		List      []int64          `parquet:"name=list, type=LIST, valuetype=INT64"`
		Map       map[string]int32 `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		Nested    inner            `parquet:"name=nested"`
		NestedPtr *inner           `parquet:"name=nested_ptr, repetitiontype=OPTIONAL"`
		Variant   any              `parquet:"name=variant, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	const rows = 3
	// fill rewrites every part of r that is shared with the caller, in place.
	fill := func(r *record, i int) {
		b := byte('a' + i)
		r.Bytes[0], *r.Opt, r.List[0], r.Map["k"] = b, int32(i), int64(i), int32(i)
		r.Nested.S[0], r.NestedPtr.S[0] = b, b
		r.Variant.(map[string]any)["n"] = int64(i)
	}
	snapshot := func(i int) record {
		r := record{
			Bytes: []byte{0}, Opt: new(int32), List: []int64{0}, Map: map[string]int32{},
			Nested: inner{S: []byte{0}}, NestedPtr: &inner{S: []byte{0}}, Variant: map[string]any{},
		}
		fill(&r, i)
		return r
	}

	for name, byPointer := range map[string]bool{"value": false, "pointer": true} {
		t.Run(name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(new(record), WithNP(1))
			require.NoError(t, err)
			reused := snapshot(0)
			for i := range rows {
				fill(&reused, i)
				if byPointer {
					require.NoError(t, pw.Write(context.Background(), &reused))
				} else {
					require.NoError(t, pw.Write(context.Background(), reused))
				}
			}
			// A caller that keeps changing its value after the last Write must not reach the file.
			fill(&reused, rows)
			require.NoError(t, pw.WriteStop(context.Background()))

			pr, _, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithNP(1))
			require.NoError(t, err)
			got := make([]record, rows)
			//nolint:staticcheck
			require.NoError(t, pr.Read(context.Background(), &got))
			for i := range rows {
				want := snapshot(i)
				require.Equal(t, want.Bytes, got[i].Bytes, "row %d", i)
				require.Equal(t, want.Opt, got[i].Opt, "row %d", i)
				require.Equal(t, want.List, got[i].List, "row %d", i)
				require.Equal(t, want.Map, got[i].Map, "row %d", i)
				require.Equal(t, want.Nested, got[i].Nested, "row %d", i)
				require.Equal(t, want.NestedPtr, got[i].NestedPtr, "row %d", i)
				require.Equal(t, want.Variant, got[i].Variant, "row %d", i)
			}
		})
	}
}

// Only the parts of a row the schema writes are copied, so a value it never reads may
// refer back to itself, as marshaling already allowed.
func TestWrite_CopiesOnlySchemaFields(t *testing.T) {
	type item struct {
		V    int32 `parquet:"name=v, type=INT32"`
		Meta any
	}
	type record struct {
		ID    int64           `parquet:"name=id, type=INT64"`
		Items []item          `parquet:"name=items, type=LIST"`
		ByKey map[string]item `parquet:"name=by_key, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8"`
		Meta  any
	}
	// untyped has the JSON schema's column without its tags, so rows match by field name.
	type untyped struct {
		ID   int64
		Meta any
	}
	type idOnly struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	jsonSchema := `{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=id, inname=ID, type=INT64"}]}`
	testCases := map[string]struct {
		schema any
		row    any
		want   any
	}{
		"struct": {
			new(record),
			record{ID: 1, Items: []item{{V: 2, Meta: cyclic}}, ByKey: map[string]item{"k": {V: 3, Meta: cyclic}}, Meta: cyclic},
			&record{ID: 1, Items: []item{{V: 2}}, ByKey: map[string]item{"k": {V: 3}}},
		},
		"json-schema": {jsonSchema, untyped{ID: 1, Meta: cyclic}, &idOnly{ID: 1}},
		"map-row":     {jsonSchema, map[string]any{"ID": int64(1), "Meta": cyclic}, &idOnly{ID: 1}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(tc.schema, WithNP(1))
			require.NoError(t, err)
			require.NoError(t, pw.Write(context.Background(), tc.row))
			require.NoError(t, pw.WriteStop(context.Background()))

			pr, _, err := createTestParquetReader(buf.Bytes(), tc.want, reader.WithNP(1))
			require.NoError(t, err)
			got := reflect.New(reflect.SliceOf(reflect.TypeOf(tc.want).Elem()))
			got.Elem().Set(reflect.MakeSlice(got.Elem().Type(), 1, 1))
			//nolint:staticcheck
			require.NoError(t, pr.Read(context.Background(), got.Interface()))
			require.Equal(t, reflect.ValueOf(tc.want).Elem().Interface(), got.Elem().Index(0).Interface())
		})
	}
}

// A flush must drop the rows it wrote, which may be large copies, rather than keep them
// reachable through the reused buffer until the writer is collected.
func TestFlush_ReleasesBufferedRows(t *testing.T) {
	type record struct {
		Payload []byte `parquet:"name=payload, type=BYTE_ARRAY"`
	}
	pw, _, err := createTestParquetWriter(new(record), WithNP(1))
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, pw.Write(context.Background(), record{Payload: []byte("payload")}))
	}
	require.NoError(t, pw.Flush(context.Background(), true))
	require.Equal(t, int64(0), pw.rowEncoder.NumRows())
	require.Equal(t, int64(0), pw.rowEncoder.BufferedBytes())
}

func TestWrite_MutatingCallerBufferDoesNotAffectWrittenRows(t *testing.T) {
	type record struct {
		Bytes []byte `parquet:"name=bytes, type=BYTE_ARRAY"`
	}
	want := []string{"a", "b", "c"}
	pw, buf, err := createTestParquetWriter(new(record), WithNP(1))
	require.NoError(t, err)
	reused := record{Bytes: []byte{0}}
	for i := range len(want) {
		reused.Bytes[0] = byte('a' + i)
		require.NoError(t, pw.Write(context.Background(), reused))
	}
	reused.Bytes[0] = 'z'
	require.NoError(t, pw.WriteStop(context.Background()))

	pr, _, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithNP(1))
	require.NoError(t, err)
	got := make([]record, len(want))
	//nolint:staticcheck
	require.NoError(t, pr.Read(context.Background(), &got))
	for i, w := range want {
		require.Equal(t, w, string(got[i].Bytes), "row %d", i)
	}
}

// Copying a row must not change what nil and empty slices write.
func TestWrite_NilAndEmptySlices(t *testing.T) {
	type record struct {
		List    []int64  `parquet:"name=list, type=LIST, valuetype=INT64"`
		Strs    []string `parquet:"name=strs, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
		OptList *[]int64 `parquet:"name=opt_list, type=LIST, valuetype=INT64, repetitiontype=OPTIONAL"`
		Variant any      `parquet:"name=variant, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	empty := []int64{}
	rows := []record{
		{},
		{List: []int64{}, Strs: []string{}, OptList: &empty, Variant: []any{}},
		{Variant: map[string]any{"a": []any{}}},
	}
	pw, buf, err := createTestParquetWriter(new(record), WithNP(1))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.Write(context.Background(), r))
	}
	require.NoError(t, pw.WriteStop(context.Background()))

	pr, _, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithNP(1))
	require.NoError(t, err)
	got := make([]record, len(rows))
	//nolint:staticcheck
	require.NoError(t, pr.Read(context.Background(), &got))
	// A required LIST reads back empty whether it was written nil or empty; only the
	// optional one keeps a null apart from an empty list.
	require.Equal(t, []record{
		{List: []int64{}, Strs: []string{}},
		{List: []int64{}, Strs: []string{}, OptList: &empty, Variant: []any{}},
		{List: []int64{}, Strs: []string{}, Variant: map[string]any{"a": []any{}}},
	}, got)
}

// TestWriteStop_FooterWriteError covers the "write footer" error path in WriteStop.
// Uses a writer that succeeds only the first write (PAR1 magic) and fails all subsequent writes.

func TestWriteStop_FooterWriteError(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	fw := &firstSuccessThenFail{}
	pw, err := NewParquetWriter(context.Background(), fw, new(S), WithNP(1))
	require.NoError(t, err)

	err = pw.WriteStop(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "write footer")
}

// TestWriteStop_ColumnIndexWriteError covers the writeColumnIndexes write error path.
// Writes data to populate column indexes, then replaces PFile with a failing writer.

func TestWriteStop_ColumnIndexWriteError(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	pw, _, err := createTestParquetWriter(new(S), WithNP(1))
	require.NoError(t, err)

	require.NoError(t, pw.Write(context.Background(), S{ID: 1}))
	// Flush to populate column indexes, then replace writer so WriteStop IO fails.
	require.NoError(t, pw.Flush(context.Background(), true))
	pw.PFile = &invalidFileWriter{}

	err = pw.WriteStop(context.Background())
	require.Error(t, err)
}

type failOnWriteN struct {
	failOn int
	count  int
}

func (w *failOnWriteN) Write(data []byte) (int, error) {
	w.count++
	if w.count == w.failOn {
		return 0, errWrite
	}
	return len(data), nil
}

func TestBuildChunkMapMissingDictionaryRecorder(t *testing.T) {
	tag, err := schema.StringToTag("name=dict_col, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY")
	require.NoError(t, err)

	pw := &ParquetWriter{
		SchemaHandler: &schema.SchemaHandler{
			MapIndex: map[string]int32{},
		},
		pagesMapBuf: map[string][]*layout.Page{
			"dict_col": {
				{
					Info: tag,
				},
			},
		},
	}

	chunkMap, err := pw.buildChunkMap()
	require.Error(t, err)
	require.Nil(t, chunkMap)
	require.Contains(t, err.Error(), "missing dictionary recorder")
}

func TestBuildChunkMapPagesToChunkError(t *testing.T) {
	pw := &ParquetWriter{
		SchemaHandler: &schema.SchemaHandler{
			MapIndex: map[string]int32{},
		},
		pagesMapBuf: map[string][]*layout.Page{
			"empty_col": {},
		},
	}

	chunkMap, err := pw.buildChunkMap()
	require.Error(t, err)
	require.Nil(t, chunkMap)
	require.Contains(t, err.Error(), "convert pages to chunk")
}

func TestFlushBuildChunkMapError(t *testing.T) {
	tag, err := schema.StringToTag("name=dict_col, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY")
	require.NoError(t, err)
	tag.Encoding = format.Encoding_RLE_DICTIONARY

	pw := &ParquetWriter{
		SchemaHandler: &schema.SchemaHandler{
			MapIndex: map[string]int32{},
		},
		pagesMapBuf: map[string][]*layout.Page{
			"dict_col": {
				{
					Info: tag,
				},
			},
		},
	}

	err = pw.Flush(context.Background(), true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing dictionary recorder")
}

func TestWriteStopIndexAndBloomFilterWriteErrors(t *testing.T) {
	type record struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	for _, tc := range []struct {
		name  string
		setup func(*ParquetWriter)
		want  string
	}{
		{"offset", func(pw *ParquetWriter) {}, "write offset index"},
		{"bloom", func(pw *ParquetWriter) {
			pw.offsetIndexes = nil
			pw.bloomFilterData = [][]byte{[]byte("bloom-data")}
		}, "write bloom filter"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pw, _, err := createTestParquetWriter(new(record))
			require.NoError(t, err)
			require.NoError(t, pw.Write(t.Context(), record{ID: 1}))
			require.NoError(t, pw.Flush(t.Context(), true))
			pw.columnIndexes = nil
			tc.setup(pw)
			pw.PFile = &invalidFileWriter{}
			err = pw.WriteStop(t.Context())
			require.ErrorIs(t, err, errWrite)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestWriteStopTailWriteErrors(t *testing.T) {
	tests := []struct {
		name        string
		failOnWrite int
		want        string
	}{
		{
			name:        "footer_size",
			failOnWrite: 3, // PAR1 during init, footer, then footer size
			want:        "write footer size",
		},
		{
			name:        "magic_tail",
			failOnWrite: 4, // PAR1 during init, footer, footer size, then PAR1 tail
			want:        "write magic tail",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type Entry struct {
				ID int32 `parquet:"name=id, type=INT32"`
			}

			fw := &failOnWriteN{failOn: tt.failOnWrite}
			pw, err := NewParquetWriter(context.Background(), fw, new(Entry), WithNP(1))
			require.NoError(t, err)

			err = pw.WriteStop(context.Background())
			require.Error(t, err)
			require.True(t, errors.Is(err, errWrite), "expected %v to wrap %v", err, errWrite)
			require.Contains(t, err.Error(), tt.want)
		})
	}
}

func TestWriteStopAfterFailure(t *testing.T) {
	tests := []struct {
		name        string
		failOnWrite int
		want        string
	}{
		{
			name:        "footer",
			failOnWrite: 2,
			want:        "write footer",
		},
		{
			name:        "footer_size",
			failOnWrite: 3,
			want:        "write footer size",
		},
		{
			name:        "magic_tail",
			failOnWrite: 4,
			want:        "write magic tail",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type Entry struct {
				ID int32 `parquet:"name=id, type=INT32"`
			}

			fw := &failOnWriteN{failOn: tt.failOnWrite}
			pw, err := NewParquetWriter(context.Background(), fw, new(Entry), WithNP(1))
			require.NoError(t, err)

			err = pw.WriteStop(context.Background())
			require.ErrorIs(t, err, errWrite)
			require.Contains(t, err.Error(), tt.want)
			writeCount := fw.count

			err = pw.WriteStop(context.Background())
			require.ErrorIs(t, err, errWrite)
			require.Contains(t, err.Error(), "previous WriteStop failed; file is incomplete")
			require.Equal(t, writeCount, fw.count)
		})
	}
}

func TestWriteRejectsNilRow(t *testing.T) {
	type row struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	pw, _, err := createTestParquetWriter(new(row))
	require.NoError(t, err)
	for name, value := range map[string]any{"nil": nil, "nil_pointer": (*row)(nil)} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, pw.Write(context.Background(), value), "nil row")
		})
	}
	require.NoError(t, pw.Write(context.Background(), &row{ID: 1}))
	require.NoError(t, pw.WriteStop(context.Background()))
	require.EqualValues(t, 1, pw.Footer.NumRows)
}

func TestWriteSnapshotsNestedByteFields(t *testing.T) {
	type nested struct {
		Value []byte `parquet:"name=value,type=BYTE_ARRAY"`
	}
	type row struct {
		Optional *[]byte           `parquet:"name=optional,type=BYTE_ARRAY,repetitiontype=OPTIONAL"`
		Repeated [][]byte          `parquet:"name=repeated,type=BYTE_ARRAY,repetitiontype=REPEATED"`
		List     [][]byte          `parquet:"name=list,type=LIST,valuetype=BYTE_ARRAY"`
		Map      map[string][]byte `parquet:"name=map,type=MAP,keytype=BYTE_ARRAY,valuetype=BYTE_ARRAY"`
		Nested   nested            `parquet:"name=nested"`
	}
	newRow := func(opt *[]byte) row {
		return row{
			Optional: opt,
			Repeated: [][]byte{[]byte("repeated"), {}},
			List:     [][]byte{{}, []byte("list")},
			Map:      map[string][]byte{"full": []byte("map"), "empty": {}},
			Nested:   nested{[]byte("nested")},
		}
	}
	ctx := t.Context()
	pw, buf, err := createTestParquetWriter(new(row), WithPageSize(1<<20))
	require.NoError(t, err)
	newRows := func() []row {
		full, empty := []byte("optional"), []byte{}
		return []row{newRow(&full), newRow(nil), newRow(&empty)}
	}
	want := newRows()
	for _, src := range newRows() {
		require.NoError(t, pw.Write(ctx, src))
		if src.Optional != nil {
			clear(*src.Optional)
			*src.Optional = []byte("replacement")
		}
		clear(src.Repeated[0])
		src.Repeated[1] = []byte("replacement")
		clear(src.List[1])
		src.List[0] = []byte("replacement")
		clear(src.Map["full"])
		delete(src.Map, "empty")
		clear(src.Nested.Value)
	}
	require.Equal(t, int64(len(want)), pw.rowEncoder.NumRows(), "rows must still be buffered when the caller mutates them")
	require.NoError(t, pw.WriteStop(ctx))
	pr, _, err := createTestParquetReader(buf.Bytes(), new(row))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
	got := make([]row, len(want))
	require.NoError(t, pr.Read(ctx, &got))
	require.Equal(t, want, got)
}

func TestWrite_BadRowRejectedAndWriterStaysUsable(t *testing.T) {
	ctx := t.Context()

	t.Run("struct_bad_fixed_len_and_cyclic_variant", func(t *testing.T) {
		type node struct {
			ID     int64  `parquet:"name=id, type=INT64"`
			Code   []byte `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
			Extra  any    `parquet:"name=extra, type=VARIANT, repetitiontype=OPTIONAL"`
			Parent *node  // untagged self-reference must never be walked
		}
		pw, buf, err := createTestParquetWriter(new(node), WithNP(1))
		require.NoError(t, err)

		n0 := node{ID: 10, Code: []byte("ABCD"), Extra: map[string]any{"k": "v"}}
		n0.Parent = &n0
		require.NoError(t, pw.Write(ctx, n0))

		// Bad fixed-len row rejected at row 1.
		err = pw.Write(ctx, node{ID: 11, Code: []byte("BAD")})
		var rowErr *perr.RowError
		require.ErrorAs(t, err, &rowErr)
		require.Equal(t, int64(1), rowErr.Row)

		// Cyclic VARIANT rejected at row 1 (still 1 accepted row).
		cyc := map[string]any{}
		cyc["self"] = cyc
		err = pw.Write(ctx, node{ID: 12, Code: []byte("EFGH"), Extra: cyc})
		require.ErrorAs(t, err, &rowErr)
		require.Equal(t, int64(1), rowErr.Row)
		require.ErrorContains(t, err, "cycle")

		// Subsequent valid row succeeds cleanly.
		require.NoError(t, pw.Write(ctx, node{ID: 20, Code: []byte("WXYZ")}))
		require.NoError(t, pw.WriteStop(ctx))

		pr, _, err := createTestParquetReader(buf.Bytes(), new(node))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		require.Equal(t, int64(2), pr.GetNumRows())
		got := make([]node, 2)
		require.NoError(t, pr.Read(ctx, &got))
		require.Equal(t, int64(10), got[0].ID)
		require.Equal(t, []byte("ABCD"), got[0].Code)
		require.Equal(t, int64(20), got[1].ID)
		require.Equal(t, []byte("WXYZ"), got[1].Code)
	})

	t.Run("csv_and_json_stay_usable_after_bad_row", func(t *testing.T) {
		var csvBuf bytes.Buffer
		cw, err := NewCSVWriter(ctx, []string{"name=id, type=INT32", "name=code, type=FIXED_LEN_BYTE_ARRAY, length=2"}, &csvBuf)
		require.NoError(t, err)
		require.NoError(t, cw.Write(ctx, []any{int32(1), "ab"}))
		err = cw.Write(ctx, []any{int32(2), "too-long"})
		var rowErr *perr.RowError
		require.ErrorAs(t, err, &rowErr)
		require.Equal(t, int64(1), rowErr.Row)
		require.NoError(t, cw.Write(ctx, []any{int32(3), "cd"}))
		require.NoError(t, cw.WriteStop(ctx))

		pr, err := reader.NewParquetReader(ctx, bytes.NewReader(csvBuf.Bytes()), int64(csvBuf.Len()), nil)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		require.Equal(t, int64(2), pr.GetNumRows())

		var jsonBuf bytes.Buffer
		jw, err := NewJSONWriter(ctx, `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT32"}]}`, &jsonBuf)
		require.NoError(t, err)
		require.NoError(t, jw.Write(ctx, `{"id":1}`))
		err = jw.Write(ctx, `{"id":"not-an-int"}`)
		require.ErrorAs(t, err, &rowErr)
		require.Equal(t, int64(1), rowErr.Row)
		require.NoError(t, jw.Write(ctx, `{"id":2}`))
		require.NoError(t, jw.WriteStop(ctx))

		jpr, err := reader.NewParquetReader(ctx, bytes.NewReader(jsonBuf.Bytes()), int64(jsonBuf.Len()), nil)
		require.NoError(t, err)
		defer func() { require.NoError(t, jpr.ReadStop(ctx)) }()
		require.Equal(t, int64(2), jpr.GetNumRows())
	})
}

func TestFlush_FailedFileWriteMarksFileIncompleteAndClosedRejects(t *testing.T) {
	type rec struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}
	ctx := t.Context()

	t.Run("incomplete_file_after_flush_io_error", func(t *testing.T) {
		fw := &failingAfterHeaderWriter{failAfter: 4}
		pw, err := NewParquetWriter(ctx, fw, new(rec), WithNP(1))
		require.NoError(t, err)
		require.NoError(t, pw.Write(ctx, rec{ID: 1}))

		err = pw.Flush(ctx, true)
		require.ErrorIs(t, err, perr.ErrIncompleteFile)

		// Subsequent Write, Flush, and WriteStop all report ErrIncompleteFile.
		require.ErrorIs(t, pw.Write(ctx, rec{ID: 2}), perr.ErrIncompleteFile)
		require.ErrorIs(t, pw.Flush(ctx, true), perr.ErrIncompleteFile)
		require.ErrorIs(t, pw.WriteStop(ctx), perr.ErrIncompleteFile)
		require.ErrorIs(t, pw.WriteStop(ctx), perr.ErrIncompleteFile)
	})

	t.Run("closed_writer_rejects_write_and_flush", func(t *testing.T) {
		pw, _, err := createTestParquetWriter(new(rec), WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck // testing nil context guard
		require.ErrorIs(t, pw.WriteStop(nil), perr.ErrInvalidOption)
		require.NoError(t, pw.WriteStop(ctx))
		require.ErrorIs(t, pw.Write(ctx, rec{ID: 1}), perr.ErrWriterClosed)
		require.ErrorIs(t, pw.Flush(ctx, true), perr.ErrWriterClosed)

		// Auto-flush I/O failure propagates from Write as ErrIncompleteFile.
		fw2 := &failingAfterHeaderWriter{failAfter: 4}
		pw2, err := NewParquetWriter(ctx, fw2, new(rec), WithNP(1), WithPageSize(8), WithRowGroupSize(8))
		require.NoError(t, err)
		var flushErr error
		for i := range 20 {
			if flushErr = pw2.Write(ctx, rec{ID: int64(i)}); flushErr != nil {
				break
			}
		}
		require.ErrorIs(t, flushErr, perr.ErrIncompleteFile)

		// CSVWriter and JSONWriter v2 encoding validation errors & nil context.
		var buf bytes.Buffer
		cw, err := NewCSVWriter(ctx, []string{"name=a, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"}, &buf, WithDataPageVersion(2))
		require.NoError(t, err)
		require.Error(t, cw.Write(ctx, []any{"x"}))
		s := "x"
		require.Error(t, cw.WriteString(ctx, []*string{&s}))

		jw, err := NewJSONWriter(ctx, `{"Tag":"name=root","Fields":[{"Tag":"name=a, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"}]}`, &buf, WithDataPageVersion(2))
		require.NoError(t, err)
		//nolint:staticcheck // testing nil context guard
		require.ErrorIs(t, jw.Write(nil, `{"a":"x"}`), perr.ErrInvalidOption)
		require.Error(t, jw.Write(ctx, `{"a":"x"}`))
	})
}

func TestFlushTables_AtomicRollbackOnError(t *testing.T) {
	type rec struct {
		Dict  string `parquet:"name=dict, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		Plain string `parquet:"name=plain, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
	}
	ctx := t.Context()
	pw, _, err := createTestParquetWriter(new(rec), WithNP(1))
	require.NoError(t, err)

	// First batch commits cleanly so DictRecs already exists for "Dict".
	require.NoError(t, pw.Write(ctx, rec{Dict: "alpha", Plain: "p1"}))
	require.NoError(t, pw.Flush(ctx, false))
	require.Equal(t, int64(1), pw.numRows)
	dictCol := pw.SchemaHandler.ValueColumns[0]
	v, ok := pw.DictRecs.Load(dictCol)
	require.True(t, ok)
	dictRec := v.(*layout.DictRecType)
	require.Equal(t, []any{"alpha"}, dictRec.DictSlice)

	// Buffer a second batch, then trigger a flush failure via an invalid compression codec on
	// the plain column while the dict column adds "beta". Pages, dict entries, and row count
	// must roll back completely.
	require.NoError(t, pw.Write(ctx, rec{Dict: "beta", Plain: "p2"}))
	origCodec := pw.compressionType
	pw.compressionType = format.CompressionCodec(99)
	err = pw.Flush(ctx, false)
	pw.compressionType = origCodec
	require.Error(t, err)
	require.Equal(t, int64(1), pw.numRows)
	require.Equal(t, int64(1), pw.Footer.NumRows)
	require.Equal(t, []any{"alpha"}, dictRec.DictSlice)
	require.Len(t, pw.pagesMapBuf[dictCol], 1)

	// Writer remains usable after failed flushTables.
	require.NoError(t, pw.Write(ctx, rec{Dict: "gamma", Plain: "p3"}))
	require.NoError(t, pw.WriteStop(ctx))

	require.Equal(t, int64(3), pw.Footer.NumRows)

	// Also verify a brand-new DictRec created during a failed flush is deleted on rollback.
	pw2, _, err := createTestParquetWriter(new(rec), WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw2.Write(ctx, rec{Dict: "first", Plain: "p1"}))
	pw2.compressionType = format.CompressionCodec(99)
	require.Error(t, pw2.flushTables())
	_, exists := pw2.DictRecs.Load(dictCol)
	require.False(t, exists)
	require.Empty(t, pw2.pagesMapBuf)
}

func TestFlushThreshold(t *testing.T) {
	type row struct {
		Payload string `parquet:"name=payload, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	testCases := map[string]struct {
		opts          []WriterOption
		wantRowGroups int
	}{
		"no-threshold": {wantRowGroups: 1},
		// The default 8 KiB pages would hold all 50 rows, so the groups split only if the threshold caps both the row batch and the row group.
		"threshold-256": {opts: []WriterOption{WithFlushThreshold(256)}, wantRowGroups: 3},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(context.Background(), &buf, new(row), append([]WriterOption{WithNP(1)}, tc.opts...)...)
			require.NoError(t, err)
			for i := range 50 {
				require.NoError(t, pw.Write(context.Background(), row{Payload: strconv.Itoa(i) + "_0123456789abcdef"}))
			}
			require.NoError(t, pw.WriteStop(context.Background()))
			require.Len(t, pw.Footer.RowGroups, tc.wantRowGroups)
			require.Equal(t, int64(50), pw.Footer.NumRows)
		})
	}
}

func TestFlushRechecksBufferedRowsAndPages(t *testing.T) {
	for _, enc := range []string{"PLAIN", "RLE_DICTIONARY"} {
		t.Run(enc, func(t *testing.T) {
			ctx := t.Context()
			var buf bytes.Buffer
			w, err := NewParquetWriter(ctx, &buf, `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32,encoding=`+enc+`"}]}`, WithNP(1), WithPageSize(16))
			require.NoError(t, err)
			checkPhysicalType := func() {
				t.Helper()
				leaf := w.Footer.Schema[1]
				original := leaf.Type
				before := buf.Len()
				leaf.Type = nil
				require.ErrorContains(t, w.Flush(ctx, true), "missing physical type")
				leaf.Type = common.ToPtr(format.Type(999))
				require.ErrorContains(t, w.Flush(ctx, true), "unknown physical type 999")
				require.Equal(t, before, buf.Len())
				require.Empty(t, w.Footer.RowGroups)
				leaf.Type = original
			}
			require.NoError(t, w.Write(ctx, map[string]any{"X": int32(1)}))
			require.Equal(t, int64(1), w.rowEncoder.NumRows())
			checkPhysicalType()
			require.NoError(t, w.Write(ctx, map[string]any{"X": int32(2)}))
			require.Zero(t, w.rowEncoder.NumRows())
			require.NotEmpty(t, w.pagesMapBuf)
			checkPhysicalType()
			w.Footer.Schema[1].LogicalType = &format.LogicalType{STRING: format.NewStringType()}
			require.ErrorContains(t, w.Flush(ctx, true), "BYTE_ARRAY")
			require.Empty(t, w.Footer.RowGroups)
			w.Footer.Schema[1].LogicalType = nil
			require.NoError(t, w.Flush(ctx, true))
			require.NoError(t, w.WriteStop(ctx))
			r, err := reader.NewParquetColumnReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.ReadStop(ctx)) }()
			got, _, _, err := r.ReadColumnByIndex(ctx, 0, 2)
			require.NoError(t, err)
			require.Equal(t, []any{int32(1), int32(2)}, got)
		})
	}
}
