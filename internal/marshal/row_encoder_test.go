package marshal

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/types"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/schema"
)

type benchFlatRow struct {
	ID     int64   `parquet:"name=id, type=INT64"`
	Name   string  `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	Age    *int32  `parquet:"name=age, type=INT32"`
	Score  float64 `parquet:"name=score, type=DOUBLE"`
	Active bool    `parquet:"name=active, type=BOOLEAN"`
}

type benchNestedMeta struct {
	Key string `parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`
	Val int32  `parquet:"name=val, type=INT32"`
}

// encodeRows builds column tables from Go rows with the row encoder, as writers do.
func encodeRows(rows []any, sh *schema.SchemaHandler) (*map[string]*layout.Table, error) {
	return encodeRowsWith(rows, sh, (*RowEncoder).Append)
}

// encodeJSONRows builds column tables from JSON rows with the row encoder, as JSONWriter does.
func encodeJSONRows(rows []any, sh *schema.SchemaHandler, opts ...types.ValueOption) (*map[string]*layout.Table, error) {
	return encodeRowsWith(rows, sh, func(enc *RowEncoder, row any) error { return enc.AppendJSON(row, opts...) })
}

func encodeRowsWith(rows []any, sh *schema.SchemaHandler, add func(*RowEncoder, any) error) (*map[string]*layout.Table, error) {
	enc, err := NewRowEncoder(sh)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if err := add(enc, row); err != nil {
			return nil, err
		}
	}
	return inPathTables(sh, enc.Tables()), nil
}

// encodeTables builds leaf-ordered column tables from rows with add.
func encodeTables(t *testing.T, sh *schema.SchemaHandler, rows []any, add func(*RowEncoder, any) error) []*layout.Table {
	t.Helper()
	enc, err := NewRowEncoder(sh)
	require.NoError(t, err)
	for _, row := range rows {
		require.NoError(t, add(enc, row))
	}
	return enc.Tables()
}

// tableAt returns the table of the leaf column at the file path names.
func tableAt(t *testing.T, sh *schema.SchemaHandler, tables []*layout.Table, names ...string) *layout.Table {
	t.Helper()
	idx, err := schema.LookupLeaf(sh, names)
	require.NoError(t, err)
	return tables[schema.LeafOrdinal(sh, idx)]
}

// inPathTables names leaf-ordered tables by internal path, the way Unmarshal still reads them.
func inPathTables(sh *schema.SchemaHandler, tables []*layout.Table) *map[string]*layout.Table {
	byPath := make(map[string]*layout.Table, len(tables))
	for leaf, idx := range schema.Leaves(sh) {
		table := *tables[leaf]
		table.Path = common.StrToPath(sh.IndexMap[idx])
		byPath[sh.IndexMap[idx]] = &table
	}
	return &byPath
}

func makeFlatRows(n int) []benchFlatRow {
	rows := make([]benchFlatRow, n)
	for i := range n {
		var age *int32
		if i%3 != 0 {
			a := int32(20 + i%50)
			age = &a
		}
		rows[i] = benchFlatRow{
			ID:     int64(i),
			Name:   fmt.Sprintf("user-%05d", i),
			Age:    age,
			Score:  float64(i) * 0.5,
			Active: i%2 == 0,
		}
	}
	return rows
}

func TestRowEncoderFlatRows(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromStruct(new(benchFlatRow))
	require.NoError(t, err)

	rows := makeFlatRows(25)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)
	for i := range rows {
		require.NoError(t, re.AppendValue(reflect.ValueOf(&rows[i]).Elem()))
	}
	require.Equal(t, int64(len(rows)), re.NumRows())
	require.Greater(t, re.BufferedBytes(), int64(0))

	want := map[string][]any{}
	var ageDL []int32
	for _, row := range rows {
		want["id"] = append(want["id"], row.ID)
		want["name"] = append(want["name"], row.Name)
		want["score"] = append(want["score"], row.Score)
		want["active"] = append(want["active"], row.Active)
		if row.Age == nil {
			want["age"] = append(want["age"], nil)
			ageDL = append(ageDL, 0)
		} else {
			want["age"] = append(want["age"], *row.Age)
			ageDL = append(ageDL, 1)
		}
	}
	got := re.Tables()
	require.Len(t, got, len(want))
	zeros := make([]int32, len(rows))
	for name, values := range want {
		tbl := tableAt(t, sh, got, name)
		require.Equal(t, values, tbl.Values, "values of %s", name)
		require.Equal(t, zeros, tbl.RepetitionLevels, "RL of %s", name)
		if name == "age" {
			require.Equal(t, ageDL, tbl.DefinitionLevels)
		} else {
			require.Equal(t, zeros, tbl.DefinitionLevels, "DL of %s", name)
		}
	}
}

func TestRowEncoderRollbackOnError(t *testing.T) {
	type row struct {
		ID   int64  `parquet:"name=id, type=INT64"`
		Code []byte `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)

	require.NoError(t, re.Append(row{ID: 1, Code: []byte("ABCD")}))
	bytesBefore := re.BufferedBytes()

	// Bad row fails fixed-length check on second column; first column must roll back.
	err = re.Append(row{ID: 2, Code: []byte("TOO_LONG")})
	require.Error(t, err)
	require.Equal(t, int64(1), re.NumRows())
	require.Equal(t, bytesBefore, re.BufferedBytes())

	// Subsequent good row succeeds cleanly.
	require.NoError(t, re.Append(row{ID: 3, Code: []byte("EFGH")}))
	got, n := re.Tables(), re.NumRows()
	require.Equal(t, int64(2), n)
	for _, tbl := range got {
		require.Len(t, tbl.Values, 2)
	}
	require.Equal(t, []any{int64(1), int64(3)}, tableAt(t, sh, got, "id").Values)
	require.Equal(t, []any{"ABCD", "EFGH"}, tableAt(t, sh, got, "code").Values)
}

func TestRowEncoderAllTypesContainersAndErrors(t *testing.T) {
	type sub struct {
		K string `parquet:"name=k, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	type allRow struct {
		B       bool             `parquet:"name=b, type=BOOLEAN"`
		I32     int32            `parquet:"name=i32, type=INT32"`
		I64     int64            `parquet:"name=i64, type=INT64"`
		F32     float32          `parquet:"name=f32, type=FLOAT"`
		F64     float64          `parquet:"name=f64, type=DOUBLE"`
		S       string           `parquet:"name=s, type=BYTE_ARRAY, convertedtype=UTF8"`
		Raw     []byte           `parquet:"name=raw, type=BYTE_ARRAY"`
		PB      *bool            `parquet:"name=pb, type=BOOLEAN"`
		PI32    *int32           `parquet:"name=pi32, type=INT32"`
		PI64    *int64           `parquet:"name=pi64, type=INT64"`
		PF32    *float32         `parquet:"name=pf32, type=FLOAT"`
		PF64    *float64         `parquet:"name=pf64, type=DOUBLE"`
		PS      *string          `parquet:"name=ps, type=BYTE_ARRAY, convertedtype=UTF8"`
		PRaw    *[]byte          `parquet:"name=praw, type=BYTE_ARRAY"`
		Small   int8             `parquet:"name=small, type=INT32, convertedtype=INT_8"`
		List    []string         `parquet:"name=list, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
		Rep     []int32          `parquet:"name=rep, type=INT32, repetitiontype=REPEATED"`
		Map     map[string]int32 `parquet:"name=mp, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		Sub     *sub             `parquet:"name=sub"`
		Var     any              `parquet:"name=var, type=VARIANT, repetitiontype=OPTIONAL"`
		RepVar  []any            `parquet:"name=rep_var, type=VARIANT, repetitiontype=REPEATED"`
		Unknown *int32           `parquet:"name=unk, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
		Ignored *allRow
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(allRow))
	require.NoError(t, err)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)

	bVal, i32Val, i64Val := true, int32(7), int64(9)
	f32Val, f64Val := float32(1.5), 2.5
	sVal, rawVal := "hi", []byte("bin")
	var vAny any = map[string]any{"x": int32(1)}

	r1 := allRow{
		B: true, I32: 1, I64: 2, F32: 1.5, F64: 2.5, S: "a", Raw: []byte("b"),
		PB: &bVal, PI32: &i32Val, PI64: &i64Val, PF32: &f32Val, PF64: &f64Val, PS: &sVal, PRaw: &rawVal,
		Small: 5, List: []string{"x", "y"}, Rep: []int32{10, 20},
		Map: map[string]int32{"k1": 1, "k2": 2}, Sub: &sub{K: "ok"},
		Var: &vAny, RepVar: []any{"s1", int32(2)},
	}
	r1.Ignored = &r1
	require.NoError(t, re.Append(&r1))

	// Nil optionals, empty slices, empty map, nil variant, empty repeated variant.
	r2 := allRow{}
	require.NoError(t, re.Append(r2))

	// Error cases: nil row, nil pointer row, UNKNOWN non-nil, cyclic VARIANT.
	require.Error(t, re.Append(nil))
	require.Error(t, re.Append((*allRow)(nil)))
	badUnk := int32(1)
	require.Error(t, re.Append(allRow{Unknown: &badUnk}))
	cyc := map[string]any{}
	cyc["self"] = cyc
	require.Error(t, re.Append(allRow{Var: cyc}))

	got, n := re.Tables(), re.NumRows()
	require.Equal(t, int64(2), n)
	require.NotEmpty(t, got)

	// Map-struct encoding (including defined string key, empty map, missing keys, bad key type, group type mismatches).
	type myKey string
	jsonSchema := `{
		"Tag": "name=root",
		"Fields": [
			{"Tag": "name=id, type=INT32"},
			{"Tag": "name=opt, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"},
			{"Tag": "name=list, type=LIST, repetitiontype=OPTIONAL", "Fields": [{"Tag": "name=element, type=INT32"}]},
			{"Tag": "name=sub, repetitiontype=OPTIONAL", "Fields": [{"Tag": "name=k, type=INT32"}]}
		]
	}`
	msh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	require.NoError(t, err)
	mre, err := NewRowEncoder(msh)
	require.NoError(t, err)

	require.NoError(t, mre.Append(map[string]any{"Id": int32(1), "Opt": "ok", "List": []any{int32(1), int32(2)}, "Sub": map[string]any{"K": int32(3)}}))
	require.NoError(t, mre.Append(map[myKey]any{"Id": int32(2)}))
	require.NoError(t, mre.Append(map[string]any{"Id": int32(3), "Opt": nil, "Sub": nil}))
	// Errors: empty nested map missing required child, empty root map, non-string map key, []byte for group, int for group, bad primitive type.
	require.Error(t, mre.Append(map[string]any{"Id": int32(3), "Sub": map[string]any{}}))
	require.Error(t, mre.Append(map[string]any{}))
	require.Error(t, mre.Append(map[int]any{1: 2}))
	require.Error(t, mre.Append([]byte("not-a-group")))
	require.Error(t, mre.Append(123))
	require.Error(t, mre.Append(map[string]any{"Id": "bad-int"}))
	// A slice needs a LIST or REPEATED column, and a Go map needs a MAP column or an unannotated group.
	require.ErrorContains(t, mre.Append(map[string]any{"Id": []any{int32(1)}}), "unexpected slice for column id")
	require.ErrorContains(t, mre.Append(map[string]any{"Id": int32(1), "List": map[string]any{"a": 1}}), "unexpected map for column list")

	// Zero-column schema.
	type empty struct{}
	esh, err := schema.NewSchemaHandlerFromStruct(new(empty))
	require.NoError(t, err)
	ere, err := NewRowEncoder(esh)
	require.NoError(t, err)
	require.NoError(t, ere.Append(empty{}))
	require.Equal(t, int64(1), ere.BufferedBytes())
	en := ere.NumRows()
	require.Equal(t, int64(1), en)

	// Pointer cycle rejected cleanly instead of stack overflow.
	type selfPtr *selfPtr
	var sp selfPtr
	sp = &sp
	require.Error(t, mre.Append(sp))

	// Pointer / interface leaf and group unwrapping, plus slice/map element error propagation.
	type ifaceRow struct {
		Sub   any         `parquet:"name=sub, repetitiontype=OPTIONAL"`
		Small *int8       `parquet:"name=small, type=INT32, convertedtype=INT_8"`
		Leaf  any         `parquet:"name=leaf, type=INT32, repetitiontype=OPTIONAL"`
		List  []any       `parquet:"name=list, type=LIST, valuetype=INT32"`
		Map   map[any]any `parquet:"name=mp, type=MAP, keytype=INT32, valuetype=INT32"`
	}
	ish, err := schema.NewSchemaHandlerFromJSON(`{
		"Tag": "name=root",
		"Fields": [
			{"Tag": "name=sub, inname=Sub, repetitiontype=OPTIONAL", "Fields": [{"Tag": "name=k, inname=K, type=INT32"}]},
			{"Tag": "name=small, inname=Small, type=INT32, convertedtype=INT_8, repetitiontype=OPTIONAL"},
			{"Tag": "name=leaf, inname=Leaf, type=INT32, repetitiontype=OPTIONAL"},
			{"Tag": "name=list, inname=List, type=LIST, repetitiontype=OPTIONAL", "Fields": [{"Tag": "name=element, type=INT32"}]},
			{"Tag": "name=mp, inname=Map, type=MAP, repetitiontype=OPTIONAL", "Fields": [{"Tag": "name=key, type=INT32"}, {"Tag": "name=value, type=INT32"}]}
		]
	}`)
	require.NoError(t, err)
	ire, err := NewRowEncoder(ish)
	require.NoError(t, err)
	type subK struct{ K int32 }
	sm := int8(5)
	require.NoError(t, ire.Append(ifaceRow{
		Sub:   subK{K: 1},
		Small: &sm,
		Leaf:  int32(9),
		List:  []any{int32(1)},
		Map:   map[any]any{int32(1): int32(2)},
	}))
	require.NoError(t, ire.Append(ifaceRow{Sub: nil, Small: nil, Leaf: nil}))
	// Pointer cycle inside interface leaf and group.
	type ptrLeaf *ptrLeaf
	var pl ptrLeaf
	pl = &pl
	require.Error(t, ire.Append(ifaceRow{Leaf: pl}))
	require.Error(t, ire.Append(ifaceRow{Sub: pl}))
	// Slice and map element/key/value errors.
	require.Error(t, ire.Append(ifaceRow{List: []any{"bad"}}))
	require.Error(t, ire.Append(ifaceRow{Map: map[any]any{"bad-key": int32(1)}}))
	require.Error(t, ire.Append(ifaceRow{Map: map[any]any{int32(1): "bad-val"}}))
	// Interface nil value on required leaf.
	var nilPtr *int32
	require.NoError(t, ire.Append(ifaceRow{Leaf: nilPtr}))

	// Direct guard tests for malformed VARIANT / LIST compiled nodes.
	badVar := &compiledNode{isVariant: true, exPath: "v", variantMetaLeaf: -1, variantValLeaf: -1}
	require.Error(t, ire.encodeVariant(badVar, reflect.ValueOf(int32(1)), 0, 0, nil))
	badList := &compiledNode{exPath: "l"}
	require.Error(t, ire.encodeSlice(badList, reflect.ValueOf([]int{1}), 0, 0, nil))

	require.Equal(t, int64(1), physicalValueSize(true))
	require.Equal(t, int64(4), physicalValueSize(int32(1)))
	require.Equal(t, int64(4), physicalValueSize(float32(1)))
	require.Equal(t, int64(8), physicalValueSize(int64(1)))
	require.Equal(t, int64(8), physicalValueSize(float64(1)))
	require.Equal(t, int64(6), physicalValueSize("ab"))
	require.Equal(t, int64(8), physicalValueSize(struct{}{}))
}

func BenchmarkRowEncoderPerRow_Flat(b *testing.B) {
	sh, err := schema.NewSchemaHandlerFromStruct(new(benchFlatRow))
	require.NoError(b, err)
	rows := makeFlatRows(1000)
	re, err := NewRowEncoder(sh)
	require.NoError(b, err)
	b.ResetTimer()
	for range b.N {
		for i := range rows {
			if err := re.Append(rows[i]); err != nil {
				b.Fatal(err)
			}
		}
		re.Reset()
	}
}

func BenchmarkRowEncoderTyped_Flat(b *testing.B) {
	sh, err := schema.NewSchemaHandlerFromStruct(new(benchFlatRow))
	require.NoError(b, err)
	rows := makeFlatRows(1000)
	re, err := NewRowEncoder(sh)
	require.NoError(b, err)
	b.ResetTimer()
	for range b.N {
		for i := range rows {
			if err := re.AppendValue(reflect.ValueOf(&rows[i]).Elem()); err != nil {
				b.Fatal(err)
			}
		}
		re.Reset()
	}
}

func BenchmarkRowEncoderTyped_Nested(b *testing.B) {
	type nested struct {
		ID     int64             `parquet:"name=id, type=INT64"`
		Name   string            `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Scores []int32           `parquet:"name=scores, type=INT32, repetitiontype=REPEATED"`
		Meta   *benchNestedMeta  `parquet:"name=meta"`
		Attrs  map[string]string `parquet:"name=attrs, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(nested))
	require.NoError(b, err)
	rows := make([]nested, 1000)
	for i := range rows {
		var meta *benchNestedMeta
		if i%2 == 0 {
			meta = &benchNestedMeta{Key: "k", Val: int32(i)}
		}
		rows[i] = nested{
			ID:     int64(i),
			Name:   fmt.Sprintf("nested-%05d", i),
			Scores: []int32{int32(i), int32(i + 1)},
			Meta:   meta,
			Attrs:  map[string]string{"env": "prod", "region": "us"},
		}
	}
	re, err := NewRowEncoder(sh)
	require.NoError(b, err)
	b.ResetTimer()
	for range b.N {
		for i := range rows {
			if err := re.AppendValue(reflect.ValueOf(&rows[i]).Elem()); err != nil {
				b.Fatal(err)
			}
		}
		re.Reset()
	}
}

func TestRowEncoderTextRollback(t *testing.T) {
	type row struct {
		ID   int64    `parquet:"name=id,type=INT64"`
		Text []string `parquet:"name=text,type=BYTE_ARRAY,convertedtype=UTF8,repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	enc, err := NewRowEncoder(sh, types.WithEnforceUTF8(true))
	require.NoError(t, err)
	require.NoError(t, enc.Append(row{1, []string{"ok"}}))
	size := enc.BufferedBytes()
	require.ErrorIs(t, enc.Append(row{2, []string{"ok", "\xff"}}), types.ErrUnrenderable)
	require.Equal(t, size, enc.BufferedBytes())
	require.Equal(t, int64(1), enc.NumRows())
	for _, tbl := range enc.Tables() {
		require.Len(t, tbl.Values, 1)
	}
}

func TestRowEncoderDefinitionLevels(t *testing.T) {
	// A present value raises an OPTIONAL level once; pointers and interfaces around it add none.
	one, two := int32(1), int32(2)
	onePtr, nilPtr := &one, (*int32)(nil)
	repeatedJSON := `{"Tag":"name=root","Fields":[{"Tag":"name=v, type=INT32, repetitiontype=REPEATED"}]}`
	groupJSON := `{"Tag":"name=root","Fields":[{"Tag":"name=v, repetitiontype=REPEATED","Fields":[{"Tag":"name=a, type=INT32"}]}]}`
	optionalGroupJSON := `{"Tag":"name=root","Fields":[{"Tag":"name=v, repetitiontype=REPEATED","Fields":[{"Tag":"name=a, type=INT32, repetitiontype=OPTIONAL"}]}]}`
	repeatedMap := new(struct {
		V []map[string]int32 `parquet:"name=v, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, repetitiontype=REPEATED"`
	})
	testCases := map[string]struct {
		schema any
		row    any
		values []any
		dls    []int32
		errMsg string
	}{
		"repeated-pointers": {
			schema: new(struct {
				V []*int32 `parquet:"name=v, type=INT32, repetitiontype=REPEATED"`
			}),
			row: struct{ V []*int32 }{V: []*int32{&one, &two}}, values: []any{one, two}, dls: []int32{1, 1},
		},
		"repeated-nil-pointer": {
			schema: repeatedJSON, row: struct{ V []*int32 }{V: []*int32{nil}},
			errMsg: "nil element encountered for REPEATED field",
		},
		"repeated-nil-interface": {
			schema: repeatedJSON, row: map[string]any{"V": []any{nil}},
			errMsg: "nil element encountered for REPEATED field",
		},
		"repeated-nested": {
			schema: repeatedJSON, row: map[string]any{"V": []any{[]any{one}}},
			errMsg: "a REPEATED field takes one level of elements, got []interface {} inside one",
		},
		"repeated-bytes": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=v, type=BYTE_ARRAY, repetitiontype=REPEATED"}]}`,
			row:    struct{ V []byte }{V: []byte("hi")},
			errMsg: "[]uint8 is one value, but a REPEATED field takes a slice of values",
		},
		"repeated-scalar": {
			schema: repeatedJSON, row: map[string]any{"V": one},
			errMsg: "int32 is one value, but a REPEATED field takes a slice of values",
		},
		"repeated-group": {
			schema: groupJSON, row: struct{ V []struct{ A int32 } }{V: []struct{ A int32 }{{A: one}, {A: two}}},
			values: []any{one, two}, dls: []int32{1, 1},
		},
		"repeated-group-single-struct": {
			schema: groupJSON, row: struct{ V struct{ A int32 } }{V: struct{ A int32 }{A: one}},
			errMsg: "struct { A int32 } is one value, but a REPEATED field takes a slice of values",
		},
		"repeated-group-single-map": {
			schema: groupJSON, row: map[string]any{"V": map[string]any{"A": one}},
			errMsg: "map[string]interface {} is one value, but a REPEATED field takes a slice of values",
		},
		"repeated-group-empty-map-element": {
			schema: optionalGroupJSON, row: map[string]any{"V": []any{map[string]any{}, map[string]any{"A": one}}},
			values: []any{nil, one}, dls: []int32{1, 2},
		},
		"repeated-group-nil-element": {
			schema: optionalGroupJSON, row: map[string]any{"V": []any{nil}},
			errMsg: "nil element encountered for REPEATED field",
		},
		"repeated-group-nil-pointer": {
			schema: optionalGroupJSON, row: struct{ V []*struct{ A *int32 } }{V: []*struct{ A *int32 }{nil}},
			errMsg: "nil element encountered for REPEATED field",
		},
		"repeated-map-empty-element": {
			schema: repeatedMap, row: struct{ V []map[string]int32 }{V: []map[string]int32{{}, {"a": two}}},
			values: []any{nil, two}, dls: []int32{1, 2},
		},
		"repeated-map-single-map": {
			schema: repeatedMap, row: struct{ V map[string]int32 }{V: map[string]int32{"a": two}},
			errMsg: "map[string]int32 is one value, but a REPEATED field takes a slice of values",
		},
		"repeated-map-row": {
			schema: repeatedJSON, row: map[string]any{"V": []any{one}}, values: []any{one}, dls: []int32{1},
		},
		"optional-double-pointer": {
			schema: new(struct {
				V **int32 `parquet:"name=v, type=INT32, repetitiontype=OPTIONAL"`
			}),
			row: struct{ V **int32 }{V: &onePtr}, values: []any{one}, dls: []int32{1},
		},
		"optional-double-pointer-inner-nil": {
			schema: new(struct {
				V **int32 `parquet:"name=v, type=INT32, repetitiontype=OPTIONAL"`
			}),
			row: struct{ V **int32 }{V: &nilPtr}, values: []any{nil}, dls: []int32{0},
		},
		"list-map-row": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=l, type=LIST, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=element, type=INT32, repetitiontype=OPTIONAL"}]}]}`,
			row:    map[string]any{"L": []any{one, nil}}, values: []any{one, nil}, dls: []int32{3, 2},
		},
		"map-map-row": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=m, type=MAP, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT32, repetitiontype=OPTIONAL"}]}]}`,
			row:    map[string]any{"M": map[string]any{"a": two}}, values: []any{two}, dls: []int32{3},
		},
		"optional-without-pointer": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=v, inname=V, type=INT32, repetitiontype=OPTIONAL"}]}`,
			row:    struct{ V int32 }{V: two}, values: []any{two}, dls: []int32{1},
		},
		"list-struct-without-pointer": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"name=l, type=LIST, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=element, type=INT32"}]}]}`,
			row:    struct{ L []int32 }{L: []int32{one}}, values: []any{one}, dls: []int32{2},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var sh *schema.SchemaHandler
			var err error
			if js, ok := tc.schema.(string); ok {
				sh, err = schema.NewSchemaHandlerFromJSON(js)
			} else {
				sh, err = schema.NewSchemaHandlerFromStruct(tc.schema)
			}
			require.NoError(t, err)
			re, err := NewRowEncoder(sh)
			require.NoError(t, err)
			err = re.Append(tc.row)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			// The last leaf is the one each case checks: the only one, or a MAP's value.
			tbl := re.Tables()[len(sh.ValueColumns)-1]
			require.Equal(t, tc.values, tbl.Values)
			require.Equal(t, tc.dls, tbl.DefinitionLevels)
		})
	}
}

func TestRowEncoderRepeatedVariant(t *testing.T) {
	// The field takes a slice, while each element may be any VARIANT value, including an array or a null.
	sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}))
	require.NoError(t, err)
	seven := int32(7)
	elems := []any{int32(1), nil, []any{int32(2)}, map[string]any{"k": "v"}}
	type selfPtr *selfPtr
	var cyclic selfPtr
	cyclic = &cyclic
	testCases := map[string]struct {
		row    any
		dls    []int32
		errMsg string
	}{
		"elements":       {row: struct{ V []any }{V: elems}, dls: []int32{1, 1, 1, 1}},
		"map-row":        {row: map[string]any{"V": elems}, dls: []int32{1, 1, 1, 1}},
		"interface":      {row: struct{ V any }{V: elems}, dls: []int32{1, 1, 1, 1}},
		"pointer":        {row: struct{ V *[]any }{V: &elems}, dls: []int32{1, 1, 1, 1}},
		"empty":          {row: struct{ V []any }{V: []any{}}, dls: []int32{0}},
		"nil-slice":      {row: struct{ V []any }{}, dls: []int32{0}},
		"nil-map-value":  {row: map[string]any{"V": nil}, dls: []int32{0}},
		"nil-pointer":    {row: struct{ V *[]any }{}, dls: []int32{0}},
		"scalar":         {row: map[string]any{"V": seven}, errMsg: "column [v]: int32 is one value, but a REPEATED field takes a slice of values"},
		"scalar-pointer": {row: struct{ V *int32 }{V: &seven}, errMsg: "int32 is one value"},
		"object":         {row: map[string]any{"V": map[string]any{"k": "v"}}, errMsg: "map[string]interface {} is one value"},
		"bytes":          {row: map[string]any{"V": []byte("hi")}, errMsg: "[]uint8 is one value"},
		"pointer-cycle":  {row: struct{ V selfPtr }{V: cyclic}, errMsg: "cycle"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			re, err := NewRowEncoder(sh)
			require.NoError(t, err)
			err = re.Append(tc.row)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			tbl := re.Tables()[len(sh.ValueColumns)-1]
			require.Equal(t, tc.dls, tbl.DefinitionLevels)
			require.Len(t, tbl.Values, len(tc.dls))
		})
	}
}

func TestRowEncoderMissingNestedGroupKey(t *testing.T) {
	// A record omitting a nested group key must still get nils across that
	// subtree, otherwise its columns fall short and later rows misalign.
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=id, type=INT64", "Type": "int64"},
			{"Tag": "name=info, repetitiontype=OPTIONAL", "Fields": [
				{"Tag": "name=city, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
				{"Tag": "name=zip, type=INT32", "Type": "int32"}
			]}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	data := []any{
		map[string]any{"Id": int64(1), "Info": map[string]any{"City": "NYC", "Zip": int32(10001)}},
		map[string]any{"Id": int64(2)}, // omits the whole "Info" group
		map[string]any{"Id": int64(3), "Info": map[string]any{"City": "LA", "Zip": int32(90001)}},
	}

	res, err := encodeRows(data, sch)
	require.NoError(t, err)

	root := common.ParGoRootInName + common.ParGoPathDelimiter
	idTable := (*res)[root+"Id"]
	cityTable := (*res)[root+"Info"+common.ParGoPathDelimiter+"City"]
	zipTable := (*res)[root+"Info"+common.ParGoPathDelimiter+"Zip"]
	require.NotNil(t, idTable)
	require.NotNil(t, cityTable)
	require.NotNil(t, zipTable)

	// Every column holds one entry per record; the missing group is
	// back-filled with nils at the parent definition level.
	require.Equal(t, []any{int64(1), int64(2), int64(3)}, idTable.Values)
	require.Equal(t, []any{"NYC", nil, "LA"}, cityTable.Values)
	require.Equal(t, []any{int32(10001), nil, int32(90001)}, zipTable.Values)
	require.Equal(t, []int32{1, 0, 1}, cityTable.DefinitionLevels)
	require.Equal(t, []int32{1, 0, 1}, zipTable.DefinitionLevels)
}

func TestRowEncoderNonGroupForGroupKeyErrors(t *testing.T) {
	// A non-group value where a group is expected must error, not drop data
	// silently or panic on a leaf-table lookup for the group path.
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=id, type=INT64", "Type": "int64"},
			{"Tag": "name=info, repetitiontype=OPTIONAL", "Fields": [
				{"Tag": "name=city, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
				{"Tag": "name=zip, type=INT32", "Type": "int32"}
			]}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	tests := []struct {
		name string
		val  any
	}{
		{"string scalar", "invalid"},
		{"int scalar", int32(42)},
		{"byte slice", []byte("invalid")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := []any{map[string]any{"Id": int64(1), "Info": tt.val}}
			_, err := encodeRows(data, sch)
			require.Error(t, err)
			require.Contains(t, err.Error(), "expected a group")
		})
	}
}

func TestRowEncoderByteArrayField(t *testing.T) {
	type ByteStruct struct {
		Data []byte `parquet:"name=data, type=BYTE_ARRAY"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(ByteStruct))
	require.NoError(t, err)

	data := []any{
		ByteStruct{Data: []byte{0x01, 0x02, 0x03}},
		ByteStruct{Data: []byte{0xAA, 0xBB}},
	}

	res, err := encodeRows(data, sh)
	require.NoError(t, err)
	require.NotNil(t, res)

	table := (*res)[common.ParGoRootInName+common.ParGoPathDelimiter+"Data"]
	require.NotNil(t, table)
	require.Equal(t, 2, len(table.Values))
	// Values should be non-nil strings (BYTE_ARRAY stored as string in parquet)
	require.NotNil(t, table.Values[0])
	require.NotNil(t, table.Values[1])
}

func TestRowEncoderEmptyContainer(t *testing.T) {
	type SliceStruct struct {
		Items []string `parquet:"name=items, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, repetitiontype=OPTIONAL"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(SliceStruct))
	require.NoError(t, err)

	data := []any{
		SliceStruct{Items: []string{}}, // empty slice
	}

	res, err := encodeRows(data, sh)
	require.NoError(t, err)
	require.NotNil(t, res)

	// An empty LIST is defined but has no element, so its one column holds a null.
	require.Len(t, *res, 1)
	for _, table := range *res {
		require.Equal(t, []any{nil}, table.Values)
		require.Equal(t, []int32{1}, table.DefinitionLevels)
	}
}

func TestRowEncoderSchemaWithoutColumns(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": []}`)
	require.NoError(t, err)

	tests := map[string]struct {
		row    any
		errMsg string
	}{
		"struct": {row: struct{}{}},
		"map":    {row: map[string]any{}},
		"key":    {row: map[string]any{"ignored": 1}, errMsg: `map key "ignored" names no field`},
		"scalar": {row: int32(1), errMsg: "expected a group"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tables, err := encodeRows([]any{tt.row}, sch)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
			require.Empty(t, *tables)
		})
	}
}

func TestRowEncoderVariant(t *testing.T) {
	type MyStruct struct {
		Var any `parquet:"name=var, type=VARIANT, repetitiontype=OPTIONAL"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
	require.NoError(t, err)

	data := []any{
		MyStruct{
			Var: &types.Variant{
				Metadata: types.EncodeVariantMetadata([]string{"a"}),
				Value:    types.EncodeVariantInt8(123),
			},
		},
		MyStruct{
			Var: &types.Variant{
				Metadata: types.EncodeVariantMetadata([]string{"b"}),
				Value:    types.EncodeVariantString("hello"),
			},
		},
		MyStruct{Var: nil}, // nil variant
	}

	res, err := encodeRows(data, sh)
	require.NoError(t, err)
	require.NotNil(t, res)

	// Check if all tables are present
	require.Contains(t, *res, common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Metadata")
	require.Contains(t, *res, common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Value")

	metadataTable := (*res)[common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Metadata"]
	valueTable := (*res)[common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Value"]

	require.Equal(t, 3, len(metadataTable.Values))
	require.Equal(t, 3, len(valueTable.Values))

	// The encoded bytes go to the tables as they are, so check them, not just the row count.
	for i, want := range []types.Variant{
		{Metadata: types.EncodeVariantMetadata([]string{"a"}), Value: types.EncodeVariantInt8(123)},
		{Metadata: types.EncodeVariantMetadata([]string{"b"}), Value: types.EncodeVariantString("hello")},
	} {
		require.Equal(t, string(want.Metadata), metadataTable.Values[i], "row %d metadata", i)
		require.Equal(t, string(want.Value), valueTable.Values[i], "row %d value", i)
	}

	// Third row should be nil
	require.Nil(t, metadataTable.Values[2])
	require.Nil(t, valueTable.Values[2])
}

func TestRowEncoderUnknown(t *testing.T) {
	type Row struct {
		NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)

	t.Run("nil_value_accepted", func(t *testing.T) {
		rows := []any{Row{NullCol: nil}}
		_, err := encodeRows(rows, sh)
		require.NoError(t, err)
	})

	t.Run("non_nil_value_rejected", func(t *testing.T) {
		val := int32(42)
		rows := []any{Row{NullCol: &val}}
		_, err := encodeRows(rows, sh)
		require.Error(t, err)
		require.Contains(t, err.Error(), "UNKNOWN column")
		require.Contains(t, err.Error(), "nil value")
	})
}

// TestRowEncoderIntegerRange pins that a struct writes only an integer its annotated column holds, rather than truncating it.
func TestRowEncoderIntegerRange(t *testing.T) {
	testCases := []struct {
		name   string
		value  any
		tag    string
		stored any
		errMsg string
	}{
		{name: "int16 at INT32", value: int16(-5), tag: "type=INT32", stored: int32(-5)},
		{name: "uint32 at INT64", value: uint32(5), tag: "type=INT64", stored: int64(5)},
		{name: "int64 at INT32", value: int64(5), tag: "type=INT32", stored: int32(5)},
		{name: "int64 beyond INT32", value: int64(1<<32 + 5), tag: "type=INT32", errMsg: "INT32 value 4294967301 is out of range"},
		{name: "uint64 beyond INT64", value: uint64(1<<63 + 1), tag: "type=INT64", errMsg: "INT64 value 9223372036854775809 is out of range"},
		{name: "uint64 at UINT_64", value: uint64(1<<63 + 1), tag: "type=INT64, convertedtype=UINT_64", stored: int64(-1<<63 + 1)},
		{name: "uint32 beyond INT32", value: uint32(1 << 31), tag: "type=INT32", errMsg: "INT32 value 2147483648 is out of range"},
		{name: "uint32 at UINT_32", value: uint32(1 << 31), tag: "type=INT32, convertedtype=UINT_32", stored: int32(-1 << 31)},
		{name: "int32 above UINT_8", value: int32(256), tag: "type=INT32, convertedtype=UINT_8", errMsg: "UINT_8 value 256 is out of range"},
		{name: "int16 above INTEGER(8,true)", value: int16(128), tag: "type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=8, logicaltype.issigned=true", errMsg: "INT_8 value 128 is out of range"},
		{name: "int held in any", value: int(5), tag: "type=INT64", errMsg: "fixed-width integer"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fieldType := reflect.TypeOf(tc.value)
			if tc.name == "int held in any" {
				fieldType = reflect.TypeFor[any]()
			}
			rowType := reflect.StructOf([]reflect.StructField{{Name: "V", Type: fieldType, Tag: reflect.StructTag(`parquet:"name=v, ` + tc.tag + `"`)}})
			row := reflect.New(rowType).Elem()
			row.Field(0).Set(reflect.ValueOf(tc.value))
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(rowType).Interface())
			require.NoError(t, err)

			tables, err := encodeRows([]any{row.Interface()}, sh)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []any{tc.stored}, (*tables)[common.ParGoRootInName+common.ParGoPathDelimiter+"V"].Values)
		})
	}
}

func TestRowEncoderRepeatedVariantMapRow(t *testing.T) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	values := []any{"a", []any{"b"}}
	tables, err := encodeRows([]any{map[string]any{"V": values}}, sh)
	require.NoError(t, err)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, 1, &got, sh))
	require.Equal(t, []row{{values}}, got)
}

func TestRowEncoderOptionalVariantMapRow(t *testing.T) {
	type row struct {
		V *any `parquet:"name=v, type=VARIANT"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := encodeRows([]any{map[string]any{"V": nil}, map[string]any{"V": "x"}}, sh)
	require.NoError(t, err)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, 2, &got, sh))
	var x any = "x"
	require.Equal(t, []row{{}, {&x}}, got)
}

func TestRowEncoderVariantErrors(t *testing.T) {
	t.Run("unsupported_type", func(t *testing.T) {
		type MyStruct struct {
			Var any `parquet:"name=var, type=VARIANT"`
		}

		sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
		require.NoError(t, err)

		// complex128 is not supported by AnyToVariant
		data := []any{MyStruct{Var: complex(1, 2)}}
		_, err = encodeRows(data, sh)
		require.Error(t, err)
		require.Contains(t, err.Error(), "convert to variant")
	})

	t.Run("missing_children", func(t *testing.T) {
		type MyStruct struct {
			Var any `parquet:"name=var, type=VARIANT"`
		}

		sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
		require.NoError(t, err)

		// A VARIANT entry without its value stands in for a schema the writer would refuse.
		idx, err := schema.Lookup(sh, []string{"var"})
		require.NoError(t, err)
		schema.VariantInfo(sh, idx).ValueIdx = -1

		data := []any{MyStruct{Var: types.Variant{
			Metadata: types.EncodeVariantMetadata([]string{"a"}),
			Value:    types.EncodeVariantInt8(123),
		}}}

		_, err = encodeRows(data, sh)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing required children")
	})
}
