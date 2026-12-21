package marshal

import (
	"fmt"
	"reflect"
	"testing"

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

func TestRowEncoderMatchesBatchMarshal(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromStruct(new(benchFlatRow))
	require.NoError(t, err)

	rows := makeFlatRows(25)
	anyRows := make([]any, len(rows))
	for i := range rows {
		anyRows[i] = rows[i]
	}

	want, err := Marshal(anyRows, sh)
	require.NoError(t, err)

	re, err := NewRowEncoder(sh)
	require.NoError(t, err)
	for i := range rows {
		require.NoError(t, re.AppendValue(reflect.ValueOf(&rows[i]).Elem()))
	}
	require.Equal(t, int64(len(rows)), re.NumRows())
	require.Greater(t, re.BufferedBytes(), int64(0))

	got, n := re.Tables(), re.NumRows()
	require.Equal(t, int64(len(rows)), n)

	for path, wantTbl := range *want {
		gotTbl := got[path]
		require.NotNil(t, gotTbl, "missing path %s", path)
		require.Equal(t, wantTbl.Values, gotTbl.Values, "values mismatch for %s", path)
		require.Equal(t, wantTbl.DefinitionLevels, gotTbl.DefinitionLevels, "DL mismatch for %s", path)
		require.Equal(t, wantTbl.RepetitionLevels, gotTbl.RepetitionLevels, "RL mismatch for %s", path)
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
	idPath := sh.GetRootInName() + "\x01ID"
	codePath := sh.GetRootInName() + "\x01Code"
	require.Equal(t, []any{int64(1), int64(3)}, got[idPath].Values)
	require.Equal(t, []any{"ABCD", "EFGH"}, got[codePath].Values)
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

func BenchmarkMarshalBatch_Flat(b *testing.B) {
	sh, err := schema.NewSchemaHandlerFromStruct(new(benchFlatRow))
	require.NoError(b, err)
	rows := makeFlatRows(1000)
	anyRows := make([]any, len(rows))
	for i := range rows {
		anyRows[i] = rows[i]
	}
	b.ResetTimer()
	for range b.N {
		_, err := Marshal(anyRows, sh)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMarshalSingleRow_Flat(b *testing.B) {
	sh, err := schema.NewSchemaHandlerFromStruct(new(benchFlatRow))
	require.NoError(b, err)
	rows := makeFlatRows(1000)
	one := make([]any, 1)
	b.ResetTimer()
	for range b.N {
		for i := range rows {
			one[0] = rows[i]
			if _, err := Marshal(one, sh); err != nil {
				b.Fatal(err)
			}
		}
	}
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

func BenchmarkMarshalBatch_Nested(b *testing.B) {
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
	anyRows := make([]any, 1000)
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
		anyRows[i] = rows[i]
	}
	b.ResetTimer()
	for range b.N {
		if _, err := Marshal(anyRows, sh); err != nil {
			b.Fatal(err)
		}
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
			tbl := re.Tables()[sh.ValueColumns[len(sh.ValueColumns)-1]]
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
			tbl := re.Tables()[sh.ValueColumns[len(sh.ValueColumns)-1]]
			require.Equal(t, tc.dls, tbl.DefinitionLevels)
			require.Len(t, tbl.Values, len(tc.dls))
		})
	}
}
