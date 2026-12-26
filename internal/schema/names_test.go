package schema

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
)

// goPath returns the Go names of the elements from the root down to index.
func goPath(sh *SchemaHandler, index int32) []string {
	var names []string
	for _, i := range Ancestry(sh, index) {
		names = append(names, sh.Infos[i].InName)
	}
	return names
}

// goLookup returns the index of the element whose Go names from the root are inPath, or -1.
func goLookup(sh *SchemaHandler, inPath []string) int32 {
	if len(inPath) == 0 || len(sh.Infos) == 0 || sh.Infos[0].InName != inPath[0] {
		return -1
	}
	index := int32(0)
	for _, name := range inPath[1:] {
		child, ok := GoChild(sh, index, name)
		if !ok {
			return -1
		}
		index = child
	}
	return index
}

// exToIn returns the Go names from the root down to the element at a rooted file path, or nil if there is none.
func exToIn(sh *SchemaHandler, exPath []string) []string {
	index, err := Lookup(sh, exPath[1:])
	if err != nil {
		return nil
	}
	return goPath(sh, index)
}

// inToEx returns the rooted file path of the element whose Go names from the root are inPath, or nil.
func inToEx(sh *SchemaHandler, inPath []string) []string {
	index := goLookup(sh, inPath)
	if index < 0 {
		return nil
	}
	return append([]string{sh.GetRootExName()}, ColumnPath(sh, index)...)
}

func namesSchema(t *testing.T) *SchemaHandler {
	t.Helper()
	sh, err := NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[` +
		`{"Tag":"name=a\u0001b, type=INT64"},` +
		`{"Tag":"name=a","Fields":[{"Tag":"name=b, type=INT64"}]},` +
		`{"Tag":"name=c.d, type=INT64"},` +
		`{"Tag":"name=s","Fields":[{"Tag":"name=x\u0001y, type=INT64"}]}]}`)
	require.NoError(t, err)
	return sh
}

func TestColumnPath(t *testing.T) {
	sh := namesSchema(t)
	want := []columnpath.Path{{}, {"a\x01b"}, {"a"}, {"a", "b"}, {"c.d"}, {"s"}, {"s", "x\x01y"}}
	require.Len(t, sh.SchemaElements, len(want))
	for i, path := range want {
		require.Equal(t, path, ColumnPath(sh, int32(i)), "element %d", i)
	}
	for _, index := range []int32{-1, int32(len(want))} {
		require.Nil(t, ColumnPath(sh, index))
	}
	require.Nil(t, ColumnPath(nil, 0))
	// An element no group claims has no path.
	orphan := &SchemaHandler{Infos: []*Tag{{ExName: "root"}, {ExName: "x"}}, parents: []int32{-1, -1}}
	require.Nil(t, ColumnPath(orphan, 1))
}

func TestLookup(t *testing.T) {
	sh := namesSchema(t)
	for _, tc := range []struct {
		path columnpath.Path
		want int32
	}{
		{nil, 0},
		{columnpath.Path{"a\x01b"}, 1},
		{columnpath.Path{"a"}, 2},
		{columnpath.Path{"a", "b"}, 3},
		{columnpath.Path{"c.d"}, 4},
		{columnpath.Path{"s", "x\x01y"}, 6},
	} {
		index, err := Lookup(sh, tc.path)
		require.NoError(t, err, "%q", tc.path)
		require.Equal(t, tc.want, index, "%q", tc.path)
	}
	for _, tc := range []struct {
		path columnpath.Path
		want string
	}{
		{columnpath.Path{"c", "d"}, "column c.d not found"},
		{columnpath.Path{"s", "x", "y"}, "column s.x.y not found"},
		{columnpath.Path{"a\x01b", "c"}, `column "a\x01b".c not found`},
		{columnpath.Path{"A"}, "column A not found"},
	} {
		_, err := Lookup(sh, tc.path)
		require.EqualError(t, err, tc.want)
	}
	_, err := Lookup(nil, columnpath.Path{"a"})
	require.EqualError(t, err, "column a not found")
}

func TestLookup_SharedName(t *testing.T) {
	sh, err := NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(3))},
		{Name: "x", Type: common.ToPtr(format.Type_INT32)},
		{Name: "x", Type: common.ToPtr(format.Type_INT32)},
		{Name: "y", Type: common.ToPtr(format.Type_INT32)},
	})
	require.NoError(t, err)
	_, err = Lookup(sh, columnpath.Path{"x"})
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	require.ErrorContains(t, err, "column x matches several file columns")
	index, err := Lookup(sh, columnpath.Path{"y"})
	require.NoError(t, err)
	require.Equal(t, int32(3), index)
	// Each shared column keeps its own path and internal name.
	require.Equal(t, columnpath.Path{"x"}, ColumnPath(sh, 1))
	require.Equal(t, columnpath.Path{"x"}, ColumnPath(sh, 2))
	require.NotEqual(t, sh.Infos[1].InName, sh.Infos[2].InName)
}

// Siblings that share a name make a path ambiguous only if it still names several elements at its end.
func TestLookup_SharedParent(t *testing.T) {
	group := func(children int32) *format.SchemaElement {
		return &format.SchemaElement{Name: "g", NumChildren: common.ToPtr(children)}
	}
	leaf := func(name string) *format.SchemaElement {
		return &format.SchemaElement{Name: name, Type: common.ToPtr(format.Type_INT32)}
	}
	// root{g{a}, g{b, a{x}}, g{c}, c{d}, c}
	sh, err := NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(5))},
		group(1), leaf("a"),
		group(2), leaf("b"),
		{Name: "a", NumChildren: common.ToPtr(int32(1))},
		leaf("x"),
		group(1), leaf("c"),
		{Name: "c", NumChildren: common.ToPtr(int32(1))},
		leaf("d"),
		leaf("c"),
	})
	require.NoError(t, err)
	tests := []struct {
		path     columnpath.Path
		want     int32  // from Lookup
		wantLeaf int32  // from LookupLeaf
		err      string // from Lookup, when want is -1
		leafErr  string // from LookupLeaf, when wantLeaf is -1
	}{
		{path: columnpath.Path{"g", "b"}, want: 4, wantLeaf: 4},
		{path: columnpath.Path{"g", "c"}, want: 8, wantLeaf: 8},
		{path: columnpath.Path{"g", "a", "x"}, want: 6, wantLeaf: 6},
		// The leaf a and the group a share g.a; only the leaf is a column.
		{path: columnpath.Path{"g", "a"}, want: -1, wantLeaf: 2, err: "column g.a matches several file columns"},
		{path: columnpath.Path{"g"}, want: -1, wantLeaf: -1, err: "column g matches several file columns", leafErr: "column g is not a leaf column"},
		{path: columnpath.Path{"g", "z"}, want: -1, wantLeaf: -1, err: "column g.z not found", leafErr: "column g.z not found"},
		{path: columnpath.Path{"c"}, want: -1, wantLeaf: 11, err: "column c matches several file columns"},
		{path: columnpath.Path{"c", "d"}, want: 10, wantLeaf: 10},
	}
	for _, tt := range tests {
		t.Run(tt.path.String(), func(t *testing.T) {
			index, err := Lookup(sh, tt.path)
			require.Equal(t, tt.want, index)
			if tt.want < 0 {
				require.EqualError(t, err, tt.err)
				require.Equal(t, strings.Contains(tt.err, "several"), errors.Is(err, perr.ErrSchemaMismatch))
			} else {
				require.NoError(t, err)
			}
			index, err = LookupLeaf(sh, tt.path)
			require.Equal(t, tt.wantLeaf, index)
			if tt.wantLeaf < 0 {
				require.EqualError(t, err, tt.leafErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
	_, err = LookupLeaf(sh, columnpath.Path{"g", "a"})
	require.NoError(t, err)
	// Two leaves at one path stay ambiguous for LookupLeaf too.
	dup, err := NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(2))}, group(1), leaf("a"), group(1), leaf("a"),
	})
	require.NoError(t, err)
	_, err = LookupLeaf(dup, columnpath.Path{"g", "a"})
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	require.EqualError(t, err, "column g.a matches several file columns")
}

func TestIsLeaf(t *testing.T) {
	sh := namesSchema(t)
	for index, want := range []bool{false, true, false, true, true, false, true} {
		require.Equal(t, want, IsLeaf(sh, int32(index)), "element %d", index)
	}
	require.False(t, IsLeaf(sh, -1))
	require.False(t, IsLeaf(sh, 7))
	require.False(t, IsLeaf(nil, 1))
	// A root without columns is still a group.
	empty, err := NewSchemaHandlerFromSchemaList([]*format.SchemaElement{{Name: "root"}})
	require.NoError(t, err)
	require.False(t, IsLeaf(empty, 0))
	_, err = LookupLeaf(empty, nil)
	require.EqualError(t, err, "column  is not a leaf column")
}

func TestLookupLeaf(t *testing.T) {
	sh := namesSchema(t)
	index, err := LookupLeaf(sh, columnpath.Path{"a", "b"})
	require.NoError(t, err)
	require.Equal(t, int32(3), index)
	for _, tc := range []struct {
		path columnpath.Path
		want string
	}{
		{nil, "column  is not a leaf column"},
		{columnpath.Path{"a"}, "column a is not a leaf column"},
		{columnpath.Path{"z"}, "column z not found"},
	} {
		_, err := LookupLeaf(sh, tc.path)
		require.EqualError(t, err, tc.want)
	}
}

func TestChildrenAndParent(t *testing.T) {
	sh := namesSchema(t)
	require.Equal(t, []int32{1, 2, 4, 5}, Children(sh, 0))
	require.Equal(t, []int32{3}, Children(sh, 2))
	require.Empty(t, Children(sh, 3))
	require.Nil(t, Children(sh, -1))
	require.Nil(t, Children(nil, 0))
	for index, want := range []int32{-1, 0, 0, 2, 0, 0, 5} {
		require.Equal(t, want, Parent(sh, int32(index)), "element %d", index)
	}
	require.Equal(t, int32(-1), Parent(sh, 7))
	require.Equal(t, int32(-1), Parent(nil, 1))
}

func TestAncestry(t *testing.T) {
	sh := namesSchema(t)
	group, err := Lookup(sh, columnpath.Path{"a"})
	require.NoError(t, err)
	leaf, err := Lookup(sh, columnpath.Path{"a", "b"})
	require.NoError(t, err)
	require.Equal(t, []int32{0, group, leaf}, Ancestry(sh, leaf))
	require.Equal(t, []int32{0}, Ancestry(sh, 0))
	for _, index := range []int32{-1, int32(len(sh.SchemaElements))} {
		require.Nil(t, Ancestry(sh, index), "element %d", index)
	}
	require.Nil(t, Ancestry(nil, 0))
}

func TestGoChild(t *testing.T) {
	sh := namesSchema(t)
	group, err := Lookup(sh, columnpath.Path{"s"})
	require.NoError(t, err)
	leaf, err := Lookup(sh, columnpath.Path{"s", "x\x01y"})
	require.NoError(t, err)
	child, ok := GoChild(sh, group, sh.Infos[leaf].InName)
	require.True(t, ok)
	require.Equal(t, leaf, child)
	// A file name finds no child unless it is also the Go name.
	_, ok = GoChild(sh, group, "x\x01y")
	require.False(t, ok)
	_, ok = GoChild(sh, leaf, "X")
	require.False(t, ok)
	_, ok = GoChild(nil, 0, "S")
	require.False(t, ok)
	_, ok = GoChild(sh, -1, "S")
	require.False(t, ok)
}

func TestDisplay(t *testing.T) {
	sh := namesSchema(t)
	for index, want := range map[int32]string{0: "root", 1: `"a\x01b"`, 2: "a", 3: "a.b", 4: `"c.d"`, 6: `s."x\x01y"`, 7: ""} {
		require.Equal(t, want, Display(sh, index), "element %d", index)
	}
	require.Empty(t, Display(nil, 0))
	require.Empty(t, Display(&SchemaHandler{Infos: []*Tag{nil}, parents: []int32{-1}}, 0))
}

func TestIndexNames_RenamedFields(t *testing.T) {
	// UseSpecNames renames LIST levels, and lookups follow the new file names.
	sh, err := NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(1))},
		{Name: "l", NumChildren: common.ToPtr(int32(1)), ConvertedType: common.ToPtr(format.ConvertedType_LIST)},
		{Name: "bag", NumChildren: common.ToPtr(int32(1)), RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED)},
		{Name: "array_element", Type: common.ToPtr(format.Type_INT32), RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL)},
	})
	require.NoError(t, err)
	index, err := Lookup(sh, columnpath.Path{"l", "bag", "array_element"})
	require.NoError(t, err)
	UseSpecNames(sh)
	renamed, err := Lookup(sh, columnpath.Path{"l", "list", "element"})
	require.NoError(t, err)
	require.Equal(t, index, renamed)
	_, err = Lookup(sh, columnpath.Path{"l", "bag", "array_element"})
	require.Error(t, err)
}

func TestJSONKeys(t *testing.T) {
	tests := []struct {
		name  string
		names []string
		want  []string
	}{
		{"distinct", []string{"a", "b"}, []string{"a", "b"}},
		{"later repeats get a suffix", []string{"Foo", "Foo", "Bar", "Foo"}, []string{"Foo", "Foo_1", "Bar", "Foo_2"}},
		{"a real column keeps its name", []string{"Foo", "Foo", "Foo_1"}, []string{"Foo", "Foo_2", "Foo_1"}},
		{"a real column first", []string{"Foo_1", "Foo", "Foo"}, []string{"Foo_1", "Foo", "Foo_2"}},
		{"case is a different name", []string{"foo", "Foo"}, []string{"foo", "Foo"}},
		{"names a json tag reads specially", []string{"a,b", "a,b", `q"x`, `back\slash`, "-"}, []string{"a,b", "a,b_1", `q"x`, `back\slash`, "-"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			int32Type := format.Type_INT32
			elements := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(len(tt.names)))}}
			for _, name := range tt.names {
				elements = append(elements, &format.SchemaElement{Name: name, Type: &int32Type})
			}
			sh, err := NewSchemaHandlerFromSchemaList(elements)
			require.NoError(t, err)
			require.Equal(t, tt.want, sh.jsonKeys(Children(sh, 0)))

			// The row type a reader infers carries each key, quoted, as its json tag.
			rowType := sh.GetTypes()[0]
			for i, want := range tt.want {
				require.Equal(t, want, rowType.Field(i).Tag.Get("json"))
			}
		})
	}
}

func TestJSONKeyTags(t *testing.T) {
	tests := []struct {
		key  string
		want reflect.StructTag
	}{
		{"plain", `json:"plain"`},
		{`q"x`, `json:"q\"x"`},
		{`back\slash`, `json:"back\\slash"`},
		{"a,b", `json:"a,b" jsonkey:"a,b"`},
		{"-", `json:"-" jsonkey:"-"`},
		{"", `json:"" jsonkey:""`},
	}
	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			got := jsonKeyTags(tt.key)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.key, got.Get("json"), "the quoted json tag holds the whole key")
		})
	}
}
