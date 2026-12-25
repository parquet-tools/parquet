package schema

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
)

// exToIn returns the internal path of the element at a rooted file path, or "" if there is none.
func exToIn(sh *SchemaHandler, exPath []string) string {
	index, err := Lookup(sh, exPath[1:])
	if err != nil {
		return ""
	}
	return sh.IndexMap[index]
}

// inToEx returns the rooted file path, joined like an internal path, of the element at inPath, or "".
func inToEx(sh *SchemaHandler, inPath string) string {
	index, ok := sh.MapIndex[inPath]
	if !ok {
		return ""
	}
	return common.PathToStr(append([]string{sh.GetRootExName()}, ColumnPath(sh, index)...))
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
	require.NotEqual(t, sh.IndexMap[1], sh.IndexMap[2])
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

func TestDisplay(t *testing.T) {
	sh := namesSchema(t)
	for index, want := range map[int32]string{0: "root", 1: `"a\x01b"`, 2: "a", 3: "a.b", 4: `"c.d"`, 6: `s."x\x01y"`, 7: ""} {
		require.Equal(t, want, Display(sh, index), "element %d", index)
	}
	require.Empty(t, Display(nil, 0))
	require.Empty(t, Display(&SchemaHandler{Infos: []*Tag{nil}, parents: []int32{-1}}, 0))
}

func TestDisplayPath(t *testing.T) {
	sh := namesSchema(t)
	for _, tc := range []struct {
		inPath string
		want   string
	}{
		{sh.IndexMap[0], "root"},
		{sh.IndexMap[1], `"a\x01b"`},
		{sh.IndexMap[3], "a.b"},
		{sh.IndexMap[4], `"c.d"`},
		{sh.IndexMap[6], `s."x\x01y"`},
		{common.PathToStr([]string{"Unknown", "Leaf"}), "Unknown.Leaf"},
	} {
		require.Equal(t, tc.want, DisplayPath(sh, tc.inPath))
	}
	require.Equal(t, "a.b", DisplayPath(nil, common.PathToStr([]string{"a", "b"})))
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
