package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func leavesElement(name string, children int32, rt format.FieldRepetitionType) *format.SchemaElement {
	se := &format.SchemaElement{Name: name, RepetitionType: common.ToPtr(rt)}
	if children > 0 {
		se.NumChildren = common.ToPtr(children)
	} else {
		se.Type = common.ToPtr(format.Type_INT64)
	}
	return se
}

func TestIndexLeaves(t *testing.T) {
	required, optional, repeated := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	testCases := map[string]struct {
		elements []*format.SchemaElement
		leaves   []int32
		levels   [][2]int32
		ranges   [][2]int
	}{
		"nested": {
			// root{a, b, l{list{element}}, r, s{x}}
			elements: []*format.SchemaElement{
				{Name: "root", NumChildren: common.ToPtr(int32(5))},
				leavesElement("a", 0, required),
				leavesElement("b", 0, optional),
				leavesElement("l", 1, optional),
				leavesElement("list", 1, repeated),
				leavesElement("element", 0, optional),
				leavesElement("r", 0, repeated),
				leavesElement("s", 1, required),
				leavesElement("x", 0, optional),
			},
			leaves: []int32{1, 2, 5, 6, 8},
			levels: [][2]int32{{0, 0}, {0, 0}, {1, 0}, {1, 0}, {2, 1}, {3, 1}, {1, 1}, {0, 0}, {1, 0}},
			ranges: [][2]int{{0, 5}, {0, 1}, {1, 2}, {2, 3}, {2, 3}, {2, 3}, {3, 4}, {4, 5}, {4, 5}},
		},
		"columnless_root": {
			elements: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(0))}},
			leaves:   []int32{},
			levels:   [][2]int32{{0, 0}},
			ranges:   [][2]int{{0, 0}},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromSchemaList(tc.elements)
			require.NoError(t, err)
			require.Equal(t, tc.leaves, Leaves(sh))
			for i := range tc.elements {
				dl, rl := MaxLevels(sh, int32(i))
				require.Equal(t, tc.levels[i], [2]int32{dl, rl}, "element %d", i)
				first, end := LeafRange(sh, int32(i))
				require.Equal(t, tc.ranges[i], [2]int{first, end}, "element %d", i)
				ordinal := LeafOrdinal(sh, int32(i))
				if ordinal >= 0 {
					require.Equal(t, int32(i), tc.leaves[ordinal])
				} else {
					require.NotContains(t, tc.leaves, int32(i))
				}
			}
		})
	}
}

func TestIndexLeaves_Unreached(t *testing.T) {
	// The second tree, g{x}, follows the root's subtree and holds no column.
	sh := &SchemaHandler{SchemaElements: []*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(1))},
		leavesElement("a", 0, format.FieldRepetitionType_OPTIONAL),
		leavesElement("g", 1, format.FieldRepetitionType_OPTIONAL),
		leavesElement("x", 0, format.FieldRepetitionType_OPTIONAL),
	}, Infos: []*Tag{{ExName: "root"}, {ExName: "a"}, {ExName: "g"}, {ExName: "x"}}}
	sh.indexNames()
	require.Equal(t, []int32{1}, Leaves(sh))
	require.Equal(t, -1, LeafOrdinal(sh, 3))
	require.NoError(t, CheckLeaf(sh, 1))
	require.EqualError(t, CheckLeaf(sh, 3), "schema element 3 is not a leaf column")
	dl, rl := MaxLevels(sh, 3)
	require.Equal(t, [2]int32{0, 0}, [2]int32{dl, rl})
	for index, want := range [][2]int{{0, 1}, {0, 1}, {1, 1}, {1, 1}} {
		first, end := LeafRange(sh, int32(index))
		require.Equal(t, want, [2]int{first, end}, "element %d", index)
	}
}

func TestLeafHelpersOutOfRange(t *testing.T) {
	sh, err := NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(1))},
		leavesElement("a", 0, format.FieldRepetitionType_OPTIONAL),
	})
	require.NoError(t, err)
	for _, handler := range []*SchemaHandler{nil, sh} {
		for _, index := range []int32{-1, 2} {
			require.Equal(t, -1, LeafOrdinal(handler, index))
			dl, rl := MaxLevels(handler, index)
			require.Equal(t, [2]int32{0, 0}, [2]int32{dl, rl})
			first, end := LeafRange(handler, index)
			require.Equal(t, [2]int{0, 0}, [2]int{first, end})
		}
	}
	require.Nil(t, Leaves(nil))
}
