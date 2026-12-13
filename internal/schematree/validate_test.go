package schematree

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		elements []*format.SchemaElement
		want     string
	}{
		{"empty", nil, "empty schema"},
		{"nil-element", []*format.SchemaElement{nil}, "element 0 is nil"},
		{"outside-root", []*format.SchemaElement{{}, {}}, "outside the root subtree"},
		{"negative", []*format.SchemaElement{{NumChildren: common.ToPtr(int32(-1))}}, "negative num_children"},
		{"missing-child", []*format.SchemaElement{{NumChildren: common.ToPtr(int32(2))}, {}}, "1 unfulfilled child"},
		{"complete", []*format.SchemaElement{{NumChildren: common.ToPtr(int32(1))}, {}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(tc.elements)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}
