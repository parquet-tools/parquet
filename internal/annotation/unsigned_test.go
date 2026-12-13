package annotation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
)

func TestUnsignedWidth(t *testing.T) {
	ct := format.ConvertedTypePtr
	integer := func(width int8, signed bool) *format.LogicalType {
		return &format.LogicalType{INTEGER: &format.IntType{BitWidth: width, IsSigned: signed}}
	}
	testCases := map[string]struct {
		cT   *format.ConvertedType
		lT   *format.LogicalType
		want int
	}{
		"UINT_8":                      {cT: ct(format.ConvertedType_UINT_8), want: 8},
		"UINT_16":                     {cT: ct(format.ConvertedType_UINT_16), want: 16},
		"UINT_32":                     {cT: ct(format.ConvertedType_UINT_32), want: 32},
		"UINT_64":                     {cT: ct(format.ConvertedType_UINT_64), want: 64},
		"INT_32":                      {cT: ct(format.ConvertedType_INT_32)},
		"DECIMAL":                     {cT: ct(format.ConvertedType_DECIMAL)},
		"INTEGER(32,false)":           {lT: integer(32, false), want: 32},
		"INTEGER(64,true)":            {lT: integer(64, true)},
		"logical wins over converted": {cT: ct(format.ConvertedType_UINT_32), lT: integer(32, true)},
		"logical without INTEGER":     {lT: &format.LogicalType{DATE: format.NewDateType()}},
		"logical DATE over UINT_32":   {cT: ct(format.ConvertedType_UINT_32), lT: &format.LogicalType{DATE: format.NewDateType()}},
		"unannotated":                 {},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, UnsignedWidth(tc.cT, tc.lT))
		})
	}
}
