package types

import (
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// float64TieText is 1 + 2^-53, halfway between 1 and the next float64, padded past 800 digits.
var float64TieText = "100000000000000011102230246251565404236316680908203125" + strings.Repeat("0", 747) + "e-800"

func TestParseFloatText(t *testing.T) {
	// A subnormal midpoint has the most significant digits a float64 midpoint can: 767 here.
	midpoint := new(big.Float).SetMantExp(new(big.Float).SetInt64(1<<53-3), -1075).Text('e', 800)
	mantissa, exponent, _ := strings.Cut(midpoint, "e")

	testCases := map[string]struct {
		input   string
		bitSize int
		want    float64
		err     error
	}{
		"short":                      {"1.5", 64, 1.5, nil},
		"double_long_tie":            {float64TieText, 64, 1, nil},
		"double_long_tie_underscore": {"1_" + float64TieText[1:], 64, 1, nil},
		"double_long_above_tie":      {"1.00000000000000011102230246251565404236316680908203125" + strings.Repeat("0", 800) + "1", 64, math.Nextafter(1, 2), nil},
		"float_long_tie":             {"1000000059604644775390625" + strings.Repeat("0", 790) + "e-814", 32, 1, nil},
		"float_long_above_tie":       {"1.000000059604644775390625" + strings.Repeat("0", 800) + "1", 32, float64(math.Nextafter32(1, 2)), nil},
		"subnormal_midpoint":         {midpoint, 64, math.Float64frombits(1<<52 - 2), nil},
		"subnormal_above_midpoint":   {mantissa + "1e" + exponent, 64, math.Float64frombits(1<<52 - 1), nil},
		"long_leading_zeros":         {"0." + strings.Repeat("0", 900) + "15e901", 64, 1.5, nil},
		"long_huge_exponent":         {"1" + strings.Repeat("0", 900) + "e99999999999", 64, math.Inf(1), strconv.ErrRange},
		"long_tiny_exponent":         {"-1" + strings.Repeat("0", 900) + "e-99999999999", 64, math.Copysign(0, -1), nil},
		"long_invalid":               {strings.Repeat("1", 900) + "x", 64, 0, strconv.ErrSyntax},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got, _, err := parseFloatText(tc.input, tc.bitSize)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
				var numErr *strconv.NumError
				require.True(t, errors.As(err, &numErr))
				require.Equal(t, tc.input, numErr.Num, "the error names the text as given")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, math.Float64bits(tc.want), math.Float64bits(got), "got %v", got)
		})
	}
}

func TestParseFloatTextLeavesShortInput(t *testing.T) {
	// Short text cannot need cutting, so even underscores are left for strconv alone.
	allocs := testing.AllocsPerRun(100, func() { _, _, _ = parseFloatText("1_000.5", 64) })
	require.Zero(t, allocs)
}

func TestShortDecimal(t *testing.T) {
	long := strings.Repeat("1", maxExactDigits)
	testCases := map[string]struct {
		input, want string
	}{
		"short_unchanged":         {"123.45e6", "123.45e6"},
		"at_limit_unchanged":      {long, long},
		"trailing_zeros_dropped":  {long + "000", "0." + long + "e783"},
		"nonzero_dropped_is_kept": {long + "05", "0." + long + "1e782"},
		"fraction_point":          {"0.00" + long + "9e3", "0." + long + "1e1"},
		"signed":                  {"-" + long + "0", "-0." + long + "e781"},
		"all_zeros":               {strings.Repeat("0", 900), "0"},
		"hex_unchanged":           {"0x" + strings.Repeat("1", 900) + "p0", "0x" + strings.Repeat("1", 900) + "p0"},
		"bad_exponent_unchanged":  {long + "0e", long + "0e"},
		"trailing_text_unchanged": {long + "0x", long + "0x"},
		"second_point_unchanged":  {long + "0.1.2", long + "0.1.2"},
		"exponent_capped":         {long + "0e99999999999999999999999", "0." + long + "e1099511628557"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, shortDecimal(tc.input))
		})
	}
}
