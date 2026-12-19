package types

import (
	"encoding/binary"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func float16Bits(b []byte) uint16 { return binary.LittleEndian.Uint16(b) }

func TestParseFloat16String(t *testing.T) {
	tests := []struct {
		name   string
		input  string
		want   uint16
		errMsg string
	}{
		{name: "positive_float", input: "1.5", want: 0x3e00},
		{name: "negative_float", input: "-2.25", want: 0xc080},
		{name: "zero", input: "0", want: 0x0000},
		{name: "negative_zero", input: "-0", want: 0x8000},
		{name: "small_number", input: "0.0001", want: 0x068e},
		{name: "very_small_subnormal", input: "0.00001", want: 0x00a8},
		{name: "very_large_overflow", input: "100000", want: 0x7c00},
		{name: "infinity", input: "Inf", want: 0x7c00},
		{name: "negative_infinity", input: "-Inf", want: 0xfc00},
		{name: "nan", input: "NaN", want: 0x7e00},
		{name: "surrounding_whitespace", input: " 9.5 ", want: 0x48c0},
		{name: "rounds_to_nearest", input: "1.000732421875", want: 0x3c01},
		{name: "tie_to_even_down", input: "1.00048828125", want: 0x3c00},
		{name: "tie_to_even_up", input: "1.00146484375", want: 0x3c02},
		// Parsing to float32 would land on the tie below and round to 0x3c00.
		{name: "just_above_tie", input: "1.00048828126", want: 0x3c01},
		// float64 rounds these onto a tie; the text decides which way it goes.
		{name: "text_above_tie", input: "1.000488281250000000000001", want: 0x3c01},
		{name: "text_below_tie", input: "1.001464843749999999999999", want: 0x3c01},
		{name: "subnormal_text_above_tie", input: "2.9802322387695313e-08", want: 0x0001},
		{name: "subnormal_tie_to_zero", input: "2.98023223876953125e-08", want: 0x0000},
		{name: "smallest_subnormal", input: "5.960464477539063e-08", want: 0x0001},
		{name: "rounds_up_to_normal", input: "6.1035156e-05", want: 0x0400},
		{name: "largest_finite", input: "65504", want: 0x7bff},
		{name: "below_overflow_tie", input: "65519.99", want: 0x7bff},
		{name: "overflow_tie", input: "65520", want: 0x7c00},
		{name: "negative_overflow_tie", input: "-65520", want: 0xfc00},
		{name: "beyond_float32", input: "1e39", want: 0x7c00},
		{name: "beyond_float64", input: "-1e400", want: 0xfc00},
		// strconv misplaces the decimal point past 800 significant digits.
		{name: "long_significand", input: "100000000000000011102230246251565404236316680908203125" + strings.Repeat("0", 747) + "e-800", want: 0x3c00},
		{name: "long_text_above_tie", input: "1.00048828125" + strings.Repeat("0", 900) + "1", want: 0x3c01},
		{name: "long_text_below_tie", input: "1.00146484374" + strings.Repeat("9", 900), want: 0x3c01},
		{name: "long_leading_zeros", input: "0." + strings.Repeat("0", 900) + "1e905", want: 0x70e2},
		{name: "long_integer_part", input: "65519" + strings.Repeat("9", 900) + "e-900", want: 0x7bff},
		{name: "long_with_huge_exponent", input: "-1" + strings.Repeat("0", 900) + "e999999999999999999999", want: 0xfc00},
		{name: "long_with_tiny_exponent", input: "1" + strings.Repeat("0", 900) + "e-999999999999999999999", want: 0x0000},
		{name: "long_invalid", input: strings.Repeat("1", 900) + "x", errMsg: "invalid float16 value"},
		{name: "long_with_underscore", input: "1_00000000000000011102230246251565404236316680908203125" + strings.Repeat("0", 747) + "e-800", want: 0x3c00},
		{name: "long_underscored_exponent", input: "1" + strings.Repeat("0", 900) + "e-9_00", want: 0x3c00},
		{name: "underscores_above_tie", input: "1.000_488_281_250_000_000_000_001", want: 0x3c01},
		{name: "long_hex_above_tie", input: "0x1.002" + strings.Repeat("0", 900) + "1p0", want: 0x3c01},
		{name: "doubled_underscore", input: "1__0", errMsg: "invalid float16 value"},
		{name: "trailing_underscore", input: "1" + strings.Repeat("0", 900) + "_", errMsg: "invalid float16 value"},
		{name: "invalid", input: "abc", errMsg: "invalid float16 value"},
		{name: "trailing_garbage", input: "9.5abc", errMsg: "invalid float16 value"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := ParseFloat16String(tt.input)
			if tt.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
				return
			}
			require.NoError(t, err)
			require.Len(t, result, 2)
			require.Equal(t, tt.want, float16Bits(result), "got 0x%04x", float16Bits(result))
		})
	}
}

func TestFloat32ToFloat16(t *testing.T) {
	tests := map[string]struct {
		input uint32
		want  uint16
	}{
		"rounds_to_nearest":       {math.Float32bits(1.000732421875), 0x3c01},
		"tie_to_even_down":        {math.Float32bits(1.00048828125), 0x3c00},
		"tie_to_even_up":          {math.Float32bits(1.00146484375), 0x3c02},
		"largest_finite":          {math.Float32bits(65504), 0x7bff},
		"overflow_tie":            {math.Float32bits(65520), 0x7c00},
		"float32_subnormal":       {0x00000001, 0x0000},
		"negative_zero":           {0x80000000, 0x8000},
		"quiet_nan":               {0x7fc00000, 0x7e00},
		"low_payload_nan":         {0x7f800001, 0x7c01},
		"negative_low_payload":    {0xff800001, 0xfc01},
		"payload_in_kept_bits":    {0x7f802000, 0x7c01},
		"full_payload_nan":        {0x7fffffff, 0x7fff},
		"negative_infinity_input": {0xff800000, 0xfc00},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got := float16Bits(Float32ToFloat16(math.Float32frombits(tc.input)))
			require.Equal(t, tc.want, got, "got 0x%04x", got)
		})
	}
}

func TestFloat16RoundingExhaustive(t *testing.T) {
	value := func(h uint16) float64 {
		if h == 0x7c00 {
			return 65536 // where the next finite value would be, so the last midpoint is 65520
		}
		v, err := RenderFloat16(binary.LittleEndian.AppendUint16(nil, h))
		require.NoError(t, err)
		return float64(v.(float32))
	}
	parse := func(s string) uint16 {
		b, err := ParseFloat16String(s)
		require.NoError(t, err)
		return float16Bits(b)
	}
	for h := uint16(0); h < 0x7c00; h++ {
		for _, sign := range []uint16{0, 0x8000} {
			v := value(h)
			if sign != 0 {
				v = -v
			}
			require.Equal(t, sign|h, float16Bits(Float32ToFloat16(float32(v))), "0x%04x", sign|h)
			require.Equal(t, sign|h, parse(strconv.FormatFloat(v, 'g', -1, 32)), "0x%04x", sign|h)
		}

		// A midpoint needs one bit more than binary16, so float32 and float64 hold it exactly.
		mid := (value(h) + value(h+1)) / 2
		even := h + h&1
		require.Equal(t, even, float16Bits(Float32ToFloat16(float32(mid))), "midpoint above 0x%04x", h)
		require.Equal(t, h+1, float16Bits(Float32ToFloat16(math.Nextafter32(float32(mid), math.MaxFloat32))), "above midpoint 0x%04x", h)
		require.Equal(t, h, float16Bits(Float32ToFloat16(math.Nextafter32(float32(mid), 0))), "below midpoint 0x%04x", h)

		exact := strconv.FormatFloat(mid, 'e', 40, 64)
		require.Equal(t, even, parse(exact), "midpoint text above 0x%04x", h)
		mantissa, exponent, _ := strings.Cut(exact, "e")
		require.Equal(t, h+1, parse(mantissa+"1e"+exponent), "text above midpoint 0x%04x", h)
		require.Equal(t, h+1, parse(mantissa+strings.Repeat("0", 900)+"1e"+exponent), "long text above midpoint 0x%04x", h)
		require.Equal(t, h, parse(strconv.FormatFloat(math.Nextafter(mid, 0), 'g', -1, 64)), "text below midpoint 0x%04x", h)
	}
}
