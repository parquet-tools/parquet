package types

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/parquet-tools/parquet/internal/common"
)

// ParseFloat16String parses a float string and returns 2-byte IEEE 754 half-precision binary.
func ParseFloat16String(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	// Parsing to float64 rather than float32 keeps a second rounding from moving text onto a tie.
	f, err := strconv.ParseFloat(s, 64)
	if errors.Is(err, strconv.ErrSyntax) {
		return nil, fmt.Errorf("invalid float16 value %q: %w", s, err)
	}
	// Underscores strconv accepted only separate digits, so the shortened text drops them.
	text, sticky := shortDecimal(strings.ReplaceAll(s, "_", ""))
	if text != s {
		f, err = strconv.ParseFloat(text, 64)
	}
	if err != nil && (!errors.Is(err, strconv.ErrRange) || !math.IsInf(f, 0)) {
		return nil, fmt.Errorf("invalid float16 value %q: %w", s, err)
	}
	h, tie := float16FromFloat64(f, 0)
	if tie {
		beyond := textBeyond(text, f)
		if beyond == 0 && sticky {
			beyond = 1
		}
		h, _ = float16FromFloat64(f, beyond)
	}
	return float16Bytes(h), nil
}

// shortDecimalDigits keeps more digits than any binary16 midpoint has, so the shortened text rounds alike.
const shortDecimalDigits = 40

// shortDecimal cuts a decimal's significand to shortDecimalDigits, since strconv misplaces the point past
// 800 digits; sticky reports a dropped nonzero digit. Other text is returned unchanged.
func shortDecimal(s string) (short string, sticky bool) {
	i, sign := 0, ""
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		sign, i = s[:1], 1
	}
	var kept []byte
	// The value is 0.kept × 10^point, counting dropped digits in point.
	point, mantissaDigits, sawDot := int64(0), 0, false
	for ; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '.' && !sawDot:
			sawDot = true
			continue
		case c < '0' || c > '9':
		case c == '0' && len(kept) == 0:
			mantissaDigits++
			if sawDot {
				point--
			}
			continue
		default:
			mantissaDigits++
			if !sawDot {
				point++
			}
			if len(kept) < shortDecimalDigits {
				kept = append(kept, c)
			} else if c != '0' {
				sticky = true
			}
			continue
		}
		break
	}
	if mantissaDigits <= shortDecimalDigits {
		return s, false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		exp, ok := parseExponent(s[i+1:])
		if !ok {
			return s, false
		}
		point += exp
	} else if i != len(s) {
		return s, false
	}
	if len(kept) == 0 {
		return sign + "0", false
	}
	return sign + "0." + string(kept) + "e" + strconv.FormatInt(point, 10), sticky
}

// parseExponent reads a signed decimal exponent, capping its size well past any float64.
func parseExponent(s string) (int64, bool) {
	neg := false
	if s != "" && (s[0] == '+' || s[0] == '-') {
		neg, s = s[0] == '-', s[1:]
	}
	if s == "" {
		return 0, false
	}
	var exp int64
	for _, c := range []byte(s) {
		if c < '0' || c > '9' {
			return 0, false
		}
		exp = min(exp*10+int64(c-'0'), 1<<40)
	}
	if neg {
		exp = -exp
	}
	return exp, true
}

// Float32ToFloat16 rounds f32 to the nearest binary16, ties to even, keeping NaNs as NaNs.
func Float32ToFloat16(f32 float32) []byte {
	b := math.Float32bits(f32)
	if b&0x7f800000 == 0x7f800000 && b&0x7fffff != 0 {
		// Read the payload from the bits, since converting to float64 may quiet the NaN.
		return float16Bytes(float16NaN(uint16(b>>16)&0x8000, uint16(b&0x7fffff>>13)))
	}
	h, _ := float16FromFloat64(float64(f32), 0)
	return float16Bytes(h)
}

// float16FromFloat64 rounds f to binary16 bits, ties to even unless beyond says the value f
// stands for lies farther from (+1) or nearer to (-1) zero; tie reports an exact tie.
func float16FromFloat64(f float64, beyond int) (h uint16, tie bool) {
	b := math.Float64bits(f)
	sign := uint16(b>>48) & 0x8000
	exp := int(b>>52) & 0x7ff
	frac := b & (1<<52 - 1)
	if exp == 0x7ff {
		if frac == 0 {
			return sign | 0x7c00, false
		}
		return float16NaN(sign, uint16(frac>>42)), false
	}
	mant := frac
	if exp != 0 {
		mant |= 1 << 52
	}
	// e is the binary16 biased exponent; below 1 the value is a multiple of 2^-24.
	e := exp - 1023 + 15
	if e >= 31 {
		return sign | 0x7c00, false
	}
	shift, base := uint(42), uint32(0)
	if e > 1 {
		base = uint32(e-1) << 10
	} else if e < 1 {
		shift = uint(43 - e)
	}
	var q, rem, half uint64
	if shift < 64 {
		q, rem, half = mant>>shift, mant&(1<<shift-1), 1<<(shift-1)
	} else {
		rem, half = mant, math.MaxUint64
	}
	// Bits grow with magnitude, so adding one carries into the exponent and reaches 0x7c00 on overflow.
	bits := base + uint32(q)
	tie = rem == half
	if rem > half || (tie && (beyond > 0 || (beyond == 0 && bits&1 == 1))) {
		bits++
	}
	return sign | uint16(min(bits, 0x7c00)), tie
}

// float16NaN builds a NaN from the top payload bits, keeping one set so it stays a NaN, as NumPy does.
func float16NaN(sign, payload uint16) uint16 {
	return sign | 0x7c00 | max(payload, 1)
}

// textBeyond reports whether the exact value of s lies farther from (+1) or nearer to (-1) zero than f.
func textBeyond(s string, f float64) int {
	exact, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0
	}
	return exact.Abs(exact).Cmp(new(big.Rat).SetFloat64(math.Abs(f)))
}

func float16Bytes(h uint16) []byte {
	return binary.LittleEndian.AppendUint16(make([]byte, 0, 2), h)
}

// ConvertFloat16LogicalValue converts FIXED[2] IEEE 754 half-precision to float32.
func ConvertFloat16LogicalValue(val any) any {
	rendered, _ := RenderFloat16(val)
	return rendered
}

// RenderFloat16 renders a FLOAT16, reporting bytes that are not one.
func RenderFloat16(val any) (any, error) {
	if val == nil {
		return nil, nil
	}

	b, ok := valueBytes(val)
	if !ok {
		return val, errUnrenderable("FLOAT16", "value is %T, not bytes", val)
	}
	if len(b) != common.Float16ByteLen {
		return val, errUnrenderable("FLOAT16", "is %d bytes, must be %d", len(b), common.Float16ByteLen)
	}

	u := binary.LittleEndian.Uint16(b)
	sign := ((u >> 15) & 0x1) != 0
	exp := (u >> 10) & 0x1F
	frac := u & 0x3FF

	var f float32
	switch exp {
	case 0x1F:
		if frac != 0 {
			f = float32(math.NaN())
		} else if sign {
			f = float32(math.Inf(-1))
		} else {
			f = float32(math.Inf(1))
		}
	case 0:
		mant := float32(frac) / 1024.0
		f = mant / float32(1<<14)
		if sign {
			f = -f
		}
	default:
		mant := 1.0 + float32(frac)/1024.0
		exponent := int(exp) - 15
		if exponent >= 0 {
			p := 1 << exponent
			f = mant * float32(p)
		} else {
			p := 1 << (-exponent)
			f = mant / float32(p)
		}
		if sign {
			f = -f
		}
	}

	return f, nil
}
