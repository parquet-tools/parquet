package types

import (
	"errors"
	"strconv"
	"strings"
)

// maxExactDigits exceeds any float64 midpoint's 767 digits and fits strconv's 800-digit buffer,
// which before Go 1.28 misplaced the point of longer integer parts (golang/go#82118).
const maxExactDigits = 780

// parseFloatText parses s as strconv.ParseFloat does, shortening a long significand first; it
// returns the text it parsed, which rounds as s does at every float width.
func parseFloatText(s string, bitSize int) (float64, string, error) {
	f, err := strconv.ParseFloat(s, bitSize)
	if errors.Is(err, strconv.ErrSyntax) || len(s) <= maxExactDigits {
		return f, s, err
	}
	// Underscores strconv accepted only separate digits, so the shortened text drops them.
	clean := strings.ReplaceAll(s, "_", "")
	text := shortDecimal(clean)
	if text == clean {
		return f, s, err
	}
	f, err = strconv.ParseFloat(text, bitSize)
	var numErr *strconv.NumError
	if errors.As(err, &numErr) {
		numErr.Num = s
	}
	return f, text, err
}

// shortDecimal cuts a decimal significand past maxExactDigits, appending a 1 for any nonzero
// digit it drops so ties still break upward; other text is returned unchanged.
func shortDecimal(s string) string {
	i, sign := 0, ""
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		sign, i = s[:1], 1
	}
	var kept []byte
	// The value is 0.kept × 10^point, counting dropped digits in point.
	point, mantissaDigits, sawDot, sticky := int64(0), 0, false, false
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
			if len(kept) < maxExactDigits {
				kept = append(kept, c)
			} else if c != '0' {
				sticky = true
			}
			continue
		}
		break
	}
	if mantissaDigits <= maxExactDigits {
		return s
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		exp, ok := parseExponent(s[i+1:])
		if !ok {
			return s
		}
		point += exp
	} else if i != len(s) {
		return s
	}
	if len(kept) == 0 {
		return sign + "0"
	}
	if sticky {
		kept = append(kept, '1')
	}
	return sign + "0." + string(kept) + "e" + strconv.FormatInt(point, 10)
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
