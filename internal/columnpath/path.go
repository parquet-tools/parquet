// Package columnpath holds rootless column paths of file names and formats them for diagnostics.
package columnpath

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

// Path is a column's rootless path of file field names, one name per component.
type Path []string

// String formats the path as Format does.
func (p Path) String() string { return Format(p) }

// Key encodes p as a map key no other path shares, prefixing each name with its length.
func Key(p Path) string {
	var b strings.Builder
	for _, name := range p {
		b.WriteString(strconv.Itoa(len(name)))
		b.WriteByte(':')
		b.WriteString(name)
	}
	return b.String()
}

// Format joins path components with dots, quoting ambiguous names and escaping non-printable bytes.
func Format(parts []string) string {
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte('.')
		}
		if needsQuote(part) {
			part = strconv.Quote(part)
		}
		b.WriteString(part)
	}
	return b.String()
}

func needsQuote(name string) bool {
	if name == "" {
		return true
	}
	for len(name) > 0 {
		r, size := utf8.DecodeRuneInString(name)
		if r == '.' || r == '"' || r == '\\' || r == ' ' || !strconv.IsPrint(r) || (r == utf8.RuneError && size == 1) {
			return true
		}
		name = name[size:]
	}
	return false
}
