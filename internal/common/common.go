package common

import (
	"reflect"
	"strings"
)

const (
	ParGoPathDelimiter  = "\x01"
	ParGoRootInName     = "Parquet_go_root"
	ParGoRootExName     = "parquet_go_root"
	DefaultPageSize     = 8 * 1024
	DefaultRowGroupSize = 128 * 1024 * 1024
	MagicBytes          = "PAR1"
	MagicBytesEncrypted = "PARE"

	// Fixed widths required by the Parquet spec for FIXED_LEN_BYTE_ARRAY annotations.
	UUIDByteLen     = 16
	Float16ByteLen  = 2
	IntervalByteLen = 12
)

// Convert path slice to string
func PathToStr(path []string) string {
	return strings.Join(path, ParGoPathDelimiter)
}

// Convert string to path slice
func StrToPath(str string) []string {
	return strings.Split(str, ParGoPathDelimiter)
}

// Get the pathStr index in a path
func PathStrIndex(str string) int {
	return len(strings.Split(str, ParGoPathDelimiter))
}

func IsChildPath(parent, child string) bool {
	ln := len(parent)
	return strings.HasPrefix(child, parent) && (len(child) == ln || child[ln] == ParGoPathDelimiter[0])
}

func ToPtr[T any](value T) *T {
	return &value
}

// IsNil reports whether v is nil or holds a nil pointer, map, slice, function, channel, or interface, as a typed nil in an interface does.
func IsNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return rv.IsNil()
	}
	return false
}
