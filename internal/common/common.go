package common

import (
	"reflect"
)

const (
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
