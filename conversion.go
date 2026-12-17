package parquet

import (
	"fmt"
	"math/big"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	itypes "github.com/parquet-tools/parquet/internal/types"
)

// ParquetTypeToGoReflectType returns the Go representation of a physical type.
func ParquetTypeToGoReflectType(pt *format.Type, rt *format.FieldRepetitionType) (reflect.Type, error) {
	t := itypes.ParquetTypeToGoReflectType(pt, rt)
	if t == nil {
		return nil, fmt.Errorf("%w: unknown physical type %v", ErrInvalidSchemaElement, pt)
	}
	return t, nil
}

// FormatInterval formats a 12-byte Parquet INTERVAL.
func FormatInterval[T ~string | ~[]byte](interval T) (string, error) {
	if len(interval) != 12 {
		return "", fmt.Errorf("%w: INTERVAL requires 12 bytes, got %d", ErrUnrenderable, len(interval))
	}
	return itypes.FormatInterval(interval), nil
}

// IntervalToString formats a 12-byte Parquet INTERVAL byte slice.
func IntervalToString(interval []byte) (string, error) { return FormatInterval(interval) }

// WKBGeometryType extracts the geometry code from a WKB header.
func WKBGeometryType(b []byte) (int32, error) {
	kind, ok := itypes.WKBGeometryType(b)
	if !ok {
		return 0, fmt.Errorf("%w: invalid WKB header", ErrUnrenderable)
	}
	return kind, nil
}

// EncodeVariantObject encodes a VARIANT object with distinct field IDs and nonempty encoded values.
func EncodeVariantObject(ids []uint32, values [][]byte) ([]byte, error) {
	if len(ids) != len(values) {
		return nil, fmt.Errorf("VARIANT object has %d field IDs and %d values", len(ids), len(values))
	}
	seen := make(map[uint32]struct{}, len(ids))
	for i, id := range ids {
		if len(values[i]) == 0 {
			return nil, fmt.Errorf("VARIANT object field ID %d has an empty encoded value", id)
		}
		if _, ok := seen[id]; ok {
			return nil, fmt.Errorf("VARIANT object has duplicate field ID %d", id)
		}
		seen[id] = struct{}{}
	}
	return itypes.EncodeVariantObject(ids, values), nil
}

// ConvertIntegerLogicalValue checks integer width and signedness before rendering.
func ConvertIntegerLogicalValue(val any, pt *format.Type, it *format.IntType) (any, error) {
	if it == nil || pt == nil {
		return val, fmt.Errorf("%w: missing INTEGER type", ErrInvalidSchemaElement)
	}
	kind := reflect.Int32
	switch it.BitWidth {
	case 8, 16, 32:
		if *pt != format.Type_INT32 {
			return val, fmt.Errorf("%w: INTEGER(%d) requires INT32", ErrInvalidSchemaElement, it.BitWidth)
		}
	case 64:
		kind = reflect.Int64
		if *pt != format.Type_INT64 {
			return val, fmt.Errorf("%w: INTEGER(64) requires INT64", ErrInvalidSchemaElement)
		}
	default:
		return val, fmt.Errorf("%w: invalid INTEGER width %d", ErrInvalidSchemaElement, it.BitWidth)
	}
	if val != nil && reflect.TypeOf(val).Kind() != kind {
		return val, fmt.Errorf("%w: expected %s, got %T", ErrUnrenderable, *pt, val)
	}
	return itypes.RenderInteger(val, pt, it)
}

// ConvertDateLogicalValue renders a DATE value as an ISO date.
func ConvertDateLogicalValue(val any) (any, error) {
	if val != nil && reflect.TypeOf(val).Kind() != reflect.Int32 {
		return val, fmt.Errorf("%w: DATE requires int32, got %T", ErrUnrenderable, val)
	}
	return itypes.ConvertDateLogicalValue(val), nil
}

// ConvertTimeLogicalValue renders a TIME value using the annotated unit.
func ConvertTimeLogicalValue(val any, t *format.TimeType) (any, error) {
	if t == nil || t.Unit == nil || t.Unit.CountSetFieldsTimeUnit() != 1 {
		return val, fmt.Errorf("%w: TIME requires one unit", ErrInvalidSchemaElement)
	}
	kind := reflect.Int64
	if t.Unit.MILLIS != nil {
		kind = reflect.Int32
	}
	if val != nil && reflect.TypeOf(val).Kind() != kind {
		return val, fmt.Errorf("%w: TIME requires %s, got %T", ErrUnrenderable, kind, val)
	}
	return itypes.ConvertTimeLogicalValue(val, t), nil
}

// ConvertTimestampValue renders a converted TIMESTAMP in UTC.
func ConvertTimestampValue(val any, ct format.ConvertedType) (any, error) {
	if ct != format.ConvertedType_TIMESTAMP_MICROS && ct != format.ConvertedType_TIMESTAMP_MILLIS {
		return val, fmt.Errorf("%w: invalid TIMESTAMP annotation %v", ErrInvalidSchemaElement, ct)
	}
	if val != nil && reflect.TypeOf(val).Kind() != reflect.Int64 {
		return val, fmt.Errorf("%w: TIMESTAMP requires int64, got %T", ErrUnrenderable, val)
	}
	return itypes.ConvertTimestampValue(val, ct), nil
}

// ConvertDecimalValue renders an unscaled physical value as a JSON number.
func ConvertDecimalValue(val any, pt *format.Type, precision, scale int32) (any, error) {
	return itypes.RenderDecimal(val, pt, precision, scale)
}

// FormatDecimalBytes formats a big-endian two's-complement decimal.
func FormatDecimalBytes[T ~string | ~[]byte](raw T, precision, scale int32) (string, error) {
	if len(raw) == 0 {
		return "", fmt.Errorf("%w: empty DECIMAL", ErrUnrenderable)
	}
	if err := itypes.ValidateDecimal(precision, scale); err != nil {
		return "", err
	}
	return itypes.FormatDecimalBytes(raw, int(precision), int(scale)), nil
}

// DECIMAL_BYTE_ARRAY_ToString formats a binary decimal.
func DECIMAL_BYTE_ARRAY_ToString(raw []byte, precision, scale int32) (string, error) {
	return FormatDecimalBytes(raw, precision, scale)
}

// DECIMAL_INT_ToString formats an integer-backed decimal.
func DECIMAL_INT_ToString(dec int64, precision, scale int32) (string, error) {
	if err := itypes.ValidateDecimal(precision, scale); err != nil {
		return "", err
	}
	return itypes.DECIMAL_INT_ToString(dec, int(precision), int(scale)), nil
}

// StrIntToBinary encodes a base-ten integer, using the minimum width when length is zero.
func StrIntToBinary(num, order string, length int32, signed bool) ([]byte, error) {
	if order != "BigEndian" && order != "LittleEndian" {
		return nil, fmt.Errorf("unknown byte order %q", order)
	}
	n, ok := new(big.Int).SetString(num, 10)
	if !ok || length < 0 || (!signed && n.Sign() < 0) {
		return nil, fmt.Errorf("invalid integer %q or byte length %d", num, length)
	}
	bits := int64(n.BitLen())
	if signed {
		if n.Sign() < 0 {
			bits = int64(new(big.Int).Not(n).BitLen())
		}
		bits++
	}
	if length > 0 && bits > 8*int64(length) {
		return nil, fmt.Errorf("integer %q exceeds %d bytes", num, length)
	}
	return itypes.IntegerBytes(n, order, int(length), signed), nil
}
