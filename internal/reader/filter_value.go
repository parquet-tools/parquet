package reader

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/annotation"
	"github.com/parquet-tools/parquet/internal/perr"
)

// coerceFilterValue converts a caller-supplied Go predicate literal to the canonical
// physical value type stored by Parquet column elem.
func coerceFilterValue(val any, elem *format.SchemaElement) (any, error) {
	if val == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "filter value for column %q cannot be nil; use IsNull or NotNull", elem.GetName())
	}
	unsigned := annotation.UnsignedWidth(elem.ConvertedType, elem.LogicalType) > 0
	switch elem.GetType() {
	case format.Type_BOOLEAN:
		v, ok := val.(bool)
		if !ok {
			return nil, perr.Errorf(perr.ErrSchemaMismatch, "column %q expects bool, got %T", elem.GetName(), val)
		}
		return v, nil
	case format.Type_INT32:
		return coerceInt32(val, elem.GetName(), unsigned)
	case format.Type_INT64:
		return coerceInt64(val, elem.GetName(), unsigned)
	case format.Type_FLOAT:
		return coerceFloat32(val, elem.GetName())
	case format.Type_DOUBLE:
		return coerceFloat64(val, elem.GetName())
	case format.Type_BYTE_ARRAY, format.Type_INT96:
		return coerceBytes(val, elem.GetName(), -1)
	case format.Type_FIXED_LEN_BYTE_ARRAY:
		return coerceBytes(val, elem.GetName(), int(elem.GetTypeLength()))
	default:
		return nil, perr.Errorf(perr.ErrUnsupported, "unsupported filter physical type %s on column %q", elem.GetType(), elem.GetName())
	}
}

func coerceInt32(val any, col string, unsigned bool) (int32, error) {
	if unsigned {
		u, ok := toUint64(val)
		if !ok || u > math.MaxUint32 {
			return 0, perr.Errorf(perr.ErrSchemaMismatch, "column %q expects uint32-compatible value, got %T(%v)", col, val, val)
		}
		return int32(uint32(u)), nil
	}
	i, ok := toInt64(val)
	if !ok || i < math.MinInt32 || i > math.MaxInt32 {
		return 0, perr.Errorf(perr.ErrSchemaMismatch, "column %q expects int32-compatible value, got %T(%v)", col, val, val)
	}
	return int32(i), nil
}

func coerceInt64(val any, col string, unsigned bool) (int64, error) {
	if unsigned {
		u, ok := toUint64(val)
		if !ok {
			return 0, perr.Errorf(perr.ErrSchemaMismatch, "column %q expects uint64-compatible value, got %T(%v)", col, val, val)
		}
		return int64(u), nil
	}
	i, ok := toInt64(val)
	if !ok {
		return 0, perr.Errorf(perr.ErrSchemaMismatch, "column %q expects int64-compatible value, got %T(%v)", col, val, val)
	}
	return i, nil
}

func toInt64(val any) (int64, bool) {
	switch v := val.(type) {
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case uint8:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		if v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
}

func toUint64(val any) (uint64, bool) {
	switch v := val.(type) {
	case uint:
		return uint64(v), true
	case uint8:
		return uint64(v), true
	case uint16:
		return uint64(v), true
	case uint32:
		return uint64(v), true
	case uint64:
		return v, true
	case int:
		if v < 0 {
			return 0, false
		}
		return uint64(v), true
	case int8:
		if v < 0 {
			return 0, false
		}
		return uint64(v), true
	case int16:
		if v < 0 {
			return 0, false
		}
		return uint64(v), true
	case int32:
		if v < 0 {
			return 0, false
		}
		return uint64(v), true
	case int64:
		if v < 0 {
			return 0, false
		}
		return uint64(v), true
	default:
		return 0, false
	}
}

func coerceFloat32(val any, col string) (float32, error) {
	switch v := val.(type) {
	case float32:
		return v, nil
	case float64:
		return float32(v), nil
	default:
		return 0, perr.Errorf(perr.ErrSchemaMismatch, "column %q expects float32/float64, got %T", col, val)
	}
}

func coerceFloat64(val any, col string) (float64, error) {
	switch v := val.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	default:
		return 0, perr.Errorf(perr.ErrSchemaMismatch, "column %q expects float64/float32, got %T", col, val)
	}
}

func coerceBytes(val any, col string, fixedLen int) (string, error) {
	var s string
	switch v := val.(type) {
	case string:
		s = v
	case []byte:
		s = string(v)
	default:
		return "", perr.Errorf(perr.ErrSchemaMismatch, "column %q expects string or []byte, got %T", col, val)
	}
	if fixedLen >= 0 && len(s) != fixedLen {
		return "", perr.Errorf(perr.ErrSchemaMismatch, "column %q expects %d bytes, got %d", col, fixedLen, len(s))
	}
	return s, nil
}

// canOrderStats reports whether Parquet min/max statistics for elem follow the
// standard physical comparison order implemented by comparePhysicalValues.
func canOrderStats(elem *format.SchemaElement) bool {
	switch elem.GetType() {
	case format.Type_BOOLEAN, format.Type_INT32, format.Type_INT64, format.Type_FLOAT, format.Type_DOUBLE:
		return true
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		// DECIMAL on byte arrays uses signed big-endian two's complement; FLOAT16,
		// GEOMETRY, GEOGRAPHY, and INTERVAL also do not use unsigned byte order.
		if lt := elem.GetLogicalType(); lt != nil {
			if lt.IsSetDECIMAL() || lt.IsSetFLOAT16() || lt.IsSetGEOMETRY() || lt.IsSetGEOGRAPHY() {
				return false
			}
		}
		if elem.IsSetConvertedType() {
			switch elem.GetConvertedType() {
			case format.ConvertedType_DECIMAL, format.ConvertedType_INTERVAL:
				return false
			}
		}
		return true
	default:
		return false
	}
}

// canUseLegacyStats reports whether deprecated Statistics.Min/Max have unambiguous sort order.
func canUseLegacyStats(elem *format.SchemaElement) bool {
	switch elem.GetType() {
	case format.Type_BOOLEAN, format.Type_FLOAT, format.Type_DOUBLE:
		return true
	case format.Type_INT32, format.Type_INT64:
		return annotation.UnsignedWidth(elem.ConvertedType, elem.LogicalType) == 0
	default:
		return false
	}
}

// decodeStatBound decodes a raw Parquet min/max statistic byte slice into its physical value.
func decodeStatBound(raw []byte, elem *format.SchemaElement) (any, bool) {
	if raw == nil {
		return nil, false
	}
	switch elem.GetType() {
	case format.Type_BOOLEAN:
		if len(raw) < 1 {
			return nil, false
		}
		return raw[0] != 0, true
	case format.Type_INT32:
		if len(raw) != 4 {
			return nil, false
		}
		return int32(binary.LittleEndian.Uint32(raw)), true
	case format.Type_INT64:
		if len(raw) != 8 {
			return nil, false
		}
		return int64(binary.LittleEndian.Uint64(raw)), true
	case format.Type_FLOAT:
		if len(raw) != 4 {
			return nil, false
		}
		f := math.Float32frombits(binary.LittleEndian.Uint32(raw))
		if math.IsNaN(float64(f)) {
			return nil, false
		}
		return f, true
	case format.Type_DOUBLE:
		if len(raw) != 8 {
			return nil, false
		}
		f := math.Float64frombits(binary.LittleEndian.Uint64(raw))
		if math.IsNaN(f) {
			return nil, false
		}
		return f, true
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		return string(raw), true
	default:
		return nil, false
	}
}

// comparePhysicalValues compares two decoded physical values for elem.
// It returns (0, false) when either value is floating-point NaN or incomparable.
func comparePhysicalValues(a, b any, elem *format.SchemaElement) (int, bool) {
	unsigned := annotation.UnsignedWidth(elem.ConvertedType, elem.LogicalType) > 0
	switch elem.GetType() {
	case format.Type_BOOLEAN:
		av, ok1 := a.(bool)
		bv, ok2 := b.(bool)
		if !ok1 || !ok2 {
			return 0, false
		}
		if av == bv {
			return 0, true
		}
		if !av && bv {
			return -1, true
		}
		return 1, true
	case format.Type_INT32:
		av, ok1 := a.(int32)
		bv, ok2 := b.(int32)
		if !ok1 || !ok2 {
			return 0, false
		}
		if unsigned {
			return cmpOrdered(uint32(av), uint32(bv)), true
		}
		return cmpOrdered(av, bv), true
	case format.Type_INT64:
		av, ok1 := a.(int64)
		bv, ok2 := b.(int64)
		if !ok1 || !ok2 {
			return 0, false
		}
		if unsigned {
			return cmpOrdered(uint64(av), uint64(bv)), true
		}
		return cmpOrdered(av, bv), true
	case format.Type_FLOAT:
		av, ok1 := a.(float32)
		bv, ok2 := b.(float32)
		if !ok1 || !ok2 || math.IsNaN(float64(av)) || math.IsNaN(float64(bv)) {
			return 0, false
		}
		return cmpOrdered(av, bv), true
	case format.Type_DOUBLE:
		av, ok1 := a.(float64)
		bv, ok2 := b.(float64)
		if !ok1 || !ok2 || math.IsNaN(av) || math.IsNaN(bv) {
			return 0, false
		}
		return cmpOrdered(av, bv), true
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_INT96:
		ab, ok1 := asBytes(a)
		bb, ok2 := asBytes(b)
		if !ok1 || !ok2 {
			return 0, false
		}
		return bytes.Compare(ab, bb), true
	default:
		return 0, false
	}
}

func asBytes(v any) ([]byte, bool) {
	switch x := v.(type) {
	case string:
		return []byte(x), true
	case []byte:
		return x, true
	default:
		return nil, false
	}
}

func cmpOrdered[T ~int32 | ~int64 | ~uint32 | ~uint64 | ~float32 | ~float64](a, b T) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
