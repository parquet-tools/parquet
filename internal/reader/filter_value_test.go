package reader

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/perr"
)

func makeElem(name string, pt format.Type, lt *format.LogicalType, ct *format.ConvertedType, length int32) *format.SchemaElement {
	el := &format.SchemaElement{
		Name:          name,
		Type:          &pt,
		LogicalType:   lt,
		ConvertedType: ct,
	}
	if length > 0 {
		el.TypeLength = &length
	}
	return el
}

func TestCoerceFilterValue(t *testing.T) {
	u32LT := &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: false}}
	u64LT := &format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: false}}

	boolEl := makeElem("b", format.Type_BOOLEAN, nil, nil, 0)
	i32El := makeElem("i32", format.Type_INT32, nil, nil, 0)
	u32El := makeElem("u32", format.Type_INT32, u32LT, nil, 0)
	i64El := makeElem("i64", format.Type_INT64, nil, nil, 0)
	u64El := makeElem("u64", format.Type_INT64, u64LT, nil, 0)
	f32El := makeElem("f32", format.Type_FLOAT, nil, nil, 0)
	f64El := makeElem("f64", format.Type_DOUBLE, nil, nil, 0)
	baEl := makeElem("ba", format.Type_BYTE_ARRAY, nil, nil, 0)
	flbaEl := makeElem("flba", format.Type_FIXED_LEN_BYTE_ARRAY, nil, nil, 4)

	// Nil value rejected.
	_, err := coerceFilterValue(nil, i32El)
	require.ErrorIs(t, err, perr.ErrInvalidOption)

	// Valid coercions across all Go numeric & string/byte types.
	v, err := coerceFilterValue(true, boolEl)
	require.NoError(t, err)
	require.Equal(t, true, v)
	_, err = coerceFilterValue("nope", boolEl)
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)

	for _, raw := range []any{int(5), int8(5), int16(5), int32(5), int64(5), uint(5), uint8(5), uint16(5), uint32(5), uint64(5)} {
		got32, err := coerceFilterValue(raw, i32El)
		require.NoError(t, err)
		require.Equal(t, int32(5), got32)
		gotU32, err := coerceFilterValue(raw, u32El)
		require.NoError(t, err)
		require.Equal(t, int32(5), gotU32)
		got64, err := coerceFilterValue(raw, i64El)
		require.NoError(t, err)
		require.Equal(t, int64(5), got64)
		gotU64, err := coerceFilterValue(raw, u64El)
		require.NoError(t, err)
		require.Equal(t, int64(5), gotU64)
	}

	// Out-of-range & wrong-type errors for signed/unsigned ints.
	for _, bad := range []any{int64(math.MaxInt32) + 1, int64(math.MinInt32) - 1, uint64(math.MaxUint64), uint(math.MaxUint), "x"} {
		_, err = coerceFilterValue(bad, i32El)
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	}
	for _, bad := range []any{int(-1), int8(-1), int16(-1), int32(-1), int64(-1), uint64(math.MaxUint32) + 1, "x"} {
		_, err = coerceFilterValue(bad, u32El)
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	}
	for _, bad := range []any{uint64(math.MaxUint64), "x"} {
		_, err = coerceFilterValue(bad, i64El)
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	}
	for _, bad := range []any{int(-1), "x"} {
		_, err = coerceFilterValue(bad, u64El)
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	}

	// Floats & doubles.
	v, err = coerceFilterValue(float32(1.5), f32El)
	require.NoError(t, err)
	require.Equal(t, float32(1.5), v)
	v, err = coerceFilterValue(float64(1.5), f32El)
	require.NoError(t, err)
	require.Equal(t, float32(1.5), v)
	_, err = coerceFilterValue("bad", f32El)
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)

	v, err = coerceFilterValue(float64(2.5), f64El)
	require.NoError(t, err)
	require.Equal(t, float64(2.5), v)
	v, err = coerceFilterValue(float32(2.5), f64El)
	require.NoError(t, err)
	require.Equal(t, float64(2.5), v)
	_, err = coerceFilterValue("bad", f64El)
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)

	// Byte arrays and fixed length.
	v, err = coerceFilterValue([]byte("abc"), baEl)
	require.NoError(t, err)
	require.Equal(t, "abc", v)
	_, err = coerceFilterValue(123, baEl)
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)

	v, err = coerceFilterValue("abcd", flbaEl)
	require.NoError(t, err)
	require.Equal(t, "abcd", v)
	_, err = coerceFilterValue("ab", flbaEl)
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)

	// Unknown physical type.
	badType := format.Type(999)
	_, err = coerceFilterValue(1, makeElem("bad", badType, nil, nil, 0))
	require.ErrorIs(t, err, perr.ErrUnsupported)
}

func TestFilterStatsOrderAndDecode(t *testing.T) {
	decCT := format.ConvertedType_DECIMAL
	intCT := format.ConvertedType_INTERVAL
	u32LT := &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: false}}

	require.True(t, canOrderStats(makeElem("i", format.Type_INT32, nil, nil, 0)))
	require.True(t, canOrderStats(makeElem("s", format.Type_BYTE_ARRAY, nil, nil, 0)))
	require.False(t, canOrderStats(makeElem("d", format.Type_FIXED_LEN_BYTE_ARRAY, &format.LogicalType{DECIMAL: &format.DecimalType{}}, nil, 8)))
	require.False(t, canOrderStats(makeElem("f16", format.Type_FIXED_LEN_BYTE_ARRAY, &format.LogicalType{FLOAT16: &format.Float16Type{}}, nil, 2)))
	require.False(t, canOrderStats(makeElem("dc", format.Type_BYTE_ARRAY, nil, &decCT, 0)))
	require.False(t, canOrderStats(makeElem("iv", format.Type_FIXED_LEN_BYTE_ARRAY, nil, &intCT, 12)))
	require.False(t, canOrderStats(makeElem("i96", format.Type_INT96, nil, nil, 0)))

	require.True(t, canUseLegacyStats(makeElem("b", format.Type_BOOLEAN, nil, nil, 0)))
	require.True(t, canUseLegacyStats(makeElem("i", format.Type_INT32, nil, nil, 0)))
	require.False(t, canUseLegacyStats(makeElem("u", format.Type_INT32, u32LT, nil, 0)))
	require.False(t, canUseLegacyStats(makeElem("s", format.Type_BYTE_ARRAY, nil, nil, 0)))

	// Decode stat bounds & edge cases.
	_, ok := decodeStatBound(nil, makeElem("b", format.Type_BOOLEAN, nil, nil, 0))
	require.False(t, ok)
	_, ok = decodeStatBound([]byte{}, makeElem("b", format.Type_BOOLEAN, nil, nil, 0))
	require.False(t, ok)
	bv, ok := decodeStatBound([]byte{1}, makeElem("b", format.Type_BOOLEAN, nil, nil, 0))
	require.True(t, ok)
	require.Equal(t, true, bv)

	_, ok = decodeStatBound([]byte{1, 2}, makeElem("i32", format.Type_INT32, nil, nil, 0))
	require.False(t, ok)
	_, ok = decodeStatBound([]byte{1, 2}, makeElem("i64", format.Type_INT64, nil, nil, 0))
	require.False(t, ok)

	nan32 := make([]byte, 4)
	binary.LittleEndian.PutUint32(nan32, math.Float32bits(float32(math.NaN())))
	_, ok = decodeStatBound(nan32, makeElem("f32", format.Type_FLOAT, nil, nil, 0))
	require.False(t, ok)
	f32Bytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(f32Bytes, math.Float32bits(1.5))
	fv32, ok := decodeStatBound(f32Bytes, makeElem("f32", format.Type_FLOAT, nil, nil, 0))
	require.True(t, ok)
	require.Equal(t, float32(1.5), fv32)
	_, ok = decodeStatBound([]byte{1}, makeElem("f32", format.Type_FLOAT, nil, nil, 0))
	require.False(t, ok)

	nan64 := make([]byte, 8)
	binary.LittleEndian.PutUint64(nan64, math.Float64bits(math.NaN()))
	_, ok = decodeStatBound(nan64, makeElem("f64", format.Type_DOUBLE, nil, nil, 0))
	require.False(t, ok)
	f64Bytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(f64Bytes, math.Float64bits(2.5))
	fv64, ok := decodeStatBound(f64Bytes, makeElem("f64", format.Type_DOUBLE, nil, nil, 0))
	require.True(t, ok)
	require.Equal(t, float64(2.5), fv64)
	_, ok = decodeStatBound([]byte{1}, makeElem("f64", format.Type_DOUBLE, nil, nil, 0))
	require.False(t, ok)
	sv, ok := decodeStatBound([]byte("hi"), makeElem("s", format.Type_BYTE_ARRAY, nil, nil, 0))
	require.True(t, ok)
	require.Equal(t, "hi", sv)
	_, ok = decodeStatBound([]byte("x"), makeElem("i96", format.Type_INT96, nil, nil, 0))
	require.False(t, ok)

	// Compare physical values including unsigned, float, double, mismatched, NaN, bool, and bytes.
	boolEl := makeElem("b", format.Type_BOOLEAN, nil, nil, 0)
	c, ok := comparePhysicalValues(false, true, boolEl)
	require.True(t, ok)
	require.Equal(t, -1, c)
	c, ok = comparePhysicalValues(true, false, boolEl)
	require.True(t, ok)
	require.Equal(t, 1, c)
	c, ok = comparePhysicalValues(true, true, boolEl)
	require.True(t, ok)
	require.Equal(t, 0, c)
	_, ok = comparePhysicalValues("bad", true, boolEl)
	require.False(t, ok)
	c, ok = comparePhysicalValues(int32(-1), int32(1), makeElem("u32", format.Type_INT32, u32LT, nil, 0))
	require.True(t, ok)
	require.Equal(t, 1, c)
	u64LT := &format.LogicalType{INTEGER: &format.IntType{BitWidth: 64, IsSigned: false}}
	c, ok = comparePhysicalValues(int64(-1), int64(1), makeElem("u64", format.Type_INT64, u64LT, nil, 0))
	require.True(t, ok)
	require.Equal(t, 1, c)
	_, ok = comparePhysicalValues("bad", int32(1), makeElem("i32", format.Type_INT32, nil, nil, 0))
	require.False(t, ok)
	_, ok = comparePhysicalValues("bad", int64(1), makeElem("i64", format.Type_INT64, nil, nil, 0))
	require.False(t, ok)
	c, ok = comparePhysicalValues(float32(1.0), float32(2.0), makeElem("f32", format.Type_FLOAT, nil, nil, 0))
	require.True(t, ok)
	require.Equal(t, -1, c)
	_, ok = comparePhysicalValues(float32(math.NaN()), float32(1), makeElem("f32", format.Type_FLOAT, nil, nil, 0))
	require.False(t, ok)
	c, ok = comparePhysicalValues(float64(2.0), float64(1.0), makeElem("f64", format.Type_DOUBLE, nil, nil, 0))
	require.True(t, ok)
	require.Equal(t, 1, c)
	_, ok = comparePhysicalValues(math.NaN(), float64(1), makeElem("f64", format.Type_DOUBLE, nil, nil, 0))
	require.False(t, ok)
	c, ok = comparePhysicalValues([]byte("a"), "b", makeElem("s", format.Type_BYTE_ARRAY, nil, nil, 0))
	require.True(t, ok)
	require.Equal(t, -1, c)
	_, ok = comparePhysicalValues(123, "b", makeElem("s", format.Type_BYTE_ARRAY, nil, nil, 0))
	require.False(t, ok)
	_, ok = comparePhysicalValues(1, 1, makeElem("bad", format.Type(999), nil, nil, 0))
	require.False(t, ok)
}
