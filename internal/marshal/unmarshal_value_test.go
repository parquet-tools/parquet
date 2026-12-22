package marshal

import (
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

func TestSetPrimitiveValue_ComplexTypes(t *testing.T) {
	type FixedLenStruct struct {
		Data []byte `parquet:"name=data, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(FixedLenStruct))
	require.NoError(t, err)

	original := []any{
		FixedLenStruct{Data: []byte("test")},
	}
	tmap, err := encodeRows(original, sh)
	require.NoError(t, err)

	dst := make([]FixedLenStruct, 0)
	err = Unmarshal(tmap, 0, 1, &dst, sh)
	require.NoError(t, err)
	require.Equal(t, []byte("test"), dst[0].Data)
}

func TestSetByteSliceValue_Error(t *testing.T) {
	var b []byte
	po := reflect.ValueOf(&b).Elem()
	done, err := setByteSliceValue(po, 123) // int is not assignable to []byte
	require.False(t, done)
	require.Error(t, err)
}

func TestSetPrimitiveValue_Errors(t *testing.T) {
	// !po.IsValid()
	err := setPrimitiveValue(reflect.Value{}, 123)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid reflect value")

	// !po.CanSet()
	type S struct {
		Exported int32
	}
	s := S{}
	v := reflect.ValueOf(s).Field(0)
	err = setPrimitiveValue(v, int32(123))
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot set value")

	// Incompatible types without conversion
	var b bool
	v2 := reflect.ValueOf(&b).Elem()
	err = setPrimitiveValue(v2, "not a bool")
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot convert value of type")
}

func TestStoresUnsignedBits(t *testing.T) {
	int32T, int64T := format.TypePtr(format.Type_INT32), format.TypePtr(format.Type_INT64)
	integer := func(width int8, signed bool) *format.LogicalType {
		return &format.LogicalType{INTEGER: &format.IntType{BitWidth: width, IsSigned: signed}}
	}
	testCases := map[string]struct {
		se   *format.SchemaElement
		want bool
	}{
		"UINT_32":                     {se: &format.SchemaElement{Type: int32T, ConvertedType: format.ConvertedTypePtr(format.ConvertedType_UINT_32)}, want: true},
		"INTEGER(32,false)":           {se: &format.SchemaElement{Type: int32T, LogicalType: integer(32, false)}, want: true},
		"INTEGER(32,true)":            {se: &format.SchemaElement{Type: int32T, LogicalType: integer(32, true)}},
		"INTEGER(16,false)":           {se: &format.SchemaElement{Type: int32T, LogicalType: integer(16, false)}},
		"logical wins over converted": {se: &format.SchemaElement{Type: int32T, ConvertedType: format.ConvertedTypePtr(format.ConvertedType_UINT_32), LogicalType: integer(32, true)}},
		"DATE over UINT_32":           {se: &format.SchemaElement{Type: int32T, ConvertedType: format.ConvertedTypePtr(format.ConvertedType_UINT_32), LogicalType: &format.LogicalType{DATE: format.NewDateType()}}},
		"UINT_64 on INT64":            {se: &format.SchemaElement{Type: int64T, ConvertedType: format.ConvertedTypePtr(format.ConvertedType_UINT_64)}, want: true},
		"unannotated INT32":           {se: &format.SchemaElement{Type: int32T}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, storesUnsignedBits(tc.se))
		})
	}
}

func TestUnsignedValue(t *testing.T) {
	require.Equal(t, uint32(4294967295), unsignedValue(int32(-1), reflect.Uint64))
	require.Equal(t, uint32(4294967295), unsignedValue(int32(-1), reflect.Int64))
	require.Equal(t, uint32(4294967295), unsignedValue(int32(-1), reflect.Float64))
	// An interface keeps the stored value.
	require.Equal(t, int32(-1), unsignedValue(int32(-1), reflect.Interface))
	require.Equal(t, uint64(1<<64-1), unsignedValue(int64(-1), reflect.Uint64))
}

func TestFloatFitsIntegerBounds(t *testing.T) {
	for _, field := range []any{int8(0), int16(0), int32(0), int64(0), uint8(0), uint16(0), uint32(0), uint64(0)} {
		dst := reflect.ValueOf(field)
		t.Run(dst.Kind().String(), func(t *testing.T) {
			bits := dst.Type().Bits()
			lower := 0.0
			if dst.CanInt() {
				bits--
				lower = -math.Ldexp(1, bits)
			}
			upper := math.Ldexp(1, bits)
			require.True(t, floatFitsInteger(dst.Kind(), lower))
			require.False(t, floatFitsInteger(dst.Kind(), math.Floor(math.Nextafter(lower, math.Inf(-1)))))
			require.True(t, floatFitsInteger(dst.Kind(), math.Floor(math.Nextafter(upper, 0))))
			require.True(t, floatFitsInteger(dst.Kind(), math.Nextafter(upper, 0)))
			require.False(t, floatFitsInteger(dst.Kind(), upper))
			for _, n := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
				require.False(t, floatFitsInteger(dst.Kind(), n))
			}
		})
	}
}

func TestSetPrimitiveValueIntegerRange(t *testing.T) {
	const invalidFloat = "out of range"
	type count int8
	for _, tc := range []struct {
		value     any
		field     any
		wantError string
	}{
		{int32(127), count(127), ""},
		{int32(-128), int8(-128), ""},
		{int32(1000), count(0), "out of range"},
		{int32(-129), int8(0), "out of range"},
		{int64(1 << 31), int32(0), "out of range"},
		{int64(-1), uint64(0), "out of range"},
		{int32(255), uint8(255), ""},
		{int32(256), uint8(0), "out of range"},
		{uint32(128), int8(0), "out of range"},
		{uint32(255), uint8(255), ""},
		{uint32(256), uint8(0), "out of range"},
		{uint64(1 << 63), int64(0), "out of range"},
		{uint64(1<<63 - 1), int64(1<<63 - 1), ""},
		{-0x1p63, int64(math.MinInt64), ""},
		{math.Nextafter(-0x1p63, math.Inf(-1)), int64(0), invalidFloat},
		{0x1p63, int64(0), invalidFloat},
		{0x1p63, uint64(1 << 63), ""},
		{math.Nextafter(0x1p64, 0), uint64(0xfffffffffffff800), ""},
		{0x1p64, uint64(0), invalidFloat},
		{math.Copysign(0, -1), uint8(0), ""},
		{1.9, int8(1), ""},
		{-1.9, int8(-1), ""},
		{127.9, int8(127), ""},
		{-128.9, int8(-128), ""},
		{128.0, int8(0), invalidFloat},
		{-0.9, uint8(0), ""},
		{-1.0, uint8(0), invalidFloat},
		{math.NaN(), int32(0), invalidFloat},
		{math.Inf(-1), int64(0), invalidFloat},
		{math.Inf(1), uint64(0), invalidFloat},
		{int32(1), int(0), "fixed-width integer"},
		{int32(1), uint(0), "fixed-width integer"},
		{int32(1), uintptr(0), "fixed-width integer"},
	} {
		t.Run(fmt.Sprintf("%T(%v) to %T", tc.value, tc.value, tc.field), func(t *testing.T) {
			dst := reflect.New(reflect.TypeOf(tc.field)).Elem()
			err := setPrimitiveValue(dst, tc.value)
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantError)
			}
			require.Equal(t, tc.field, dst.Interface())
		})
	}
}

// TestSetPrimitiveValueFloat32Range pins that a finite double reads into a float32 field rounded, unless it overflows the float32 range.
func TestSetPrimitiveValueFloat32Range(t *testing.T) {
	type temperature float32
	for _, tc := range []struct {
		value     float64
		field     any
		wantError bool
	}{
		{1.9, float32(1.9), false},
		{math.MaxFloat32, temperature(math.MaxFloat32), false},
		{-math.MaxFloat32, float32(-math.MaxFloat32), false},
		{math.Nextafter(math.MaxFloat32, math.Inf(1)), float32(math.MaxFloat32), false},
		{math.Nextafter(math.MaxFloat32+0x1p103, 0), float32(math.MaxFloat32), false},
		// Halfway between MaxFloat32 and 2^128 rounds to even, which is infinity.
		{math.MaxFloat32 + 0x1p103, float32(0), true},
		{-(math.MaxFloat32 + 0x1p103), temperature(0), true},
		{1e300, float32(0), true},
		{-1e300, temperature(0), true},
		{math.Inf(1), float32(math.Inf(1)), false},
	} {
		t.Run(fmt.Sprintf("%v to %T", tc.value, tc.field), func(t *testing.T) {
			dst := reflect.New(reflect.TypeOf(tc.field)).Elem()
			err := setPrimitiveValue(dst, tc.value)
			if tc.wantError {
				require.ErrorContains(t, err, "out of range")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.field, dst.Interface())
		})
	}

	var f float32
	require.NoError(t, setPrimitiveValue(reflect.ValueOf(&f).Elem(), math.NaN()))
	require.True(t, math.IsNaN(float64(f)))
}

// variantTree contains itself, so a VARIANT read into it must not step into its slices forever.
type variantTree []variantTree

// TestUnmarshalVariantTargetShape pins that a collection VARIANT is rejected when the Go type is one level too deep or too shallow.
func TestUnmarshalVariantTargetShape(t *testing.T) {
	type list struct {
		L []any `parquet:"name=l, type=LIST, valuetype=VARIANT"`
	}
	type repeated struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	type mapping struct {
		M map[string]any `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
	}
	values := []any{[]any{"a"}, "b"}
	const tooDeep, tooShallow = "could not set variant value at path end", "repeated VARIANT needs a slice"
	for name, tc := range map[string]struct {
		row     any
		target  any
		wantErr string
	}{
		"list into a recursive slice":     {list{values}, []struct{ L variantTree }{}, tooDeep},
		"list into slices":                {list{values}, []struct{ L [][]any }{}, tooDeep},
		"repeated into a recursive slice": {repeated{values}, []struct{ V variantTree }{}, tooDeep},
		"repeated into slices":            {repeated{values}, []struct{ V [][]any }{}, tooDeep},
		"map into a recursive slice":      {mapping{map[string]any{"one": values}}, []struct{ M map[string]variantTree }{}, tooDeep},
		"map into slices":                 {mapping{map[string]any{"one": values}}, []struct{ M map[string][]any }{}, tooDeep},
		// Each element would overwrite the one before, keeping only the last.
		"repeated into any":         {repeated{values}, []struct{ V any }{}, tooShallow},
		"repeated into a pointer":   {repeated{values}, []struct{ V *any }{}, tooShallow},
		"repeated into one variant": {repeated{values}, []struct{ V types.Variant }{}, tooShallow},
	} {
		t.Run(name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(reflect.TypeOf(tc.row)).Interface())
			require.NoError(t, err)
			tables, err := encodeRows([]any{tc.row}, sh)
			require.NoError(t, err)
			dst := reflect.New(reflect.TypeOf(tc.target)).Interface()
			done := make(chan error, 1)
			go func() { done <- Unmarshal(tables, 0, 1, dst, sh) }()
			select {
			case err := <-done:
				require.ErrorContains(t, err, tc.wantErr)
			case <-time.After(5 * time.Second):
				t.Fatal("unmarshal did not return")
			}
		})
	}
}

func TestNamedByteElements(t *testing.T) {
	type octet byte
	type binaryValue []octet
	var b binaryValue
	dst := reflect.ValueOf(&b).Elem()
	done, err := setByteSliceValue(dst, []byte{0, 255})
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, binaryValue{0, 255}, b)
	done, err = setByteSliceValue(dst, nil)
	require.NoError(t, err)
	require.True(t, done)
}

type EmbeddedLeaf struct{ B int32 }

type embeddedHidden struct{ C int32 }

type embeddedOuter struct {
	A int32
	*EmbeddedLeaf
	*embeddedHidden
}

func TestFieldByIndex(t *testing.T) {
	outerType := reflect.TypeFor[embeddedOuter]()
	index := func(name string) []int {
		f, ok := outerType.FieldByName(name)
		require.True(t, ok)
		return f.Index
	}
	t.Run("direct", func(t *testing.T) {
		var o embeddedOuter
		v, err := fieldByIndex(reflect.ValueOf(&o).Elem(), index("A"), true)
		require.NoError(t, err)
		v.SetInt(1)
		require.Equal(t, int32(1), o.A)
	})
	t.Run("allocates-nil-embedded-pointer", func(t *testing.T) {
		var o embeddedOuter
		v, err := fieldByIndex(reflect.ValueOf(&o).Elem(), index("B"), true)
		require.NoError(t, err)
		v.SetInt(2)
		require.Equal(t, &EmbeddedLeaf{B: 2}, o.EmbeddedLeaf)
	})
	t.Run("keeps-set-embedded-pointer", func(t *testing.T) {
		leaf := &EmbeddedLeaf{B: 5}
		o := embeddedOuter{EmbeddedLeaf: leaf}
		v, err := fieldByIndex(reflect.ValueOf(&o).Elem(), index("B"), true)
		require.NoError(t, err)
		v.SetInt(3)
		require.Same(t, leaf, o.EmbeddedLeaf)
		require.Equal(t, int32(3), leaf.B)
	})
	t.Run("unexported-embedded-pointer", func(t *testing.T) {
		var o embeddedOuter
		_, err := fieldByIndex(reflect.ValueOf(&o).Elem(), index("C"), true)
		require.EqualError(t, err, "cannot set embedded pointer to unexported struct marshal.embeddedHidden")
		require.Nil(t, o.embeddedHidden)
	})
	t.Run("no-alloc", func(t *testing.T) {
		var o embeddedOuter
		for _, name := range []string{"B", "C"} {
			v, err := fieldByIndex(reflect.ValueOf(&o).Elem(), index(name), false)
			require.NoError(t, err)
			require.False(t, v.IsValid())
		}
		require.Equal(t, embeddedOuter{}, o)
		o.EmbeddedLeaf = &EmbeddedLeaf{B: 4}
		v, err := fieldByIndex(reflect.ValueOf(&o).Elem(), index("B"), false)
		require.NoError(t, err)
		require.Equal(t, int64(4), v.Int())
	})
}

func TestHandleStructUnexportedEmbeddedPointer(t *testing.T) {
	var o embeddedOuter
	s := &unmarshalState{}
	tc := &tableContext{path: []string{"Root", "C"}, definitionLevels: []int32{0, 0}}
	_, _, _, err := s.handleStruct(reflect.ValueOf(&o).Elem(), tc, 0, 0)
	require.EqualError(t, err, `field "C": cannot set embedded pointer to unexported struct marshal.embeddedHidden`)
}
