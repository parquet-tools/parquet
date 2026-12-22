package types

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"

	"github.com/parquet-tools/parquet/format"
)

// ShreddedPrimitive turns the values of one typed_value column into the VARIANT primitive the shredding spec gives its type.
type ShreddedPrimitive struct {
	primitive uint8 // a variantPrimitive* constant
	scale     uint8 // the DECIMAL scale
}

// NewShreddedPrimitive returns the converter for the typed_value column se, or an error if the spec does not allow its type.
func NewShreddedPrimitive(se *format.SchemaElement) (ShreddedPrimitive, error) {
	if se == nil || se.Type == nil {
		return ShreddedPrimitive{}, fmt.Errorf("a typed_value without a physical type is not a type a shredded VARIANT can use")
	}
	lt := shreddedLogicalType(se)
	if p, ok := shreddedPrimitive(se, lt); ok {
		return p, nil
	}
	return ShreddedPrimitive{}, fmt.Errorf("%s is not a type a shredded VARIANT can use", describeShreddedType(se, lt))
}

// shreddedPrimitive maps a physical and logical type to its entry in the spec's table of shredded value types.
func shreddedPrimitive(se *format.SchemaElement, lt *format.LogicalType) (ShreddedPrimitive, bool) {
	if lt != nil && lt.DECIMAL != nil {
		return shreddedDecimal(se.GetType(), lt.DECIMAL)
	}
	signed := func(width int8) bool {
		return lt != nil && lt.INTEGER != nil && lt.INTEGER.IsSigned && lt.INTEGER.BitWidth == width
	}
	switch se.GetType() {
	case format.Type_BOOLEAN, format.Type_FLOAT, format.Type_DOUBLE:
		return ShreddedPrimitive{}, lt == nil
	case format.Type_INT32:
		switch {
		case lt == nil || signed(32):
			return ShreddedPrimitive{}, true
		case signed(8):
			return ShreddedPrimitive{primitive: variantPrimitiveInt8}, true
		case signed(16):
			return ShreddedPrimitive{primitive: variantPrimitiveInt16}, true
		case lt.DATE != nil:
			return ShreddedPrimitive{primitive: variantPrimitiveDate}, true
		}
	case format.Type_INT64:
		switch {
		case lt == nil || signed(64):
			return ShreddedPrimitive{}, true
		case lt.TIME != nil && !lt.TIME.IsAdjustedToUTC && lt.TIME.Unit != nil && lt.TIME.Unit.IsSetMICROS():
			return ShreddedPrimitive{primitive: variantPrimitiveTimeNTZ}, true
		case lt.TIMESTAMP != nil:
			return shreddedTimestamp(lt.TIMESTAMP)
		}
	case format.Type_BYTE_ARRAY:
		switch {
		case lt == nil:
			return ShreddedPrimitive{primitive: variantPrimitiveBinary}, true
		case lt.STRING != nil:
			return ShreddedPrimitive{}, true
		}
	case format.Type_FIXED_LEN_BYTE_ARRAY:
		return ShreddedPrimitive{primitive: variantPrimitiveUUID}, lt != nil && lt.UUID != nil && se.GetTypeLength() == 16
	}
	return ShreddedPrimitive{}, false
}

// shreddedDecimal also bounds the precision by what the physical type and its VARIANT decimal can hold.
func shreddedDecimal(t format.Type, d *format.DecimalType) (ShreddedPrimitive, bool) {
	p := ShreddedPrimitive{scale: uint8(d.Scale)}
	var maxPrecision int32
	switch t {
	case format.Type_INT32:
		p.primitive, maxPrecision = variantPrimitiveDecimal4, 9
	case format.Type_INT64:
		p.primitive, maxPrecision = variantPrimitiveDecimal8, 18
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		p.primitive, maxPrecision = variantPrimitiveDecimal16, 38
	default:
		return p, false
	}
	return p, d.Precision >= 1 && d.Precision <= maxPrecision && d.Scale >= 0 && d.Scale <= d.Precision
}

func shreddedTimestamp(ts *format.TimestampType) (ShreddedPrimitive, bool) {
	if ts.Unit == nil {
		return ShreddedPrimitive{}, false
	}
	switch {
	case ts.Unit.IsSetMICROS() && ts.IsAdjustedToUTC:
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampMicro}, true
	case ts.Unit.IsSetMICROS():
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampNTZMicro}, true
	case ts.Unit.IsSetNANOS() && ts.IsAdjustedToUTC:
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampNano}, true
	case ts.Unit.IsSetNANOS():
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampNTZNano}, true
	}
	return ShreddedPrimitive{}, false
}

// shreddedLogicalType returns se's logical type, or the one its converted type stands for when it has none.
func shreddedLogicalType(se *format.SchemaElement) *format.LogicalType {
	if se.LogicalType != nil || se.ConvertedType == nil {
		return se.LogicalType
	}
	// A converted type without a counterpart in the spec's table leaves the type empty, so it is refused.
	lt := format.NewLogicalType()
	switch c := se.GetConvertedType(); c {
	case format.ConvertedType_INT_8, format.ConvertedType_INT_16, format.ConvertedType_INT_32, format.ConvertedType_INT_64:
		lt.INTEGER = &format.IntType{BitWidth: int8(8 << (c - format.ConvertedType_INT_8)), IsSigned: true}
	case format.ConvertedType_DECIMAL:
		lt.DECIMAL = &format.DecimalType{Scale: se.GetScale(), Precision: se.GetPrecision()}
	case format.ConvertedType_DATE:
		lt.DATE = format.NewDateType()
	case format.ConvertedType_TIMESTAMP_MICROS:
		// The converted timestamps stand for UTC-adjusted values.
		lt.TIMESTAMP = &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}
	case format.ConvertedType_UTF8:
		lt.STRING = format.NewStringType()
	}
	return lt
}

// describeShreddedType names a typed_value column's type for an error.
func describeShreddedType(se *format.SchemaElement, lt *format.LogicalType) string {
	physical := se.GetType().String()
	if se.GetType() == format.Type_FIXED_LEN_BYTE_ARRAY {
		physical = fmt.Sprintf("%s(%d)", physical, se.GetTypeLength())
	}
	if se.LogicalType == nil && se.ConvertedType != nil {
		return physical + " " + se.GetConvertedType().String()
	}
	if lt != nil {
		v := reflect.ValueOf(lt).Elem()
		for i := range v.NumField() {
			if f := v.Field(i); f.Kind() == reflect.Pointer && !f.IsNil() {
				return fmt.Sprintf("%s %v", physical, f.Interface())
			}
		}
	}
	return physical
}

// Value returns the VARIANT for one physical value: a Go value the encoder maps to it, or the encoded primitive itself.
func (p ShreddedPrimitive) Value(val any) (any, error) {
	if val == nil {
		return nil, nil
	}
	switch p.primitive {
	case variantPrimitiveInt8, variantPrimitiveInt16:
		v, ok := val.(int32)
		bits := 8 << (p.primitive - variantPrimitiveInt8)
		if !ok || int64(v) < -1<<(bits-1) || int64(v) >= 1<<(bits-1) {
			return nil, fmt.Errorf("typed_value %v is not an INT(%d)", val, bits)
		}
		if bits == 8 {
			return int8(v), nil
		}
		return int16(v), nil
	case variantPrimitiveBinary:
		return physicalBytes(val, -1)
	case variantPrimitiveDate:
		v, ok := val.(int32)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a DATE", val)
		}
		return Variant{Value: binary.LittleEndian.AppendUint32(p.header(4), uint32(v))}, nil
	case variantPrimitiveDecimal4:
		v, ok := val.(int32)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a DECIMAL on INT32", val)
		}
		return Variant{Value: binary.LittleEndian.AppendUint32(append(p.header(5), p.scale), uint32(v))}, nil
	case variantPrimitiveDecimal8:
		v, ok := val.(int64)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a DECIMAL on INT64", val)
		}
		return Variant{Value: binary.LittleEndian.AppendUint64(append(p.header(9), p.scale), uint64(v))}, nil
	case variantPrimitiveDecimal16:
		return p.decimal16(val)
	case variantPrimitiveTimeNTZ, variantPrimitiveTimestampMicro, variantPrimitiveTimestampNTZMicro,
		variantPrimitiveTimestampNano, variantPrimitiveTimestampNTZNano:
		v, ok := val.(int64)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a TIME or TIMESTAMP", val)
		}
		return Variant{Value: binary.LittleEndian.AppendUint64(p.header(8), uint64(v))}, nil
	case variantPrimitiveUUID:
		b, err := physicalBytes(val, 16)
		if err != nil {
			return nil, err
		}
		return Variant{Value: append(p.header(len(b)), b...)}, nil
	}
	return val, nil
}

// decimal16 widens a big-endian two's-complement DECIMAL to the 16 little-endian bytes a decimal16 holds.
func (p ShreddedPrimitive) decimal16(val any) (any, error) {
	b, err := physicalBytes(val, -1)
	if err != nil {
		return nil, err
	}
	// A wider column pads with sign bytes, which the 16 bytes of a decimal16 can drop.
	for len(b) > 16 && (b[0] == 0 && b[1]&0x80 == 0 || b[0] == math.MaxUint8 && b[1]&0x80 != 0) {
		b = b[1:]
	}
	if len(b) > 16 {
		return nil, fmt.Errorf("typed_value DECIMAL of %d bytes does not fit a decimal16", len(b))
	}
	value := append(p.header(17), p.scale)[:18]
	payload := value[2:]
	if len(b) > 0 && b[0]&0x80 != 0 {
		for i := len(b); i < len(payload); i++ {
			payload[i] = math.MaxUint8
		}
	}
	for i, c := range b {
		payload[len(b)-1-i] = c
	}
	return Variant{Value: value}, nil
}

// physicalBytes returns a byte-backed value's bytes, which must number n unless n is negative.
func physicalBytes(val any, n int) ([]byte, error) {
	var b []byte
	switch v := val.(type) {
	case string:
		b = []byte(v)
	case []byte:
		b = v
	default:
		return nil, fmt.Errorf("typed_value %T is not byte-backed", val)
	}
	if n >= 0 && len(b) != n {
		return nil, fmt.Errorf("typed_value of %d bytes is not %d bytes long", len(b), n)
	}
	return b, nil
}

// header starts an encoded primitive with room for a payload of n bytes, which encoders embed as is.
func (p ShreddedPrimitive) header(n int) []byte {
	return append(make([]byte, 0, 1+n), p.primitive<<2|variantBasicTypePrimitive)
}
