package types

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
)

func convertToBool(src any) (any, error) {
	rv := reflect.ValueOf(src)
	if !rv.IsValid() || rv.Kind() != reflect.Bool {
		return nil, fmt.Errorf("convert %T to bool", src)
	}
	return rv.Bool(), nil
}

func convertToFloat32(src any) (any, error) {
	rv := reflect.ValueOf(src)
	if !rv.IsValid() || (rv.Kind() != reflect.Float32 && rv.Kind() != reflect.Float64) {
		return nil, fmt.Errorf("convert %T to float32", src)
	}
	return float32(rv.Float()), nil
}

func convertToFloat64(src any) (any, error) {
	rv := reflect.ValueOf(src)
	if !rv.IsValid() || (rv.Kind() != reflect.Float32 && rv.Kind() != reflect.Float64) {
		return nil, fmt.Errorf("convert %T to float64", src)
	}
	return rv.Float(), nil
}

func convertToString(src any) (any, error) {
	if b, ok := src.([]byte); ok {
		return string(b), nil
	}
	// A type defined from string or []byte holds the same bytes as the one it is defined from.
	rv := reflect.ValueOf(src)
	switch {
	case !rv.IsValid():
	case rv.Kind() == reflect.String:
		return rv.String(), nil
	case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
		return string(rv.Bytes()), nil
	}
	return nil, fmt.Errorf("convert %T to string", src)
}

// WriterValue keeps the encoder's immutable, comparable representation for dictionary lookup.
func WriterValue(src any, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType) (any, error) {
	if src != nil && pT != nil {
		switch *pT {
		case format.Type_INT96, format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
			return convertToString(src)
		}
	}
	return InterfaceToParquetTypeWithLogical(src, pT, cT, lT)
}

// InterfaceToParquetType converts a Go value to its column's physical type, taking an unsigned integer as the bit pattern it fits.
func InterfaceToParquetType(src any, pT *format.Type) (any, error) {
	return interfaceToParquetType(src, pT, nil, nil, false)
}

// InterfaceToParquetTypeWithLogical is InterfaceToParquetType checking an integer against the range its annotated column holds.
func InterfaceToParquetTypeWithLogical(src any, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType) (any, error) {
	return interfaceToParquetType(src, pT, cT, lT, true)
}

// interfaceToParquetType converts a Go value, checking an integer against the annotation when annotated says there is one to check.
func interfaceToParquetType(src any, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType, annotated bool) (any, error) {
	if src == nil || pT == nil {
		return src, nil
	}

	switch *pT {
	case format.Type_BOOLEAN:
		return convertToBool(src)
	case format.Type_INT32, format.Type_INT64:
		return physicalInteger(src, *pT, cT, lT, annotated)
	case format.Type_FLOAT:
		return convertToFloat32(src)
	case format.Type_DOUBLE:
		return convertToFloat64(src)
	case format.Type_INT96, format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		if IsTextColumn(pT, cT, lT) {
			return convertToString(src)
		}
		rv := reflect.ValueOf(src)
		switch {
		case rv.Kind() == reflect.String:
			return []byte(rv.String()), nil
		case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
			return append([]byte{}, rv.Bytes()...), nil
		}
		return nil, fmt.Errorf("convert %T to bytes", src)
	default:
		return src, nil
	}
}
