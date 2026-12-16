package types

import (
	"reflect"

	"github.com/parquet-tools/parquet/format"
)

func ParquetTypeToGoReflectType(pT *format.Type, rT *format.FieldRepetitionType) reflect.Type {
	if pT == nil {
		return nil
	}

	var t reflect.Type
	switch *pT {
	case format.Type_BOOLEAN:
		t = reflect.TypeFor[bool]()
	case format.Type_INT32:
		t = reflect.TypeFor[int32]()
	case format.Type_INT64:
		t = reflect.TypeFor[int64]()
	case format.Type_FLOAT:
		t = reflect.TypeFor[float32]()
	case format.Type_DOUBLE:
		t = reflect.TypeFor[float64]()
	case format.Type_INT96, format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		t = reflect.TypeFor[[]byte]()
	default:
		return nil
	}
	if rT != nil && *rT == format.FieldRepetitionType_OPTIONAL {
		return reflect.PointerTo(t)
	}
	return t
}
