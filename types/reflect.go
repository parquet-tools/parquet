package types

import (
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func ParquetTypeToGoReflectType(pT *format.Type, rT *format.FieldRepetitionType) reflect.Type {
	if pT == nil {
		return nil
	}

	if rT == nil || *rT != format.FieldRepetitionType_OPTIONAL {
		switch *pT {
		case format.Type_BOOLEAN:
			return reflect.TypeOf(true)
		case format.Type_INT32:
			return reflect.TypeOf(int32(0))
		case format.Type_INT64:
			return reflect.TypeOf(int64(0))
		case format.Type_INT96:
			return reflect.TypeOf("")
		case format.Type_FLOAT:
			return reflect.TypeOf(float32(0))
		case format.Type_DOUBLE:
			return reflect.TypeOf(float64(0))
		case format.Type_BYTE_ARRAY:
			return reflect.TypeOf("")
		case format.Type_FIXED_LEN_BYTE_ARRAY:
			return reflect.TypeOf("")
		default:
			return nil
		}
	}

	switch *pT {
	case format.Type_BOOLEAN:
		return reflect.TypeOf(common.ToPtr(true))
	case format.Type_INT32:
		return reflect.TypeOf(common.ToPtr(int32(0)))
	case format.Type_INT64:
		return reflect.TypeOf(common.ToPtr(int64(0)))
	case format.Type_INT96:
		return reflect.TypeOf(common.ToPtr(""))
	case format.Type_FLOAT:
		return reflect.TypeOf(common.ToPtr(float32(0)))
	case format.Type_DOUBLE:
		return reflect.TypeOf(common.ToPtr(float64(0)))
	case format.Type_BYTE_ARRAY:
		return reflect.TypeOf(common.ToPtr(""))
	case format.Type_FIXED_LEN_BYTE_ARRAY:
		return reflect.TypeOf(common.ToPtr(""))
	default:
		return nil
	}
}
