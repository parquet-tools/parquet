package common

import (
	"fmt"

	"github.com/parquet-tools/parquet/format"
)

// FuncTable compares values and measures their unencoded size in bytes.
type FuncTable interface {
	LessThan(a, b any) bool
	// MinMaxSize updates the bounds with val and returns its size in bytes.
	MinMaxSize(minVal, maxVal, val any) (any, any, int64)
}

var parquetTypeFuncTable = map[format.Type]FuncTable{
	format.Type_BOOLEAN:              boolFuncTable{},
	format.Type_INT32:                int32FuncTable{},
	format.Type_INT64:                int64FuncTable{},
	format.Type_INT96:                int96FuncTable{},
	format.Type_FLOAT:                float32FuncTable{},
	format.Type_DOUBLE:               float64FuncTable{},
	format.Type_BYTE_ARRAY:           stringFuncTable{},
	format.Type_FIXED_LEN_BYTE_ARRAY: stringFuncTable{},
}

var convertedTypeFuncTable = map[format.ConvertedType]FuncTable{
	format.ConvertedType_UTF8:             stringFuncTable{},
	format.ConvertedType_BSON:             stringFuncTable{},
	format.ConvertedType_JSON:             stringFuncTable{},
	format.ConvertedType_ENUM:             stringFuncTable{},
	format.ConvertedType_INT_8:            int32FuncTable{},
	format.ConvertedType_INT_16:           int32FuncTable{},
	format.ConvertedType_INT_32:           int32FuncTable{},
	format.ConvertedType_INT_64:           int64FuncTable{},
	format.ConvertedType_UINT_8:           uint32FuncTable{},
	format.ConvertedType_UINT_16:          uint32FuncTable{},
	format.ConvertedType_UINT_32:          uint32FuncTable{},
	format.ConvertedType_UINT_64:          uint64FuncTable{},
	format.ConvertedType_INTERVAL:         intervalFuncTable{},
	format.ConvertedType_DATE:             int32FuncTable{},
	format.ConvertedType_TIME_MICROS:      int64FuncTable{},
	format.ConvertedType_TIME_MILLIS:      int32FuncTable{},
	format.ConvertedType_TIMESTAMP_MICROS: int64FuncTable{},
	format.ConvertedType_TIMESTAMP_MILLIS: int64FuncTable{},
}

func findFuncTableByConvertedType(pT *format.Type, cT *format.ConvertedType) (FuncTable, bool) {
	if cT == nil {
		return nil, false
	}
	if table, ok := convertedTypeFuncTable[*cT]; ok {
		return table, true
	} else if *cT == format.ConvertedType_DECIMAL && pT != nil {
		switch *pT {
		case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
			return decimalStringFuncTable{}, true
		case format.Type_INT32:
			return int32FuncTable{}, true
		case format.Type_INT64:
			return int64FuncTable{}, true
		}
	}
	return nil, false
}

func findFuncTableByLogicalType(pT *format.Type, logT *format.LogicalType) (FuncTable, bool) {
	if logT == nil {
		return nil, false
	}
	if logT.UNKNOWN != nil {
		return nil, false
	}
	if logT.TIME != nil || logT.TIMESTAMP != nil {
		table, err := FindFuncTable(pT, nil, nil)
		if err != nil {
			return nil, false
		}
		return table, true
	} else if logT.DATE != nil {
		return int32FuncTable{}, true
	} else if logT.INTEGER != nil {
		if logT.INTEGER.IsSigned {
			table, err := FindFuncTable(pT, nil, nil)
			if err != nil {
				return nil, false
			}
			return table, true
		} else if pT != nil {
			switch *pT {
			case format.Type_INT32:
				return uint32FuncTable{}, true
			case format.Type_INT64:
				return uint64FuncTable{}, true
			}
		}
	} else if logT.DECIMAL != nil && pT != nil {
		switch *pT {
		case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
			return decimalStringFuncTable{}, true
		case format.Type_INT32:
			return int32FuncTable{}, true
		case format.Type_INT64:
			return int64FuncTable{}, true
		}
	} else if logT.BSON != nil || logT.JSON != nil || logT.STRING != nil || logT.UUID != nil {
		return stringFuncTable{}, true
	} else if logT.FLOAT16 != nil {
		// FLOAT16 stored in FIXED[2]; use numeric ordering
		return float16FuncTable{}, true
	} else if logT.VARIANT != nil || logT.GEOMETRY != nil || logT.GEOGRAPHY != nil {
		// Treat as binary for sizing/min/max
		return stringFuncTable{}, true
	}
	return nil, false
}

func FindFuncTable(pT *format.Type, cT *format.ConvertedType, logT *format.LogicalType) (FuncTable, error) {
	if pT == nil && cT == nil && logT == nil {
		return nil, fmt.Errorf("all types are nil")
	}

	if cT == nil && logT == nil {
		if table, ok := parquetTypeFuncTable[*pT]; ok {
			return table, nil
		}
	}

	if table, ok := findFuncTableByConvertedType(pT, cT); ok {
		return table, nil
	}

	if table, ok := findFuncTableByLogicalType(pT, logT); ok {
		return table, nil
	}

	// If logT has UNKNOWN set, fall back to physical type
	if logT != nil && logT.UNKNOWN != nil && pT != nil {
		if table, ok := parquetTypeFuncTable[*pT]; ok {
			return table, nil
		}
	}

	return nil, fmt.Errorf("find func table for given types: %v, %v, %v", pT, cT, logT)
}
