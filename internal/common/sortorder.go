package common

import "github.com/parquet-tools/parquet/format"

// IsSignedSortOrder reports whether a column's sort order is SIGNED, gating the
// deprecated signed Statistics.Min/Max fields (PARQUET-251). It follows the
// parquet-mr/Arrow classification and FindFuncTable's type precedence.
func IsSignedSortOrder(pT *format.Type, cT *format.ConvertedType, logT *format.LogicalType) bool {
	if logT != nil {
		switch {
		case logT.STRING != nil, logT.ENUM != nil, logT.JSON != nil,
			logT.BSON != nil, logT.UUID != nil:
			return false // unsigned
		case logT.INTEGER != nil:
			return logT.INTEGER.IsSigned
		case logT.DECIMAL != nil, logT.DATE != nil, logT.TIME != nil,
			logT.TIMESTAMP != nil, logT.FLOAT16 != nil:
			// FLOAT16 has a numeric total order like FLOAT/DOUBLE.
			return true // signed
		case logT.UNKNOWN != nil, logT.VARIANT != nil,
			logT.GEOMETRY != nil, logT.GEOGRAPHY != nil:
			return false // unknown order
		}
	} else if cT != nil {
		switch *cT {
		case format.ConvertedType_UTF8, format.ConvertedType_ENUM,
			format.ConvertedType_JSON, format.ConvertedType_BSON,
			format.ConvertedType_INTERVAL,
			format.ConvertedType_UINT_8, format.ConvertedType_UINT_16,
			format.ConvertedType_UINT_32, format.ConvertedType_UINT_64:
			return false // unsigned
		case format.ConvertedType_INT_8, format.ConvertedType_INT_16,
			format.ConvertedType_INT_32, format.ConvertedType_INT_64,
			format.ConvertedType_DECIMAL, format.ConvertedType_DATE,
			format.ConvertedType_TIME_MILLIS, format.ConvertedType_TIME_MICROS,
			format.ConvertedType_TIMESTAMP_MILLIS, format.ConvertedType_TIMESTAMP_MICROS:
			return true // signed
		}
	}

	if pT != nil {
		switch *pT {
		case format.Type_BOOLEAN, format.Type_INT32, format.Type_INT64,
			format.Type_FLOAT, format.Type_DOUBLE:
			// BOOLEAN follows parquet-mr's defaultSortOrder (SIGNED); harmless
			// as its single 0x00/0x01 byte orders identically either way.
			return true // signed
		case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY,
			format.Type_INT96:
			return false // unsigned (BYTE_ARRAY/FIXED) or unknown (INT96)
		}
	}

	return false
}
