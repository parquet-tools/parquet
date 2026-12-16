package schema

import (
	"github.com/parquet-tools/parquet/format"
)

// GetLogicalTypeFromTag returns the LogicalType from a Tag.
// This is used when creating GROUP elements that need LogicalType annotation (e.g., VARIANT).
func GetLogicalTypeFromTag(info *Tag) (*format.LogicalType, error) {
	if len(info.logicalTypeFields) > 0 {
		return newLogicalTypeFromFieldsMap(info.logicalTypeFields)
	}
	return nil, nil
}

var logicalIntToConvertedTypeMap = map[struct {
	bitWidth int8
	isSigned bool
}]format.ConvertedType{
	{8, true}:   format.ConvertedType_INT_8,
	{8, false}:  format.ConvertedType_UINT_8,
	{16, true}:  format.ConvertedType_INT_16,
	{16, false}: format.ConvertedType_UINT_16,
	{32, true}:  format.ConvertedType_INT_32,
	{32, false}: format.ConvertedType_UINT_32,
	{64, true}:  format.ConvertedType_INT_64,
	{64, false}: format.ConvertedType_UINT_64,
}

// convertedTypeFromLogicalType returns the corresponding ConvertedType for a LogicalType.
// This is used for backward compatibility with older Parquet readers.
// Note: newer logical types like VARIANT, GEOMETRY, UUID, FLOAT16 do not have corresponding ConvertedTypes.
func convertedTypeFromLogicalType(lt *format.LogicalType) *format.ConvertedType {
	if lt == nil {
		return nil
	}

	var ct format.ConvertedType
	switch {
	case lt.STRING != nil:
		ct = format.ConvertedType_UTF8
	case lt.MAP != nil:
		ct = format.ConvertedType_MAP
	case lt.LIST != nil:
		ct = format.ConvertedType_LIST
	case lt.ENUM != nil:
		ct = format.ConvertedType_ENUM
	case lt.DECIMAL != nil:
		ct = format.ConvertedType_DECIMAL
	case lt.DATE != nil:
		ct = format.ConvertedType_DATE
	// The spec requires these legacy annotations on local times and timestamps too, despite their UTC meaning.
	case lt.TIME != nil:
		if lt.TIME.Unit == nil {
			return nil
		}
		if lt.TIME.Unit.MILLIS != nil {
			ct = format.ConvertedType_TIME_MILLIS
		} else if lt.TIME.Unit.MICROS != nil {
			ct = format.ConvertedType_TIME_MICROS
		} else {
			// NANOS has no corresponding ConvertedType
			return nil
		}
	case lt.TIMESTAMP != nil:
		if lt.TIMESTAMP.Unit == nil {
			return nil
		}
		if lt.TIMESTAMP.Unit.MILLIS != nil {
			ct = format.ConvertedType_TIMESTAMP_MILLIS
		} else if lt.TIMESTAMP.Unit.MICROS != nil {
			ct = format.ConvertedType_TIMESTAMP_MICROS
		} else {
			// NANOS has no corresponding ConvertedType
			return nil
		}
	case lt.INTEGER != nil:
		key := struct {
			bitWidth int8
			isSigned bool
		}{lt.INTEGER.BitWidth, lt.INTEGER.IsSigned}
		if val, ok := logicalIntToConvertedTypeMap[key]; ok {
			ct = val
		} else {
			return nil
		}
	case lt.JSON != nil:
		ct = format.ConvertedType_JSON
	case lt.BSON != nil:
		ct = format.ConvertedType_BSON
	default:
		return nil
	}

	return &ct
}

// legacyTimeIsUTC reports whether a legacy converted time or timestamp is UTC-adjusted, as the spec defines them unless the tag says otherwise.
func legacyTimeIsUTC(info *Tag) bool {
	return !info.isAdjustedToUTCSet || info.isAdjustedToUTC
}

func newLogicalTypeFromConvertedType(schemaElement *format.SchemaElement, info *Tag) *format.LogicalType {
	if schemaElement.ConvertedType == nil {
		return nil
	}

	logicalType := format.NewLogicalType()
	if attr, ok := intAttrMap[*schemaElement.ConvertedType]; ok {
		logicalType.INTEGER = format.NewIntType()
		logicalType.INTEGER.BitWidth = attr.bitWidth
		logicalType.INTEGER.IsSigned = attr.isSigned
		return logicalType
	}

	switch *schemaElement.ConvertedType {
	case format.ConvertedType_DECIMAL:
		logicalType.DECIMAL = format.NewDecimalType()
		logicalType.DECIMAL.Precision = info.Precision
		logicalType.DECIMAL.Scale = info.Scale
	case format.ConvertedType_DATE:
		logicalType.DATE = format.NewDateType()
	case format.ConvertedType_TIME_MICROS, format.ConvertedType_TIME_MILLIS:
		logicalType.TIME = format.NewTimeType()
		logicalType.TIME.IsAdjustedToUTC = legacyTimeIsUTC(info)
		logicalType.TIME.Unit, _ = newTimeUnitFromString(schemaElement.ConvertedType.String()[5:])
	case format.ConvertedType_TIMESTAMP_MICROS, format.ConvertedType_TIMESTAMP_MILLIS:
		logicalType.TIMESTAMP = format.NewTimestampType()
		logicalType.TIMESTAMP.IsAdjustedToUTC = legacyTimeIsUTC(info)
		logicalType.TIMESTAMP.Unit, _ = newTimeUnitFromString(schemaElement.ConvertedType.String()[10:])
	case format.ConvertedType_BSON:
		logicalType.BSON = format.NewBsonType()
	case format.ConvertedType_ENUM:
		logicalType.ENUM = format.NewEnumType()
	case format.ConvertedType_JSON:
		logicalType.JSON = format.NewJsonType()
	case format.ConvertedType_LIST:
		logicalType.LIST = format.NewListType()
	case format.ConvertedType_MAP:
		logicalType.MAP = format.NewMapType()
	case format.ConvertedType_UTF8:
		logicalType.STRING = format.NewStringType()
	default:
		return nil
	}

	return logicalType
}

func syncConvertedType(elem *format.SchemaElement) {
	if lt := elem.LogicalType; lt != nil {
		elem.ConvertedType = convertedTypeFromLogicalType(lt)
		if d := lt.DECIMAL; d != nil {
			elem.Scale = &d.Scale
			elem.Precision = &d.Precision
		}
	}
}

// PrepareForWrite pairs annotations on a private copy of a caller-supplied schema.
func (sh *SchemaHandler) PrepareForWrite() {
	elements := make([]*format.SchemaElement, len(sh.SchemaElements))
	for i, original := range sh.SchemaElements {
		elem := *original
		if elem.LogicalType == nil {
			info := Tag{}
			info.Precision, info.Scale = elem.GetPrecision(), elem.GetScale()
			elem.LogicalType = newLogicalTypeFromConvertedType(&elem, &info)
		} else {
			syncConvertedType(&elem)
		}
		elements[i] = &elem
	}
	sh.SchemaElements = elements
}
