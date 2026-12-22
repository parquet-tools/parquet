package types

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func shreddedColumn(t format.Type, lt *format.LogicalType) *format.SchemaElement {
	return &format.SchemaElement{Name: "typed_value", Type: &t, LogicalType: lt}
}

func TestNewShreddedPrimitive(t *testing.T) {
	integer := func(width int8, signed bool) *format.LogicalType {
		return &format.LogicalType{INTEGER: &format.IntType{BitWidth: width, IsSigned: signed}}
	}
	decimal := func(precision, scale int32) *format.LogicalType {
		return &format.LogicalType{DECIMAL: &format.DecimalType{Precision: precision, Scale: scale}}
	}
	micros, millis := &format.TimeUnit{MICROS: format.NewMicroSeconds()}, &format.TimeUnit{MILLIS: format.NewMilliSeconds()}
	uuid := shreddedColumn(format.Type_FIXED_LEN_BYTE_ARRAY, &format.LogicalType{UUID: format.NewUUIDType()})
	uuid.TypeLength = common.ToPtr(int32(16))
	shortUUID := shreddedColumn(format.Type_FIXED_LEN_BYTE_ARRAY, &format.LogicalType{UUID: format.NewUUIDType()})
	shortUUID.TypeLength = common.ToPtr(int32(4))
	plainFixed := shreddedColumn(format.Type_FIXED_LEN_BYTE_ARRAY, nil)
	plainFixed.TypeLength = common.ToPtr(int32(4))
	wideDecimal := shreddedColumn(format.Type_FIXED_LEN_BYTE_ARRAY, decimal(38, 2))
	wideDecimal.TypeLength = common.ToPtr(int32(20))
	noDecimalPrecision := shreddedColumn(format.Type_INT32, nil)
	noDecimalPrecision.ConvertedType = common.ToPtr(format.ConvertedType_DECIMAL)
	converted := func(t format.Type, c format.ConvertedType) *format.SchemaElement {
		se := shreddedColumn(t, nil)
		se.ConvertedType, se.Scale, se.Precision = &c, common.ToPtr(int32(2)), common.ToPtr(int32(9))
		return se
	}

	accepted := map[string]struct {
		se   *format.SchemaElement
		want ShreddedPrimitive
	}{
		"boolean":          {se: shreddedColumn(format.Type_BOOLEAN, nil)},
		"int8":             {se: shreddedColumn(format.Type_INT32, integer(8, true)), want: ShreddedPrimitive{primitive: variantPrimitiveInt8}},
		"int16":            {se: shreddedColumn(format.Type_INT32, integer(16, true)), want: ShreddedPrimitive{primitive: variantPrimitiveInt16}},
		"int32":            {se: shreddedColumn(format.Type_INT32, nil)},
		"int32_annotated":  {se: shreddedColumn(format.Type_INT32, integer(32, true))},
		"int64":            {se: shreddedColumn(format.Type_INT64, nil)},
		"int64_annotated":  {se: shreddedColumn(format.Type_INT64, integer(64, true))},
		"float":            {se: shreddedColumn(format.Type_FLOAT, nil)},
		"double":           {se: shreddedColumn(format.Type_DOUBLE, nil)},
		"decimal4":         {se: shreddedColumn(format.Type_INT32, decimal(9, 4)), want: ShreddedPrimitive{primitive: variantPrimitiveDecimal4, scale: 4}},
		"decimal8":         {se: shreddedColumn(format.Type_INT64, decimal(18, 9)), want: ShreddedPrimitive{primitive: variantPrimitiveDecimal8, scale: 9}},
		"decimal16_binary": {se: shreddedColumn(format.Type_BYTE_ARRAY, decimal(38, 9)), want: ShreddedPrimitive{primitive: variantPrimitiveDecimal16, scale: 9}},
		"decimal16_fixed":  {se: shreddedColumn(format.Type_FIXED_LEN_BYTE_ARRAY, decimal(20, 0)), want: ShreddedPrimitive{primitive: variantPrimitiveDecimal16}},
		"decimal16_wide":   {se: wideDecimal, want: ShreddedPrimitive{primitive: variantPrimitiveDecimal16, scale: 2}},
		"decimal8_narrow":  {se: shreddedColumn(format.Type_INT64, decimal(5, 2)), want: ShreddedPrimitive{primitive: variantPrimitiveDecimal8, scale: 2}},
		"date":             {se: shreddedColumn(format.Type_INT32, &format.LogicalType{DATE: format.NewDateType()}), want: ShreddedPrimitive{primitive: variantPrimitiveDate}},
		"time":             {se: shreddedColumn(format.Type_INT64, &format.LogicalType{TIME: &format.TimeType{Unit: micros}}), want: ShreddedPrimitive{primitive: variantPrimitiveTimeNTZ}},
		"timestamptz":      {se: shreddedColumn(format.Type_INT64, &format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: micros}}), want: ShreddedPrimitive{primitive: variantPrimitiveTimestampMicro}},
		"timestampntz":     {se: shreddedColumn(format.Type_INT64, &format.LogicalType{TIMESTAMP: &format.TimestampType{Unit: micros}}), want: ShreddedPrimitive{primitive: variantPrimitiveTimestampNTZMicro}},
		"timestamptz_nanos": {
			se:   shreddedColumn(format.Type_INT64, &format.LogicalType{TIMESTAMP: &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{NANOS: format.NewNanoSeconds()}}}),
			want: ShreddedPrimitive{primitive: variantPrimitiveTimestampNano},
		},
		"timestampntz_nanos": {
			se:   shreddedColumn(format.Type_INT64, &format.LogicalType{TIMESTAMP: &format.TimestampType{Unit: &format.TimeUnit{NANOS: format.NewNanoSeconds()}}}),
			want: ShreddedPrimitive{primitive: variantPrimitiveTimestampNTZNano},
		},
		"binary": {se: shreddedColumn(format.Type_BYTE_ARRAY, nil), want: ShreddedPrimitive{primitive: variantPrimitiveBinary}},
		"string": {se: shreddedColumn(format.Type_BYTE_ARRAY, &format.LogicalType{STRING: format.NewStringType()})},
		"uuid":   {se: uuid, want: ShreddedPrimitive{primitive: variantPrimitiveUUID}},
		// A converted type stands in for a missing logical type.
		"converted_int8":      {se: converted(format.Type_INT32, format.ConvertedType_INT_8), want: ShreddedPrimitive{primitive: variantPrimitiveInt8}},
		"converted_int64":     {se: converted(format.Type_INT64, format.ConvertedType_INT_64)},
		"converted_decimal":   {se: converted(format.Type_INT32, format.ConvertedType_DECIMAL), want: ShreddedPrimitive{primitive: variantPrimitiveDecimal4, scale: 2}},
		"converted_date":      {se: converted(format.Type_INT32, format.ConvertedType_DATE), want: ShreddedPrimitive{primitive: variantPrimitiveDate}},
		"converted_timestamp": {se: converted(format.Type_INT64, format.ConvertedType_TIMESTAMP_MICROS), want: ShreddedPrimitive{primitive: variantPrimitiveTimestampMicro}},
		"converted_utf8":      {se: converted(format.Type_BYTE_ARRAY, format.ConvertedType_UTF8)},
	}
	for name, tc := range accepted {
		t.Run(name, func(t *testing.T) {
			got, err := NewShreddedPrimitive(tc.se)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	refused := map[string]struct {
		se      *format.SchemaElement
		message string
	}{
		"unsigned":            {shreddedColumn(format.Type_INT32, integer(32, false)), "INT32 IntType({BitWidth:32 IsSigned:false})"},
		"int8_on_int64":       {shreddedColumn(format.Type_INT64, integer(8, true)), "INT64 IntType({BitWidth:8 IsSigned:true})"},
		"time_utc":            {shreddedColumn(format.Type_INT64, &format.LogicalType{TIME: &format.TimeType{IsAdjustedToUTC: true, Unit: micros}}), "INT64 TimeType"},
		"timestamp_millis":    {shreddedColumn(format.Type_INT64, &format.LogicalType{TIMESTAMP: &format.TimestampType{Unit: millis}}), "INT64 TimestampType"},
		"json":                {shreddedColumn(format.Type_BYTE_ARRAY, &format.LogicalType{JSON: format.NewJsonType()}), "BYTE_ARRAY JsonType"},
		"decimal_scale":       {shreddedColumn(format.Type_BYTE_ARRAY, decimal(10, 11)), "BYTE_ARRAY DecimalType"},
		"decimal_no_digits":   {shreddedColumn(format.Type_INT32, decimal(0, 0)), "INT32 DecimalType"},
		"decimal16_precision": {shreddedColumn(format.Type_BYTE_ARRAY, decimal(40, 2)), "BYTE_ARRAY DecimalType"},
		"decimal4_precision":  {shreddedColumn(format.Type_INT32, decimal(12, 10)), "INT32 DecimalType"},
		"decimal8_precision":  {shreddedColumn(format.Type_INT64, decimal(25, 20)), "INT64 DecimalType"},
		"converted_decimal_0": {noDecimalPrecision, "INT32 DECIMAL"},
		"time_no_unit":        {shreddedColumn(format.Type_INT64, &format.LogicalType{TIME: &format.TimeType{}}), "INT64 TimeType"},
		"timestamp_no_unit":   {shreddedColumn(format.Type_INT64, &format.LogicalType{TIMESTAMP: &format.TimestampType{}}), "INT64 TimestampType"},
		"no_physical_type":    {&format.SchemaElement{Name: "typed_value"}, "a typed_value without a physical type"},
		"no_element":          {nil, "a typed_value without a physical type"},
		"decimal_on_float":    {shreddedColumn(format.Type_FLOAT, decimal(5, 1)), "FLOAT DecimalType"},
		"annotated_float":     {shreddedColumn(format.Type_FLOAT, &format.LogicalType{FLOAT16: format.NewFloat16Type()}), "FLOAT Float16Type"},
		"int96":               {shreddedColumn(format.Type_INT96, nil), "INT96 is not"},
		"plain_fixed":         {plainFixed, "FIXED_LEN_BYTE_ARRAY(4) is not"},
		"short_uuid":          {shortUUID, "FIXED_LEN_BYTE_ARRAY(4) UUIDType"},
		"converted_unsigned":  {converted(format.Type_INT32, format.ConvertedType_UINT_32), "INT32 UINT_32"},
		"converted_time":      {converted(format.Type_INT64, format.ConvertedType_TIME_MICROS), "INT64 TIME_MICROS"},
		"converted_enum":      {converted(format.Type_BYTE_ARRAY, format.ConvertedType_ENUM), "BYTE_ARRAY ENUM"},
		"converted_on_double": {converted(format.Type_DOUBLE, format.ConvertedType_INT_64), "DOUBLE INT_64"},
	}
	for name, tc := range refused {
		t.Run(name, func(t *testing.T) {
			_, err := NewShreddedPrimitive(tc.se)
			require.ErrorContains(t, err, tc.message)
			require.ErrorContains(t, err, "is not a type a shredded VARIANT can use")
		})
	}
}

func TestShreddedPrimitiveValue(t *testing.T) {
	primitive := func(p, scale uint8) ShreddedPrimitive { return ShreddedPrimitive{primitive: p, scale: scale} }
	tests := map[string]struct {
		p    ShreddedPrimitive
		val  any
		want any
	}{
		"null":        {p: primitive(variantPrimitiveDate, 0)},
		"passthrough": {p: ShreddedPrimitive{}, val: "iceberg", want: "iceberg"},
		"int8":        {p: primitive(variantPrimitiveInt8, 0), val: int32(-128), want: int8(-128)},
		"int16":       {p: primitive(variantPrimitiveInt16, 0), val: int32(32767), want: int16(32767)},
		"binary":      {p: primitive(variantPrimitiveBinary, 0), val: "\x0a\x0b", want: []byte{0x0a, 0x0b}},
		"date":        {p: primitive(variantPrimitiveDate, 0), val: int32(20034), want: Variant{Value: []byte{0x2c, 0x42, 0x4e, 0x00, 0x00}}},
		"decimal4":    {p: primitive(variantPrimitiveDecimal4, 4), val: int32(-123456789), want: Variant{Value: []byte{0x20, 0x04, 0xeb, 0x32, 0xa4, 0xf8}}},
		"decimal8":    {p: primitive(variantPrimitiveDecimal8, 9), val: int64(1), want: Variant{Value: []byte{0x24, 0x09, 1, 0, 0, 0, 0, 0, 0, 0}}},
		"decimal16": {
			p: primitive(variantPrimitiveDecimal16, 2), val: "\x01\x02",
			want: Variant{Value: []byte{0x28, 0x02, 0x02, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		},
		"decimal16_negative": {
			p: primitive(variantPrimitiveDecimal16, 0), val: []byte{0xff, 0x00},
			want: Variant{Value: []byte{0x28, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		},
		"decimal16_empty": {p: primitive(variantPrimitiveDecimal16, 0), val: "", want: Variant{Value: append([]byte{0x28}, make([]byte, 17)...)}},
		// A wider column's sign padding is dropped.
		"decimal16_padded": {
			p: primitive(variantPrimitiveDecimal16, 2), val: string(make([]byte, 19)) + "\x7b",
			want: Variant{Value: append([]byte{0x28, 0x02, 0x7b}, make([]byte, 15)...)},
		},
		"decimal16_padded_negative": {
			p: primitive(variantPrimitiveDecimal16, 0), val: "\xff\xff\xff\x80" + string(make([]byte, 15)),
			want: Variant{Value: append(append([]byte{0x28, 0x00}, make([]byte, 15)...), 0x80)},
		},
		"time":            {p: primitive(variantPrimitiveTimeNTZ, 0), val: int64(1), want: Variant{Value: []byte{0x44, 1, 0, 0, 0, 0, 0, 0, 0}}},
		"timestamp_nanos": {p: primitive(variantPrimitiveTimestampNTZNano, 0), val: int64(-1), want: Variant{Value: []byte{0x4c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}}},
		"uuid": {
			p: primitive(variantPrimitiveUUID, 0), val: "\xf2\x4f\x9b\x64\x81\xfa\x49\xd1\xb7\x4e\x8c\x09\xa6\xe3\x1c\x56",
			want: Variant{Value: []byte{0x50, 0xf2, 0x4f, 0x9b, 0x64, 0x81, 0xfa, 0x49, 0xd1, 0xb7, 0x4e, 0x8c, 0x09, 0xa6, 0xe3, 0x1c, 0x56}},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := tc.p.Value(tc.val)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	failures := map[string]struct {
		p       ShreddedPrimitive
		val     any
		message string
	}{
		"int8_range":        {primitive(variantPrimitiveInt8, 0), int32(128), "128 is not an INT(8)"},
		"int16_range":       {primitive(variantPrimitiveInt16, 0), int32(-32769), "-32769 is not an INT(16)"},
		"int8_type":         {primitive(variantPrimitiveInt8, 0), int64(1), "is not an INT(8)"},
		"date_type":         {primitive(variantPrimitiveDate, 0), int64(1), "int64 is not a DATE"},
		"decimal4_type":     {primitive(variantPrimitiveDecimal4, 0), int64(1), "int64 is not a DECIMAL on INT32"},
		"decimal8_type":     {primitive(variantPrimitiveDecimal8, 0), int32(1), "int32 is not a DECIMAL on INT64"},
		"decimal16_type":    {primitive(variantPrimitiveDecimal16, 0), int32(1), "int32 is not byte-backed"},
		"decimal16_width":   {primitive(variantPrimitiveDecimal16, 0), "\x01" + string(make([]byte, 16)), "DECIMAL of 17 bytes does not fit a decimal16"},
		"decimal16_sign":    {primitive(variantPrimitiveDecimal16, 0), "\x00\x80" + string(make([]byte, 15)), "DECIMAL of 17 bytes does not fit a decimal16"},
		"timestamp_type":    {primitive(variantPrimitiveTimestampMicro, 0), int32(1), "int32 is not a TIME or TIMESTAMP"},
		"uuid_length":       {primitive(variantPrimitiveUUID, 0), "abc", "of 3 bytes is not 16 bytes long"},
		"binary_not_backed": {primitive(variantPrimitiveBinary, 0), true, "bool is not byte-backed"},
	}
	for name, tc := range failures {
		t.Run(name, func(t *testing.T) {
			_, err := tc.p.Value(tc.val)
			require.ErrorContains(t, err, tc.message)
		})
	}
}

// Each converted value decodes as the VARIANT type the spec gives its column.
func TestShreddedPrimitiveDecodes(t *testing.T) {
	date, err := NewShreddedPrimitive(shreddedColumn(format.Type_INT32, &format.LogicalType{DATE: format.NewDateType()}))
	require.NoError(t, err)
	v, err := date.Value(int32(20034))
	require.NoError(t, err)
	encoded, err := EncodeGoValueAsVariantWithMetadata(map[string]any{"d": v}, EncodeVariantMetadata([]string{"d"}))
	require.NoError(t, err)
	decoded, err := ConvertVariantValue(Variant{Metadata: EncodeVariantMetadata([]string{"d"}), Value: encoded})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"d": "2024-11-07"}, decoded)
}
