package types

import (
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"unicode/utf8"

	"github.com/parquet-tools/parquet/format"
)

// ErrInvalidSchemaElement reports missing or invalid schema information needed for conversion.
var ErrInvalidSchemaElement = errors.New("invalid schema element")

// errNoSchemaElement reports a value handed over with no schema element to render against.
func errNoSchemaElement() error {
	return fmt.Errorf("%w: cannot render a value without a schema element", ErrInvalidSchemaElement)
}

// errNoPhysicalType reports a schema element with no physical type to convert through.
func errNoPhysicalType(s string) error {
	return fmt.Errorf("%w: cannot convert %q without a physical type", ErrInvalidSchemaElement, s)
}

// ErrUnrenderable reports a value its column cannot render, such as unparsable BSON or WKB, a
// wrong width or an out-of-range integer, as opposed to a bad mode or schema element.
var ErrUnrenderable = errors.New("value cannot be rendered")

// errUnrenderable wraps ErrUnrenderable with what the column could not render. Every
// rendering failure reads TYPE: value cannot be rendered: reason.
func errUnrenderable(typeName, format string, args ...any) error {
	return fmt.Errorf("%s: %w: %s", typeName, ErrUnrenderable, fmt.Sprintf(format, args...))
}

// errUnrenderableCause is errUnrenderable for a reason another package produced, keeping
// that error reachable by errors.Is and errors.As.
func errUnrenderableCause(typeName string, cause error) error {
	return fmt.Errorf("%s: %w: %w", typeName, ErrUnrenderable, cause)
}

// errNoGeoJSON reports bytes the GeoJSON conversion cannot render.
func errNoGeoJSON(typeName string) error {
	return errUnrenderable(typeName, "no GeoJSON form: bytes are not WKB this parser reads, or carry a measure or a NaN or infinite ordinate")
}

// The convert*Value functions return ConvertToJSONType's substitution and the reason for it;
// ConvertToJSONType drops the error, and ConvertValue returns both.

// valueBytes reads the bytes a byte-backed column carries, in either form the reader emits.
func valueBytes(val any) ([]byte, bool) {
	switch v := val.(type) {
	case []byte:
		return v, true
	case string:
		return []byte(v), true
	}
	// A type defined from either holds the same bytes as the one it is defined from.
	rv := reflect.ValueOf(val)
	switch {
	case !rv.IsValid():
	case rv.Kind() == reflect.String:
		return []byte(rv.String()), true
	case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
		return rv.Bytes(), true
	}
	return nil, false
}

// valueInt32 reads an INT32 value, including one held in a type defined from int32.
func valueInt32(val any) (int32, bool) {
	v, ok := val.(int32)
	if !ok {
		v, ok = namedInteger[int32](val)
	}
	return v, ok
}

// valueInt64 reads an INT64 value, including one held in a type defined from int64.
func valueInt64(val any) (int64, bool) {
	v, ok := val.(int64)
	if !ok {
		v, ok = namedInteger[int64](val)
	}
	return v, ok
}

// namedInteger reads a value whose type is defined from T, kept out of line so its callers inline.
//
//go:noinline
func namedInteger[T int32 | int64](val any) (T, bool) {
	if rv := reflect.ValueOf(val); rv.Kind() == reflect.TypeFor[T]().Kind() {
		return T(rv.Int()), true
	}
	return 0, false
}

// fixedLenByteArrayWidthError reports a FIXED_LEN_BYTE_ARRAY value that is not as wide as its column.
func fixedLenByteArrayWidthError(val any, pT *format.Type, length int) error {
	if pT == nil || *pT != format.Type_FIXED_LEN_BYTE_ARRAY || length <= 0 {
		return nil
	}
	if b, ok := valueBytes(val); ok && len(b) != length {
		return errUnrenderable(pT.String(), "is %d bytes, must be %d", len(b), length)
	}
	return nil
}

// IsTextColumn reports whether a physical byte array carries a supported text annotation.
func IsTextColumn(pt *format.Type, ct *format.ConvertedType, lt *format.LogicalType) bool {
	return pt != nil && *pt == format.Type_BYTE_ARRAY && IsTextAnnotated(ct, lt)
}

// IsTextAnnotated reports whether the effective annotation denotes text.
func IsTextAnnotated(cT *format.ConvertedType, lT *format.LogicalType) bool {
	if lT != nil {
		return lT.IsSetSTRING() || lT.IsSetENUM() || lT.IsSetJSON()
	}
	if cT == nil {
		return false
	}
	switch *cT {
	case format.ConvertedType_UTF8, format.ConvertedType_ENUM, format.ConvertedType_JSON:
		return true
	}
	return false
}

// textValueString renders a text column's bytes as the text they are.
func textValueString(val any) any {
	// Bytes render as base64 through a JSON encoder, which raw mode would store verbatim and
	// interpreted mode would make depend on the Go type the value arrived in.
	switch v := val.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	}
	// A named type defined from either one is the same text; validateTextUTF8 reads them
	// the same way.
	rv := reflect.ValueOf(val)
	switch {
	case rv.Kind() == reflect.String:
		return rv.String()
	case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
		return string(rv.Bytes())
	}
	return val
}

// rawRenderValue renders the stored physical value for raw mode, base64 for a byte-backed
// column; rawStrToParquetType reads it back. The caller handles nil.
func rawRenderValue(val any, pT format.Type, cT *format.ConvertedType, lT *format.LogicalType, length int) (any, error) {
	if IsTextAnnotated(cT, lT) {
		return textValueString(val), nil
	}
	switch pT {
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_INT96:
		b, ok := valueBytes(val)
		if !ok {
			return val, errUnrenderable(pT.String(), "value is %T, not bytes", val)
		}
		// Check a width the format or schema fixes, as the interpreted path does for UUID, FLOAT16
		// and INTERVAL; the error still comes with the base64, so callers see one shape.
		encoded := base64.StdEncoding.EncodeToString(b)
		switch {
		case pT == format.Type_INT96 && len(b) != int96ByteLength:
			return encoded, errUnrenderable("INT96", "is %d bytes, must be %d", len(b), int96ByteLength)
		case pT == format.Type_FIXED_LEN_BYTE_ARRAY && length > 0 && len(b) != length:
			return encoded, errUnrenderable(pT.String(), "is %d bytes, must be %d", len(b), length)
		}
		return encoded, nil
	default:
		// The raw scan rejects a value outside the annotation's narrower range, so report
		// it rather than render a value the caller could not write back.
		if it := narrowIntegerType(cT, lT); it != nil {
			if reason := narrowIntegerReason(val, it); reason != "" {
				return val, errUnrenderable(integerLabel(it), "%s", reason)
			}
		}
		return val, nil
	}
}

// ValidateTextValues checks non-null values in a decoded text column.
func ValidateTextValues(se *format.SchemaElement, values []any) error {
	if se == nil || !IsTextColumn(se.Type, se.ConvertedType, se.LogicalType) {
		return nil
	}
	for _, v := range values {
		if v == nil {
			continue
		}
		if err := validateTextUTF8(v); err != nil {
			return fmt.Errorf("column [%s]: %w", se.Name, err)
		}
	}
	return nil
}

// validateTextUTF8 checks a non-null text value.
func validateTextUTF8(val any) error {
	var valid bool
	switch v := val.(type) {
	case string:
		valid = utf8.ValidString(v)
	case []byte:
		valid = utf8.Valid(v)
	default:
		rv := reflect.ValueOf(val)
		switch {
		case rv.Kind() == reflect.String:
			valid = utf8.ValidString(rv.String())
		case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
			valid = utf8.Valid(rv.Bytes())
		default:
			return errUnrenderable("text", "value is %T, not a string or bytes", val)
		}
	}
	if !valid {
		b := textValueBytes(val)
		offset := firstInvalidUTF8(b)
		const maxInvalidUTF8Context = 8
		end := min(offset+maxInvalidUTF8Context, len(b))
		return errUnrenderable("text", "invalid UTF-8 at byte %d near %x", offset, b[offset:end])
	}
	return nil
}

// textValueBytes returns bytes from a value validateTextUTF8 has established is text.
func textValueBytes(val any) []byte {
	switch v := val.(type) {
	case string:
		return []byte(v)
	case []byte:
		return v
	}
	rv := reflect.ValueOf(val)
	if rv.Kind() == reflect.String {
		return []byte(rv.String())
	}
	return rv.Bytes()
}

// firstInvalidUTF8 returns the byte offset at which UTF-8 decoding first fails.
func firstInvalidUTF8(b []byte) int {
	for offset := 0; offset < len(b); {
		_, size := utf8.DecodeRune(b[offset:])
		if size == 1 && b[offset] >= utf8.RuneSelf {
			return offset
		}
		offset += size
	}
	return len(b)
}
