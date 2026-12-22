package types

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// maxVariantDepth bounds nested objects and arrays, as Jackson's default does for Spark's parse_json;
// the spec sets no limit, but each level costs decoder stack and error wrapping.
const maxVariantDepth = 1000

var (
	errVariantTooDeep = fmt.Errorf("VARIANT nests deeper than %d levels", maxVariantDepth)
	errVariantBudget  = errors.New("variant decode budget exceeded: too many nested values")
)

// variantPathError places err inside nested containers. Each level appends a segment where a wrap
// per level would copy the message, which made a deep error quadratic in depth.
type variantPathError struct {
	segments []string // innermost first
	err      error
}

func (e *variantPathError) Error() string {
	var b strings.Builder
	for i := len(e.segments) - 1; i >= 0; i-- {
		b.WriteString(e.segments[i])
		b.WriteString(": ")
	}
	b.WriteString(e.err.Error())
	return b.String()
}

func (e *variantPathError) Unwrap() error { return e.err }

// atVariantPath adds a container level to err, except to a depth or budget error, which would
// gain the same levels every time.
func atVariantPath(err error, segment string) error {
	if errors.Is(err, errVariantTooDeep) || errors.Is(err, errVariantBudget) {
		return err
	}
	// Only a path error at the top is extended; one under another wrap would lose that wrap's text.
	pe, ok := err.(*variantPathError)
	if !ok {
		pe = &variantPathError{err: err}
	}
	pe.segments = append(pe.segments, segment)
	return pe
}

type variantDecoder struct {
	*variantMetadata
	keepEncodedScalars bool
	depth              int
}

// nested returns the decoder for a container's values, failing past maxVariantDepth.
func (d variantDecoder) nested() (variantDecoder, error) {
	if d.depth >= maxVariantDepth {
		return d, errVariantTooDeep
	}
	d.depth++
	return d, nil
}

// decodeVariantValue decodes a variant value using the provided metadata
func decodeVariantValue(data []byte, meta *variantMetadata) (any, error) {
	return variantDecoder{variantMetadata: meta}.decode(data)
}

func (d variantDecoder) decode(data []byte) (any, error) {
	if len(data) == 0 {
		return nil, nil
	}

	// Budget limits total decode operations to prevent exponential blowup when
	// multiple elements share the same offset (e.g. 227-element arrays of same-offset refs).
	budget := len(data) * 16
	if budget < 1024 {
		budget = 1024
	}
	if budget > 1_000_000 {
		budget = 1_000_000
	}
	consumed, val, err := d.decodeVariantValueAt(data, 0, &budget)
	if err != nil {
		return val, fmt.Errorf("decode variant value: %w", err)
	}
	if consumed != len(data) {
		return val, fmt.Errorf("decode variant value: consumed %d of %d bytes", consumed, len(data))
	}
	return val, nil
}

// decodeVariantValueAt decodes a variant value starting at the given offset
// Returns the full encoded length, including the value metadata byte, and the decoded value.
func (d variantDecoder) decodeVariantValueAt(data []byte, offset int, budget *int) (int, any, error) {
	if *budget <= 0 {
		return 0, nil, errVariantBudget
	}
	*budget--

	if offset >= len(data) {
		return 0, nil, fmt.Errorf("variant value offset out of bounds")
	}

	// value_metadata byte: basic_type (2 bits) | value_header (6 bits)
	valueMetadata := data[offset]
	basicType := valueMetadata & 0x03
	valueHeader := valueMetadata >> 2

	var consumed int

	switch basicType {
	case variantBasicTypePrimitive:
		size, err := primitivePayloadSize(data[offset+1:], valueHeader)
		if err != nil {
			return 0, nil, err
		}
		consumed = 1 + size

	case variantBasicTypeShortString:
		// Short string: value_header contains the length (0-63)
		length := int(valueHeader)
		if offset+1+length > len(data) {
			return 0, nil, fmt.Errorf("short string length exceeds data")
		}
		consumed = 1 + length

	case variantBasicTypeObject, variantBasicTypeArray:
		inner, err := d.nested()
		if err != nil {
			return 0, nil, err
		}
		if basicType == variantBasicTypeObject {
			return inner.decodeObjectValue(data, offset, valueHeader, budget)
		}
		return inner.decodeArrayValue(data, offset, valueHeader, budget)

	default:
		return 0, nil, fmt.Errorf("unknown variant basic type: %d", basicType)
	}
	if d.keepEncodedScalars {
		return consumed, Variant{Value: data[offset : offset+consumed]}, nil
	}
	payload := data[offset+1 : offset+consumed]
	if basicType == variantBasicTypeShortString {
		return consumed, string(payload), nil
	}
	return consumed, renderPrimitive(payload, valueHeader), nil
}

// ConvertVariantValue decodes a Variant, returning a base64 fallback with ErrUnrenderable for invalid data.
func ConvertVariantValue(v Variant) (any, error) {
	// Preserve historical behavior for an empty value: return nil without validating metadata.
	if len(v.Value) == 0 {
		return nil, nil
	}

	// Decode metadata
	meta, err := decodeVariantMetadata(v.Metadata)
	if err != nil {
		return variantFallback(v), errUnrenderableCause("VARIANT", fmt.Errorf("decode metadata: %w", err))
	}

	// Decode value
	val, err := decodeVariantValue(v.Value, meta)
	if err != nil {
		return variantFallback(v), errUnrenderableCause("VARIANT", fmt.Errorf("decode value: %w", err))
	}

	return val, nil
}

// DecodeVariantScalars decodes v's objects and arrays but leaves each scalar as its encoded Variant, so its type stays visible.
func DecodeVariantScalars(v Variant) (any, error) {
	meta, err := decodeVariantMetadata(v.Metadata)
	if err != nil {
		return nil, fmt.Errorf("decode metadata: %w", err)
	}
	return variantDecoder{variantMetadata: meta, keepEncodedScalars: true}.decode(v.Value)
}

func variantFallback(v Variant) map[string]any {
	return map[string]any{
		"metadata": base64.StdEncoding.EncodeToString(v.Metadata),
		"value":    base64.StdEncoding.EncodeToString(v.Value),
	}
}
