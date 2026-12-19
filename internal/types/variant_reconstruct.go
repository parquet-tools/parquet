package types

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/internal/cycle"
)

func collectKeys(g *cycle.Guard, v any, keys map[string]struct{}) error {
	switch value := v.(type) {
	case Variant:
		if !value.isContainer() {
			return nil
		}
		if len(value.Metadata) == 0 {
			// A container that decodes with an empty dictionary has no field IDs to remap.
			decoder := variantDecoder{variantMetadata: &variantMetadata{}, keepEncodedScalars: true}
			if _, err := decoder.decode(value.Value); err != nil {
				return fmt.Errorf("decode embedded variant without metadata: %w", err)
			}
			return nil
		}
		meta, err := decodeVariantMetadata(value.Metadata)
		if err != nil {
			return fmt.Errorf("decode embedded variant metadata: %w", err)
		}
		for _, name := range meta.dictionary {
			keys[name] = struct{}{}
		}
	case map[string]any:
		return collectObjectKeys(g, value, keys)
	case []any:
		return collectArrayKeys(g, value, keys)
	default:
		val := reflect.ValueOf(v)
		switch val.Kind() {
		case reflect.Pointer:
			if !val.IsNil() {
				if err := g.Enter(val); err != nil {
					return err
				}
				defer g.Leave(val)
				return collectKeys(g, val.Elem().Interface(), keys)
			}
		case reflect.Struct:
			return collectStructKeys(g, val, keys)
		}
	}
	return nil
}

func collectObjectKeys(g *cycle.Guard, obj map[string]any, keys map[string]struct{}) error {
	if err := g.Enter(reflect.ValueOf(obj)); err != nil {
		return err
	}
	defer g.Leave(reflect.ValueOf(obj))
	for name, child := range obj {
		keys[name] = struct{}{}
		if err := collectKeys(g, child, keys); err != nil {
			return wrapUnlessCycle(err, "object field %q", name)
		}
	}
	return nil
}

func collectArrayKeys(g *cycle.Guard, arr []any, keys map[string]struct{}) error {
	if err := g.Enter(reflect.ValueOf(arr)); err != nil {
		return err
	}
	defer g.Leave(reflect.ValueOf(arr))
	for i, child := range arr {
		if err := collectKeys(g, child, keys); err != nil {
			return wrapUnlessCycle(err, "array element %d", i)
		}
	}
	return nil
}

func collectStructKeys(g *cycle.Guard, val reflect.Value, keys map[string]struct{}) error {
	t := val.Type()
	for i := range val.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		keys[field.Name] = struct{}{}
		if err := collectKeys(g, val.Field(i).Interface(), keys); err != nil {
			return wrapUnlessCycle(err, "struct field %q", field.Name)
		}
	}
	return nil
}

// MergeVariantWithTypedValue merges a shredded variant's value and typed_value per the spec: a
// null side yields the other, and two non-null sides merge as a partially shredded object.
func MergeVariantWithTypedValue(value []byte, typedValue any, metadata []byte) ([]byte, error) {
	valueIsNull := len(value) == 0
	typedValueIsNull := typedValue == nil

	// Case 1: Both null -> null variant
	if valueIsNull && typedValueIsNull {
		return EncodeVariantNull(), nil
	}

	// Case 2: Only value is present -> return value as-is
	if !valueIsNull && typedValueIsNull {
		return value, nil
	}

	// Case 3: Only typed_value is present -> encode typed_value
	if valueIsNull && !typedValueIsNull {
		return EncodeGoValueAsVariantWithMetadata(typedValue, metadata)
	}

	// Both present: decode the base object from value, merge in typed_value's fields, re-encode.
	meta, err := decodeVariantMetadata(metadata)
	if err != nil {
		return nil, fmt.Errorf("decode metadata for merge: %w", err)
	}

	// Decode the value blob
	baseValue, err := decodeVariantValue(value, meta)
	if err != nil {
		return nil, fmt.Errorf("decode value for merge: %w", err)
	}

	// If base is an object and typed is an object, merge them
	baseObj, baseIsObj := baseValue.(map[string]any)
	typedObj, typedIsObj := typedValue.(map[string]any)

	if typedIsObj {
		if !baseIsObj {
			baseObj = make(map[string]any)
		}
		// Merge: typed_value fields override base fields
		for k, v := range typedObj {
			baseObj[k] = v
		}
		return EncodeGoValueAsVariantWithMetadata(baseObj, metadata)
	}

	// If types don't match for merge, prefer typed_value as it's the "extracted" value
	return EncodeGoValueAsVariantWithMetadata(typedValue, metadata)
}

// ReconstructVariant rebuilds a shredded Variant from its metadata, value and typed_value,
// either of the last two possibly nil; it is the entry point for reading shredded variants.
func ReconstructVariant(metadata, value []byte, typedValue any) (Variant, error) {
	mergedValue, err := MergeVariantWithTypedValue(value, typedValue, metadata)
	if err != nil {
		return Variant{}, fmt.Errorf("reconstruct variant: %w", err)
	}

	return Variant{
		Metadata: metadata,
		Value:    mergedValue,
	}, nil
}
