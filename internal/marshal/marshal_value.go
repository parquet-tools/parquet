package marshal

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

func unknownColumnError(sh *schema.SchemaHandler, idx int32) error {
	return fmt.Errorf("UNKNOWN column %s must have nil value, got non-nil", schema.Display(sh, idx))
}

// handleUnknown enforces that UNKNOWN logical type columns always receive nil values.
func handleUnknown(node *jsonNode, se *format.SchemaElement, res []*layout.Table, sh *schema.SchemaHandler) (bool, error) {
	if se.LogicalType == nil || se.LogicalType.UNKNOWN == nil {
		return false, nil
	}
	// JSON values arrive unwrapped from their interfaces, so a null is an invalid value.
	if node.Val.IsValid() {
		return false, errors.New("UNKNOWN column must have nil value, got non-nil")
	}
	table := res[schema.LeafOrdinal(sh, node.Index)]
	table.Values = append(table.Values, nil)
	table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
	table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	return true, nil
}

// handleVariant writes a JSON value to a VARIANT column's metadata and value.
func handleVariant(node *jsonNode, element *format.SchemaElement, res []*layout.Table, schemaHandler *schema.SchemaHandler) (bool, error) {
	if element.LogicalType == nil || element.LogicalType.VARIANT == nil {
		return false, nil
	}

	childDL, _ := schema.MaxLevels(schemaHandler, node.Index)
	if element.GetRepetitionType() == format.FieldRepetitionType_REPEATED && node.DL < childDL && node.Val.Kind() == reflect.Slice {
		// processJSONNode stacks the elements as for any REPEATED field, and each comes back here.
		return false, nil
	}
	value := node.Val
	// A JSON null, like any JSON value, arrives unwrapped, so it is an invalid value.
	if node.DL < childDL && !value.IsValid() {
		appendNilToChildTables(schemaHandler, node.Index, node, res)
		return true, nil
	}
	var input any
	if value.IsValid() {
		input = value.Interface()
	}
	v, err := types.AnyToVariant(input)
	if err != nil {
		return true, fmt.Errorf("convert to variant: %w", err)
	}

	info := schema.VariantInfo(schemaHandler, node.Index)
	if info == nil || info.MetadataIdx < 0 || info.ValueIdx < 0 {
		return true, fmt.Errorf("VARIANT schema missing required children (value and/or metadata)")
	}

	// Both children already hold the encoded bytes. Routing them back through the value
	// conversion would read them as a BYTE_ARRAY column's text, which is base64.
	appendChild := func(idx int32, value []byte) error {
		leaf := schema.LeafOrdinal(schemaHandler, idx)
		if leaf < 0 {
			return fmt.Errorf("VARIANT child %s has no table", schema.Display(schemaHandler, idx))
		}
		table := res[leaf]
		table.Values = append(table.Values, string(value))
		table.DefinitionLevels = append(table.DefinitionLevels, childDL)
		table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
		return nil
	}
	if err := appendChild(info.MetadataIdx, v.Metadata); err != nil {
		return true, err
	}
	if err := appendChild(info.ValueIdx, v.Value); err != nil {
		return true, err
	}

	return true, nil
}

// nilVariantField reports whether the Go field omits an optional VARIANT.
func nilVariantField(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Interface, reflect.Pointer, reflect.Map, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
