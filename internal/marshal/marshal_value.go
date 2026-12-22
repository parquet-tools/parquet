package marshal

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

func unknownColumnError(sh *schema.SchemaHandler, path string) error {
	return fmt.Errorf("UNKNOWN column %s must have nil value, got non-nil", columnpath.FromInternal(sh.InPathToExPath, path))
}

// handleUnknown enforces that UNKNOWN logical type columns always receive nil values.
func handleUnknown(node *jsonNode, se *format.SchemaElement, res map[string]*layout.Table) (bool, error) {
	if se.LogicalType == nil || se.LogicalType.UNKNOWN == nil {
		return false, nil
	}
	// JSON values arrive unwrapped from their interfaces, so a null is an invalid value.
	if node.Val.IsValid() {
		return false, errors.New("UNKNOWN column must have nil value, got non-nil")
	}
	table := res[node.PathMap.Path]
	table.Values = append(table.Values, nil)
	table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
	table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	return true, nil
}

// handleVariant writes a JSON value to a VARIANT column's metadata and value.
func handleVariant(node *jsonNode, schema *format.SchemaElement, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler) (bool, error) {
	if schema.LogicalType == nil || schema.LogicalType.VARIANT == nil {
		return false, nil
	}

	childDL, err := schemaHandler.MaxDefinitionLevel(common.StrToPath(node.PathMap.Path))
	if err != nil {
		return true, fmt.Errorf("max definition level for variant %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, node.PathMap.Path), err)
	}
	if schema.GetRepetitionType() == format.FieldRepetitionType_REPEATED && node.DL < childDL && node.Val.Kind() == reflect.Slice {
		// processJSONNode stacks the elements as for any REPEATED field, and each comes back here.
		return false, nil
	}
	value := node.Val
	// A JSON null, like any JSON value, arrives unwrapped, so it is an invalid value.
	if node.DL < childDL && !value.IsValid() {
		appendNilToChildTables(node.PathMap.Path, node, res)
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

	// Validate that PathMap has the expected VARIANT children
	valuePathMap := node.PathMap.Children["Value"]
	metadataPathMap := node.PathMap.Children["Metadata"]
	if valuePathMap == nil || metadataPathMap == nil {
		return true, fmt.Errorf("VARIANT schema missing required children (Value and/or Metadata) in PathMap")
	}

	// Both children already hold the encoded bytes. Routing them back through the value
	// conversion would read them as a BYTE_ARRAY column's text, which is base64.
	appendChild := func(path string, value []byte) error {
		table := res[path]
		if table == nil {
			return fmt.Errorf("VARIANT child %s has no table", columnpath.FromInternal(schemaHandler.InPathToExPath, path))
		}
		table.Values = append(table.Values, string(value))
		table.DefinitionLevels = append(table.DefinitionLevels, childDL)
		table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
		return nil
	}
	if err := appendChild(metadataPathMap.Path, v.Metadata); err != nil {
		return true, err
	}
	if err := appendChild(valuePathMap.Path, v.Value); err != nil {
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
