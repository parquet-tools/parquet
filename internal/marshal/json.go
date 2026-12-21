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

func appendNilToChildTables(basePath string, node *Node, res map[string]*layout.Table) {
	for key, table := range res {
		if common.IsChildPath(basePath, key) {
			table.Values = append(table.Values, nil)
			table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
			table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
		}
	}
}

func (d *jsonRowDecoder) marshalJSONRealMap(node *Node, pathStr string, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *NodeBufType, stack []*Node, opts []types.ValueOption) ([]*Node, error) {
	keys := node.Val.MapKeys()
	pathStr = pathStr + common.ParGoPathDelimiter + "Key_value"
	if len(keys) <= 0 {
		appendNilToChildTables(node.PathMap.Path, node, res)
		return stack, nil
	}

	keyPath := node.PathMap.Children["Key_value"].Children["Key"]
	keyIndex := schemaHandler.MapIndex[keyPath.Path]
	keySchema := schemaHandler.SchemaElements[keyIndex]
	structKey := isGroup(schemaHandler, keyIndex) && !schema.IsListAnnotated(keySchema) && !schema.IsMapAnnotated(keySchema) &&
		(keySchema.LogicalType == nil || !keySchema.LogicalType.IsSetVARIANT())
	rlNow, _ := schemaHandler.MaxRepetitionLevel(common.StrToPath(pathStr))
	writeKey := func(j int, key reflect.Value, stack []*Node) ([]*Node, error) {
		val, err := d.decodeMapKey(key.String(), keySchema, structKey)
		if err != nil {
			return nil, fmt.Errorf("at %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, keyPath.Path), err)
		}
		newNode := nodeBuf.GetNode()
		newNode.PathMap = keyPath
		newNode.Val = val
		newNode.DL = node.DL + 1
		newNode.RL = rlNow
		if j == 0 {
			newNode.RL = node.RL
		}
		d.keyDepth++
		stack, err = d.processJSONSubtree(newNode, res, schemaHandler, nodeBuf, stack, opts)
		d.keyDepth--
		return stack, err
	}
	// Keys are written here rather than from the stack, so each can be compared with the
	// Parquet values the others wrote. Values still follow on the stack, in the same order.
	var err error
	if stack, err = d.writeMapKeys(keys, keyPath.Path, schemaHandler, res, stack, writeKey); err != nil {
		return nil, err
	}
	for j := len(keys) - 1; j >= 0; j-- {
		value := node.Val.MapIndex(keys[j]).Elem()

		newNode := nodeBuf.GetNode()
		newNode.PathMap = node.PathMap.Children["Key_value"].Children["Value"]
		newNode.Val = value
		newNode.DL = node.DL + 1
		newSchemaIndex := schemaHandler.MapIndex[newNode.PathMap.Path]
		newSchema := schemaHandler.SchemaElements[newSchemaIndex]
		// A JSON null leaves an optional value undefined at its own level.
		if newSchema.GetRepetitionType() == format.FieldRepetitionType_OPTIONAL && value.IsValid() {
			newNode.DL++
		}
		if j == 0 {
			newNode.RL = node.RL
		} else {
			newNode.RL = rlNow
		}
		stack = append(stack, newNode)
	}
	return stack, nil
}

// decodeMapKey reads a MAP property name as a value of the key column in its Parquet type.
func (d *jsonRowDecoder) decodeMapKey(name string, keySchema *format.SchemaElement, structKey bool) (reflect.Value, error) {
	if structKey {
		object, err := d.decodeStructKey(name)
		if err != nil {
			return reflect.Value{}, fmt.Errorf("decode struct MAP key: %w", err)
		}
		return reflect.ValueOf(object), nil
	}
	scalar, err := types.JSONMapKeyValue(name, keySchema)
	if err != nil {
		return reflect.Value{}, fmt.Errorf("decode MAP key: %w", err)
	}
	return reflect.ValueOf(scalar), nil
}

func marshalJSONStruct(node *Node, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *NodeBufType, stack []*Node) ([]*Node, error) {
	keys := node.Val.MapKeys()
	keysMap := make(map[string]int)
	for j, key := range keys {
		name := key.String()
		field := schema.StringToVariableName(name)
		child := node.PathMap.Children[field]
		if child == nil {
			continue
		}
		if previous, ok := keysMap[field]; ok {
			other := keys[previous].String()
			path := columnpath.FromInternal(schemaHandler.InPathToExPath, child.Path)
			return nil, fmt.Errorf("JSON properties %q and %q both map to field %s", min(name, other), max(name, other), path)
		}
		keysMap[field] = j
	}
	for key := range node.PathMap.Children {
		ki, ok := keysMap[key]
		if !ok {
			// A missing REQUIRED field fails rather than becoming an empty LIST, MAP or group.
			child := node.PathMap.Children[key]
			if schemaHandler.SchemaElements[schemaHandler.MapIndex[child.Path]].GetRepetitionType() == format.FieldRepetitionType_REQUIRED {
				return nil, fmt.Errorf("column %s is REQUIRED and missing from the JSON object", columnpath.FromInternal(schemaHandler.InPathToExPath, child.Path))
			}
			appendNilToChildTables(child.Path, node, res)
			continue
		}
		newNode := nodeBuf.GetNode()
		newNode.PathMap = node.PathMap.Children[key]
		newNode.Val = node.Val.MapIndex(keys[ki]).Elem()
		newNode.RL = node.RL
		newNode.DL = node.DL
		newSchemaIndex := schemaHandler.MapIndex[newNode.PathMap.Path]
		newSchema := schemaHandler.SchemaElements[newSchemaIndex]
		// A null stays at the parent's level, as in a LIST, so a REQUIRED VARIANT stores its null.
		if newSchema.GetRepetitionType() == format.FieldRepetitionType_OPTIONAL && newNode.Val.IsValid() {
			newNode.DL++
		}
		stack = append(stack, newNode)
	}
	return stack, nil
}

// legacyListElement returns the repeated field of a LIST group at schemaIndex that has no element level.
func legacyListElement(node *Node, schemaHandler *schema.SchemaHandler, schemaIndex int32) (*schema.PathMapType, bool) {
	if !schema.IsListAnnotated(schemaHandler.SchemaElements[schemaIndex]) || len(node.PathMap.Children) != 1 || schema.ReadsAsList(schemaHandler, schemaIndex) {
		return nil, false
	}
	for _, child := range node.PathMap.Children {
		return child, schemaHandler.SchemaElements[schemaHandler.MapIndex[child.Path]].GetRepetitionType() == format.FieldRepetitionType_REPEATED
	}
	return nil, false // unreachable: the group has one field
}

func marshalJSONList(node *Node, pathStr string, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *NodeBufType, stack []*Node) []*Node {
	ln := node.Val.Len()
	pathStr = pathStr + common.ParGoPathDelimiter + "List" + common.ParGoPathDelimiter + "Element"
	if ln <= 0 {
		appendNilToChildTables(node.PathMap.Path, node, res)
		return stack
	}
	rlNow, _ := schemaHandler.MaxRepetitionLevel(common.StrToPath(pathStr))
	for j := ln - 1; j >= 0; j-- {
		newNode := nodeBuf.GetNode()
		newNode.PathMap = node.PathMap.Children["List"].Children["Element"]
		newNode.Val = node.Val.Index(j).Elem()
		if j == 0 {
			newNode.RL = node.RL
		} else {
			newNode.RL = rlNow
		}
		newNode.DL = node.DL + 1
		newSchemaIndex := schemaHandler.MapIndex[newNode.PathMap.Path]
		newSchema := schemaHandler.SchemaElements[newSchemaIndex]
		// A JSON null leaves an optional element undefined at its own level.
		if newSchema.GetRepetitionType() == format.FieldRepetitionType_OPTIONAL && newNode.Val.IsValid() {
			newNode.DL++
		}
		stack = append(stack, newNode)
	}
	return stack
}

func marshalJSONRepeated(node *Node, pathStr string, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *NodeBufType, stack []*Node) ([]*Node, error) {
	ln := node.Val.Len()
	if ln <= 0 {
		appendNilToChildTables(node.PathMap.Path, node, res)
		return stack, nil
	}
	rlNow, _ := schemaHandler.MaxRepetitionLevel(common.StrToPath(pathStr))
	for j := ln - 1; j >= 0; j-- {
		value := node.Val.Index(j).Elem()
		if !value.IsValid() {
			return nil, fmt.Errorf("column %s is REPEATED and cannot take a JSON null element", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr))
		}
		newNode := nodeBuf.GetNode()
		newNode.PathMap = node.PathMap
		newNode.Val = value
		if j == 0 {
			newNode.RL = node.RL
		} else {
			newNode.RL = rlNow
		}
		newNode.DL = node.DL + 1
		stack = append(stack, newNode)
	}
	return stack, nil
}

func marshalJSONPrimitive(node *Node, se *format.SchemaElement, res map[string]*layout.Table, opts []types.ValueOption) error {
	table := res[node.PathMap.Path]
	val, err := types.JSONTypeToParquetTypeWithLogical(node.Val, se.Type, se.ConvertedType, se.LogicalType, int(se.GetTypeLength()), int(se.GetScale()), opts...)
	if err != nil {
		return fmt.Errorf("convert JSON value: %w", err)
	}
	table.Values = append(table.Values, val)
	table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
	table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	return nil
}

func (d *jsonRowDecoder) processJSONNode(node *Node, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *NodeBufType, stack []*Node, opts []types.ValueOption) ([]*Node, error) {
	pathStr := node.PathMap.Path
	schemaIndex, ok := schemaHandler.MapIndex[pathStr]
	if !ok {
		return stack, nil
	}

	se := schemaHandler.SchemaElements[schemaIndex]

	if newStack, handled, err := HandleVariant(node, se, res, schemaHandler, nodeBuf, stack); err != nil {
		return nil, fmt.Errorf("handle variant for %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr), err)
	} else if handled {
		return newStack, nil
	}

	if newStack, handled, err := HandleUnknown(node, se, res, stack); err != nil {
		return nil, fmt.Errorf("column %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr), err)
	} else if handled {
		return newStack, nil
	}

	// JSON null has no type. OPTIONAL makes it a null at the level reached and a whole REPEATED
	// field empty; VARIANT and UNKNOWN were handled above, so REQUIRED cannot take it.
	if !node.Val.IsValid() {
		if node.PathMap == schemaHandler.PathMap {
			return nil, errors.New("cannot write a null JSON row")
		}
		if se.GetRepetitionType() == format.FieldRepetitionType_REQUIRED {
			return nil, fmt.Errorf("column %s is REQUIRED and cannot take a JSON null", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr))
		}
		appendNilToChildTables(pathStr, node, res)
		return stack, nil
	}

	// The value's shape picks the handler among those the column can hold, so an object
	// cannot vanish into a primitive column.
	switch node.Val.Type().Kind() {
	case reflect.Map:
		// An object fills a group's fields or a MAP's entries, never a LIST's elements. As on
		// reads, structure decides, so a MAP without a key and a value takes the object's fields.
		_, legacyList := legacyListElement(node, schemaHandler, schemaIndex)
		switch {
		case schema.ReadsAsMap(schemaHandler, schemaIndex):
			return d.marshalJSONRealMap(node, pathStr, res, schemaHandler, nodeBuf, stack, opts)
		case schema.ReadsAsList(schemaHandler, schemaIndex) || legacyList:
			return nil, fmt.Errorf("column %s is a LIST and cannot take a JSON object", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr))
		case isGroup(schemaHandler, schemaIndex):
			return marshalJSONStruct(node, res, schemaHandler, nodeBuf, stack)
		case se.LogicalType != nil && (se.LogicalType.IsSetGEOMETRY() || se.LogicalType.IsSetGEOGRAPHY()):
			// The one primitive column whose value is an object: every geospatial
			// rendering is one, so the converter takes it whole.
			if err := marshalJSONPrimitive(node, se, res, opts); err != nil {
				return nil, fmt.Errorf("marshal JSON primitive for %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr), err)
			}
		default:
			return nil, fmt.Errorf("column %s is primitive and cannot take a JSON object", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr))
		}
	case reflect.Slice:
		element, legacyList := legacyListElement(node, schemaHandler, schemaIndex)
		switch {
		case schema.ReadsAsList(schemaHandler, schemaIndex):
			stack = marshalJSONList(node, pathStr, res, schemaHandler, nodeBuf, stack)
		case legacyList:
			// A legacy LIST's repeated field is its element, so the array is that field's value.
			newNode := nodeBuf.GetNode()
			newNode.PathMap, newNode.Val, newNode.DL, newNode.RL = element, node.Val, node.DL, node.RL
			stack = append(stack, newNode)
		case se.GetRepetitionType() == format.FieldRepetitionType_REPEATED:
			var err error
			if stack, err = marshalJSONRepeated(node, pathStr, res, schemaHandler, nodeBuf, stack); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("column %s is not repeated and cannot take a JSON array", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr))
		}
	default:
		if err := marshalJSONPrimitive(node, se, res, opts); err != nil {
			return nil, fmt.Errorf("marshal JSON primitive for %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr), err)
		}
	}
	return stack, nil
}

// processJSONSubtree writes node and everything under it, using stack above its current top.
func (d *jsonRowDecoder) processJSONSubtree(node *Node, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *NodeBufType, stack []*Node, opts []types.ValueOption) ([]*Node, error) {
	base := len(stack)
	stack = append(stack, node)
	for len(stack) > base {
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		var err error
		if stack, err = d.processJSONNode(top, res, schemaHandler, nodeBuf, stack, opts); err != nil {
			return nil, err
		}
	}
	return stack, nil
}

// MarshalJSON converts JSON rows to column tables, reading values under opts.
func MarshalJSON(ss []any, schemaHandler *schema.SchemaHandler, opts ...types.ValueOption) (tb *map[string]*layout.Table, err error) {
	res, err := setupTableMap(schemaHandler, len(ss))
	if err != nil {
		return nil, fmt.Errorf("setup table map: %w", err)
	}
	decoder := jsonRowDecoder{enforceUTF8: types.NewValueConfig(opts...).EnforceUTF8}
	pathMap := schemaHandler.PathMap
	nodeBuf := NewNodeBuf(1)

	stack := make([]*Node, 0, 100)
	for i := range ss {
		stack = stack[:0]
		nodeBuf.Reset()

		ui, err := decoder.decode(ss[i])
		if err != nil {
			return nil, fmt.Errorf("decode JSON row %d: %w", i, err)
		}

		node := nodeBuf.GetNode()
		node.Val = reflect.ValueOf(ui)
		node.PathMap = pathMap
		if stack, err = decoder.processJSONSubtree(node, res, schemaHandler, nodeBuf, stack, opts); err != nil {
			return nil, fmt.Errorf("process JSON node row %d: %w", i, err)
		}
	}

	return &res, nil
}
