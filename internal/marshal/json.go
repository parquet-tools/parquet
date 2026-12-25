package marshal

import (
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

// appendNilToChildTables writes a null at node's levels into every column under the element at idx.
func appendNilToChildTables(sh *schema.SchemaHandler, idx int32, node *jsonNode, res []*layout.Table) {
	first, end := schema.LeafRange(sh, idx)
	for _, table := range res[first:end] {
		table.Values = append(table.Values, nil)
		table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
		table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	}
}

func (d *jsonRowDecoder) marshalJSONRealMap(node *jsonNode, res []*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *nodePool, stack []*jsonNode, opts []types.ValueOption) ([]*jsonNode, error) {
	keys := node.Val.MapKeys()
	if len(keys) <= 0 {
		appendNilToChildTables(schemaHandler, node.Index, node, res)
		return stack, nil
	}

	// ReadsAsMap found the key and value, so both are there.
	keyIndex, _ := schema.MapField(schemaHandler, node.Index, 0)
	valueIndex, _ := schema.MapField(schemaHandler, node.Index, 1)
	keySchema := schemaHandler.SchemaElements[keyIndex]
	structKey := isGroup(schemaHandler, keyIndex) && !schema.IsListAnnotated(keySchema) && !schema.IsMapAnnotated(keySchema) &&
		(keySchema.LogicalType == nil || !keySchema.LogicalType.IsSetVARIANT())
	_, rlNow := schema.MaxLevels(schemaHandler, schema.Parent(schemaHandler, keyIndex))
	writeKey := func(j int, key reflect.Value, stack []*jsonNode) ([]*jsonNode, error) {
		val, err := d.decodeMapKey(key.String(), keySchema, structKey)
		if err != nil {
			return nil, fmt.Errorf("at %s: %w", schema.Display(schemaHandler, keyIndex), err)
		}
		newNode := nodeBuf.get()
		newNode.Index = keyIndex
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
	if stack, err = d.writeMapKeys(keys, keyIndex, schemaHandler, res, stack, writeKey); err != nil {
		return nil, err
	}
	for j := len(keys) - 1; j >= 0; j-- {
		value := node.Val.MapIndex(keys[j]).Elem()

		newNode := nodeBuf.get()
		newNode.Index = valueIndex
		newNode.Val = value
		newNode.DL = node.DL + 1
		newSchema := schemaHandler.SchemaElements[valueIndex]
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

func (d *jsonRowDecoder) marshalJSONStruct(node *jsonNode, res []*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *nodePool, stack []*jsonNode) ([]*jsonNode, error) {
	keys := node.Val.MapKeys()
	children := schema.Children(schemaHandler, node.Index)
	found := d.found[:0]
	for range children {
		found = append(found, -1)
	}
	d.found = found
	for j, key := range keys {
		name := key.String()
		pos, ok := d.fields.find(schemaHandler, node.Index, schema.StringToVariableName(name))
		if !ok {
			// JSON documents often carry properties the schema leaves out, so one is ignored.
			continue
		}
		if previous := found[pos]; previous >= 0 {
			other := keys[previous].String()
			path := schema.Display(schemaHandler, children[pos])
			return nil, fmt.Errorf("JSON properties %q and %q both map to field %s", min(name, other), max(name, other), path)
		}
		found[pos] = j
	}
	base := len(stack)
	for pos, childIdx := range children {
		ki := found[pos]
		if ki < 0 {
			// A missing REQUIRED field fails rather than becoming an empty LIST, MAP or group.
			if schemaHandler.SchemaElements[childIdx].GetRepetitionType() == format.FieldRepetitionType_REQUIRED {
				return nil, fmt.Errorf("column %s is REQUIRED and missing from the JSON object", schema.Display(schemaHandler, childIdx))
			}
			appendNilToChildTables(schemaHandler, childIdx, node, res)
			continue
		}
		newNode := nodeBuf.get()
		newNode.Index = childIdx
		newNode.Val = node.Val.MapIndex(keys[ki]).Elem()
		newNode.RL = node.RL
		newNode.DL = node.DL
		newSchema := schemaHandler.SchemaElements[childIdx]
		// A null stays at the parent's level, as in a LIST, so a REQUIRED VARIANT stores its null.
		if newSchema.GetRepetitionType() == format.FieldRepetitionType_OPTIONAL && newNode.Val.IsValid() {
			newNode.DL++
		}
		// A REPEATED field's elements come in an array; a bare value has no element level to take.
		if newSchema.GetRepetitionType() == format.FieldRepetitionType_REPEATED && newNode.Val.IsValid() && newNode.Val.Kind() != reflect.Slice {
			return nil, fmt.Errorf("column %s is REPEATED and takes a JSON array of its elements", schema.Display(schemaHandler, childIdx))
		}
		stack = append(stack, newNode)
	}
	// The stack is last in, first out, so reversing the fields writes them in schema order.
	slices.Reverse(stack[base:])
	return stack, nil
}

func isKeyOnlyMap(sh *schema.SchemaHandler, idx int32) bool {
	_, ok := schema.KeyOnlyMapKey(sh, idx)
	return ok
}

// marshalJSONList writes an array into the group's repeated level and the element at index element it holds.
func marshalJSONList(node *jsonNode, element int32, res []*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *nodePool, stack []*jsonNode) []*jsonNode {
	ln := node.Val.Len()
	if ln <= 0 {
		appendNilToChildTables(schemaHandler, node.Index, node, res)
		return stack
	}
	_, rlNow := schema.MaxLevels(schemaHandler, element)
	for j := ln - 1; j >= 0; j-- {
		newNode := nodeBuf.get()
		newNode.Index = element
		newNode.Val = node.Val.Index(j).Elem()
		if j == 0 {
			newNode.RL = node.RL
		} else {
			newNode.RL = rlNow
		}
		newNode.DL = node.DL + 1
		newSchema := schemaHandler.SchemaElements[element]
		// A JSON null leaves an optional element undefined at its own level.
		if newSchema.GetRepetitionType() == format.FieldRepetitionType_OPTIONAL && newNode.Val.IsValid() {
			newNode.DL++
		}
		stack = append(stack, newNode)
	}
	return stack
}

// marshalJSONRepeated stacks a REPEATED field's elements; only a VARIANT takes a null one, as the VARIANT null.
func marshalJSONRepeated(node *jsonNode, se *format.SchemaElement, res []*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *nodePool, stack []*jsonNode) ([]*jsonNode, error) {
	ln := node.Val.Len()
	if ln <= 0 {
		appendNilToChildTables(schemaHandler, node.Index, node, res)
		return stack, nil
	}
	variant := se.LogicalType != nil && se.LogicalType.VARIANT != nil
	_, rlNow := schema.MaxLevels(schemaHandler, node.Index)
	for j := ln - 1; j >= 0; j-- {
		value := node.Val.Index(j).Elem()
		if !value.IsValid() && !variant {
			return nil, fmt.Errorf("column %s is REPEATED and cannot take a JSON null element", schema.Display(schemaHandler, node.Index))
		}
		// Only a VARIANT element can be an array; any other would need a level the column lacks.
		if value.Kind() == reflect.Slice && !variant {
			return nil, fmt.Errorf("column %s is REPEATED and takes one level of elements, not an array inside its array", schema.Display(schemaHandler, node.Index))
		}
		newNode := nodeBuf.get()
		newNode.Index = node.Index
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

func marshalJSONPrimitive(node *jsonNode, se *format.SchemaElement, res []*layout.Table, schemaHandler *schema.SchemaHandler, opts []types.ValueOption) error {
	// A group has no type, so it fails here before its missing table is looked up.
	val, err := types.JSONTypeToParquetTypeWithLogical(node.Val, se.Type, se.ConvertedType, se.LogicalType, int(se.GetTypeLength()), int(se.GetScale()), opts...)
	if err != nil {
		return fmt.Errorf("convert JSON value: %w", err)
	}
	table := res[schema.LeafOrdinal(schemaHandler, node.Index)]
	table.Values = append(table.Values, val)
	table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
	table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	return nil
}

func (d *jsonRowDecoder) processJSONNode(node *jsonNode, res []*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *nodePool, stack []*jsonNode, opts []types.ValueOption) ([]*jsonNode, error) {
	schemaIndex := node.Index
	se := schemaHandler.SchemaElements[schemaIndex]

	if handled, err := handleVariant(node, se, res, schemaHandler); err != nil {
		return nil, fmt.Errorf("handle variant for %s: %w", schema.Display(schemaHandler, node.Index), err)
	} else if handled {
		return stack, nil
	}

	if handled, err := handleUnknown(node, se, res, schemaHandler); err != nil {
		return nil, fmt.Errorf("column %s: %w", schema.Display(schemaHandler, node.Index), err)
	} else if handled {
		return stack, nil
	}

	// JSON null has no type. OPTIONAL makes it a null at the level reached and a whole REPEATED
	// field empty; VARIANT and UNKNOWN were handled above, so REQUIRED cannot take it.
	if !node.Val.IsValid() {
		if schemaIndex == 0 {
			return nil, errors.New("cannot write a null JSON row")
		}
		if se.GetRepetitionType() == format.FieldRepetitionType_REQUIRED {
			return nil, fmt.Errorf("column %s is REQUIRED and cannot take a JSON null", schema.Display(schemaHandler, node.Index))
		}
		appendNilToChildTables(schemaHandler, schemaIndex, node, res)
		return stack, nil
	}

	// The value's shape picks the handler among those the column can hold, so an object
	// cannot vanish into a primitive column.
	switch node.Val.Type().Kind() {
	case reflect.Map:
		// An object fills a group's fields or a MAP's entries, never a LIST's elements or the
		// keys of a MAP without a value, which take an array.
		switch {
		case schema.ReadsAsMap(schemaHandler, schemaIndex):
			return d.marshalJSONRealMap(node, res, schemaHandler, nodeBuf, stack, opts)
		case schema.ReadsAsList(schemaHandler, schemaIndex):
			return nil, fmt.Errorf("column %s is a LIST and cannot take a JSON object", schema.Display(schemaHandler, node.Index))
		case isKeyOnlyMap(schemaHandler, schemaIndex):
			return nil, fmt.Errorf("column %s is a MAP without a value and takes a JSON array of its keys", schema.Display(schemaHandler, node.Index))
		case isGroup(schemaHandler, schemaIndex):
			return d.marshalJSONStruct(node, res, schemaHandler, nodeBuf, stack)
		case se.LogicalType != nil && (se.LogicalType.IsSetGEOMETRY() || se.LogicalType.IsSetGEOGRAPHY()):
			// The one primitive column whose value is an object: every geospatial
			// rendering is one, so the converter takes it whole.
			if err := marshalJSONPrimitive(node, se, res, schemaHandler, opts); err != nil {
				return nil, fmt.Errorf("marshal JSON primitive for %s: %w", schema.Display(schemaHandler, node.Index), err)
			}
		default:
			return nil, fmt.Errorf("column %s is primitive and cannot take a JSON object", schema.Display(schemaHandler, node.Index))
		}
	case reflect.Slice:
		if schema.ReadsAsList(schemaHandler, schemaIndex) {
			// A LIST that reads as a slice has a repeated wrapper holding its element.
			element, _ := schema.ListElement(schemaHandler, schemaIndex)
			return marshalJSONList(node, element, res, schemaHandler, nodeBuf, stack), nil
		}
		// A MAP without a value renders its keys as an array, as PyArrow and Polars read them, so an
		// array writes them back.
		if keyIdx, ok := schema.KeyOnlyMapKey(schemaHandler, schemaIndex); ok {
			return marshalJSONList(node, keyIdx, res, schemaHandler, nodeBuf, stack), nil
		}
		if se.GetRepetitionType() != format.FieldRepetitionType_REPEATED {
			return nil, fmt.Errorf("column %s is not repeated and cannot take a JSON array", schema.Display(schemaHandler, node.Index))
		}
		return marshalJSONRepeated(node, se, res, schemaHandler, nodeBuf, stack)
	default:
		if err := marshalJSONPrimitive(node, se, res, schemaHandler, opts); err != nil {
			return nil, fmt.Errorf("marshal JSON primitive for %s: %w", schema.Display(schemaHandler, node.Index), err)
		}
	}
	return stack, nil
}

// processJSONSubtree writes node and everything under it, using stack above its current top.
func (d *jsonRowDecoder) processJSONSubtree(node *jsonNode, res []*layout.Table, schemaHandler *schema.SchemaHandler, nodeBuf *nodePool, stack []*jsonNode, opts []types.ValueOption) ([]*jsonNode, error) {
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
