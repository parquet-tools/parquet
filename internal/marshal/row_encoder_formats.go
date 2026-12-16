package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

// AppendCSV converts one CSV row ([]any) into the column buffers, rolling back completely on error.
func (re *RowEncoder) AppendCSV(row []any) error {
	if len(row) != len(re.tables) {
		return fmt.Errorf("CSV row field count: got %d, want %d", len(row), len(re.tables))
	}
	prevBytes := re.saveMarks()
	for i, tbl := range re.tables {
		cn := re.leafNodes[i]
		v := row[i]
		if cn.isUnknown {
			if v != nil {
				re.rollback(prevBytes)
				return unknownColumnError(re.sh, re.paths[i])
			}
			re.appendLeaf(i, nil, 0, 0, 0)
			continue
		}
		if v == nil {
			if tbl.RepetitionType == format.FieldRepetitionType_REQUIRED && tbl.MaxDefinitionLevel == 0 {
				re.rollback(prevBytes)
				return fmt.Errorf("column [%s]: nil value encountered for REQUIRED field", cn.exPath)
			}
			re.appendLeaf(i, nil, 0, 0, 0)
			continue
		}
		pv, err := convertCSVValue(v, cn)
		if err != nil {
			re.rollback(prevBytes)
			return err
		}
		re.appendLeaf(i, pv, tbl.MaxDefinitionLevel, 0, physicalValueSize(pv))
	}
	if len(re.tables) == 0 {
		re.bufferedBytes++
	}
	re.numRows++
	return nil
}

func convertCSVValue(v any, cn *compiledNode) (any, error) {
	if err := schema.ValidateIntegerKind(reflect.ValueOf(v).Kind()); err != nil {
		return nil, fmt.Errorf("column [%s]: %w", cn.exPath, err)
	}
	if cn.elem.Type == nil {
		return v, nil
	}
	switch *cn.elem.Type {
	case format.Type_BOOLEAN:
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case format.Type_INT32:
		if x, ok := v.(int32); ok && cn.plainDirectInt {
			return x, nil
		}
	case format.Type_INT64:
		if x, ok := v.(int64); ok && cn.plainDirectInt {
			return x, nil
		}
	case format.Type_FLOAT:
		if x, ok := v.(float32); ok {
			return x, nil
		}
	case format.Type_DOUBLE:
		if x, ok := v.(float64); ok {
			return x, nil
		}
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_INT96:
		switch x := v.(type) {
		case string:
			if cn.fixedWidth > 0 && len(x) != cn.fixedWidth {
				return nil, fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(x), cn.fixedWidth)
			}
			return x, nil
		case []byte:
			s := string(x)
			if cn.fixedWidth > 0 && len(s) != cn.fixedWidth {
				return nil, fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(s), cn.fixedWidth)
			}
			return s, nil
		}
	}
	pv, err := types.InterfaceToParquetTypeWithLogical(v, cn.elem.Type, cn.elem.ConvertedType, cn.elem.LogicalType)
	if err != nil {
		return nil, fmt.Errorf("convert value for %s: %w", cn.exPath, err)
	}
	if cn.fixedWidth > 0 {
		if s, ok := pv.(string); ok && len(s) != cn.fixedWidth {
			return nil, fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(s), cn.fixedWidth)
		}
	}
	return pv, nil
}

// AppendJSON decodes and converts one JSON row into the column buffers, rolling back completely on error.
func (re *RowEncoder) AppendJSON(src any, opts ...types.ValueOption) error {
	if src == nil {
		return fmt.Errorf("cannot write nil row")
	}
	prevBytes := re.saveMarks()
	if re.jsonNodeBuf == nil {
		re.jsonNodeBuf = NewNodeBuf(16)
	}
	defer func() {
		// The reusable nodes must release this row, including on conversion errors.
		for _, n := range re.jsonNodeBuf.Buf[:re.jsonNodeBuf.Index] {
			n.Val = reflect.Value{}
		}
		re.jsonNodeBuf.Reset()
	}()
	re.jsonStack = re.jsonStack[:0]

	decoder := jsonRowDecoder{enforceUTF8: types.NewValueConfig(opts...).EnforceUTF8}
	ui, err := decoder.decode(src)
	if err != nil {
		re.rollback(prevBytes)
		return fmt.Errorf("decode JSON row: %w", err)
	}

	node := re.jsonNodeBuf.GetNode()
	node.Val = reflect.ValueOf(ui)
	node.PathMap = re.sh.PathMap
	node.DL = 0
	node.RL = 0
	if re.jsonStack, err = decoder.processJSONSubtree(node, re.tableMap, re.sh, re.jsonNodeBuf, re.jsonStack, opts); err != nil {
		re.rollback(prevBytes)
		return fmt.Errorf("process JSON node: %w", err)
	}

	for i, tbl := range re.tables {
		cn := re.leafNodes[i]
		for j := re.marks[i]; j < len(tbl.Values); j++ {
			v := tbl.Values[j]
			if v == nil {
				if tbl.RepetitionType == format.FieldRepetitionType_REQUIRED && tbl.DefinitionLevels[j] == tbl.MaxDefinitionLevel {
					re.rollback(prevBytes)
					return fmt.Errorf("column [%s]: nil value encountered for REQUIRED field", cn.exPath)
				}
				re.bufferedBytes += levelPairOverhead
				continue
			}
			if cn.fixedWidth > 0 {
				if s, ok := v.(string); ok && len(s) != cn.fixedWidth {
					re.rollback(prevBytes)
					return fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(s), cn.fixedWidth)
				}
			}
			re.bufferedBytes += physicalValueSize(v) + levelPairOverhead
		}
	}
	if len(re.tables) == 0 {
		re.bufferedBytes++
	}
	re.numRows++
	return nil
}
