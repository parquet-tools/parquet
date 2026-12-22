package marshal

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/cycle"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

const levelPairOverhead = 8

var stringReflectType = reflect.TypeFor[string]()

// RowEncoder converts rows one at a time into reusable per-column layout.Table buffers.
// If a row fails conversion, all column buffers are rolled back to their exact state before the row.
type RowEncoder struct {
	textColumns   []int
	sh            *schema.SchemaHandler
	root          *compiledNode
	paths         []string
	tables        []*layout.Table
	leafNodes     []*compiledNode
	tableMap      map[string]*layout.Table
	marks         []int
	structPlans   map[structPlanKey]*structPlan
	jsonNodeBuf   *nodePool
	jsonStack     []*jsonNode
	bufferedBytes int64
	numRows       int64
}

// NewRowEncoder compiles sh into a reusable per-row encoder.
func NewRowEncoder(sh *schema.SchemaHandler, opts ...types.ValueOption) (*RowEncoder, error) {
	root, paths, tables, leafNodes, err := compileSchema(sh)
	if err != nil {
		return nil, err
	}
	tableMap := make(map[string]*layout.Table, len(tables))
	for i, tbl := range tables {
		tableMap[paths[i]] = tbl
	}
	var textColumns []int
	if types.NewValueConfig(opts...).EnforceUTF8 {
		for i, leaf := range leafNodes {
			if schema.IsText(leaf.elem) {
				textColumns = append(textColumns, i)
			}
		}
	}
	return &RowEncoder{
		textColumns: textColumns,
		sh:          sh,
		root:        root,
		paths:       paths,
		tables:      tables,
		leafNodes:   leafNodes,
		tableMap:    tableMap,
		marks:       make([]int, len(tables)),
		structPlans: make(map[structPlanKey]*structPlan),
	}, nil
}

// BufferedBytes returns the approximate encoded byte size currently held in the column buffers.
func (re *RowEncoder) BufferedBytes() int64 { return re.bufferedBytes }

// NumRows returns the number of rows currently buffered.
func (re *RowEncoder) NumRows() int64 { return re.numRows }

// Append converts one Go value into the column buffers, rolling back completely on error.
func (re *RowEncoder) Append(src any) error {
	return re.AppendValue(reflect.ValueOf(src))
}

// AppendValue converts one reflected Go value into the column buffers, rolling back completely on error.
func (re *RowEncoder) AppendValue(val reflect.Value) error {
	if !val.IsValid() || (val.Kind() == reflect.Pointer && val.IsNil()) {
		return fmt.Errorf("cannot write nil row")
	}
	var guard cycle.Guard
	for val.Kind() == reflect.Pointer || val.Kind() == reflect.Interface {
		if val.IsNil() {
			return fmt.Errorf("cannot write nil row")
		}
		if val.Kind() == reflect.Pointer {
			if err := guard.Enter(val); err != nil {
				return err
			}
		}
		val = val.Elem()
	}
	prevBytes := re.saveMarks()

	if err := re.encodeValue(re.root, val, 0, 0, &guard); err != nil {
		re.rollback(prevBytes)
		return err
	}
	return re.finishRow(prevBytes)
}

func (re *RowEncoder) finishRow(prevBytes int64) error {
	for _, i := range re.textColumns {
		if err := types.ValidateTextValues(re.leafNodes[i].elem, re.tables[i].Values[re.marks[i]:]); err != nil {
			re.rollback(prevBytes)
			return err
		}
	}
	if len(re.tables) == 0 {
		re.bufferedBytes++
	}
	re.numRows++
	return nil
}

func (re *RowEncoder) saveMarks() int64 {
	for i, tbl := range re.tables {
		re.marks[i] = len(tbl.Values)
	}
	return re.bufferedBytes
}

func (re *RowEncoder) rollback(prevBytes int64) {
	for i, tbl := range re.tables {
		m := re.marks[i]
		if len(tbl.Values) > m {
			clear(tbl.Values[m:])
			tbl.Values = tbl.Values[:m]
			tbl.DefinitionLevels = tbl.DefinitionLevels[:m]
			tbl.RepetitionLevels = tbl.RepetitionLevels[:m]
		}
	}
	re.bufferedBytes = prevBytes
}

// Tables returns the current column buffers for page construction.
func (re *RowEncoder) Tables() map[string]*layout.Table { return re.tableMap }

// Reset releases buffered values after all columns have been converted into pages.
func (re *RowEncoder) Reset() {
	for _, tbl := range re.tables {
		clear(tbl.Values)
		tbl.Values = tbl.Values[:0]
		// Dictionary pages retain their levels until the row group is finalized.
		if tbl.Info.Encoding == format.Encoding_PLAIN_DICTIONARY || tbl.Info.Encoding == format.Encoding_RLE_DICTIONARY {
			tbl.DefinitionLevels = nil
			tbl.RepetitionLevels = nil
		} else {
			tbl.DefinitionLevels = tbl.DefinitionLevels[:0]
			tbl.RepetitionLevels = tbl.RepetitionLevels[:0]
		}
	}
	re.numRows = 0
	re.bufferedBytes = 0
}

func (re *RowEncoder) appendLeaf(leafIdx int, val any, dl, rl int32, valBytes int64) {
	tbl := re.tables[leafIdx]
	tbl.Values = append(tbl.Values, val)
	tbl.DefinitionLevels = append(tbl.DefinitionLevels, dl)
	tbl.RepetitionLevels = append(tbl.RepetitionLevels, rl)
	re.bufferedBytes += valBytes + levelPairOverhead
}

// appendNull writes a nil value, which an element of a REPEATED field cannot be.
func (re *RowEncoder) appendNull(cn *compiledNode, dl, rl int32) error {
	if cn.isRepeated && dl >= cn.maxDL {
		return fmt.Errorf("column [%s]: nil element encountered for REPEATED field", cn.exPath)
	}
	return re.appendNil(cn, dl, rl)
}

// appendNil writes that nothing is defined below level dl, as for a nil, empty or missing value.
func (re *RowEncoder) appendNil(cn *compiledNode, dl, rl int32) error {
	for _, leafIdx := range cn.childLeaves {
		tbl := re.tables[leafIdx]
		if tbl.RepetitionType == format.FieldRepetitionType_REQUIRED && dl == tbl.MaxDefinitionLevel {
			return fmt.Errorf("column [%s]: nil value encountered for REQUIRED field", cn.exPath)
		}
		tbl.Values = append(tbl.Values, nil)
		tbl.DefinitionLevels = append(tbl.DefinitionLevels, dl)
		tbl.RepetitionLevels = append(tbl.RepetitionLevels, rl)
		re.bufferedBytes += levelPairOverhead
	}
	return nil
}

func (re *RowEncoder) encodeValue(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	if err := schema.ValidateIntegerKind(val.Kind()); err != nil {
		return fmt.Errorf("column [%s]: %w", cn.exPath, err)
	}
	if cn.isVariant {
		return re.encodeVariant(cn, val, dl, rl, guard)
	}
	if cn.isUnknown {
		return re.encodeUnknown(cn, val, dl, rl)
	}
	if !val.IsValid() {
		return re.appendNull(cn, dl, rl)
	}
	if k := val.Kind(); k != reflect.Pointer && k != reflect.Interface {
		// Below a REPEATED node's level, only a slice of its elements is valid; []byte is one value.
		if cn.isRepeated && dl < cn.maxDL && (k != reflect.Slice || val.Type().Elem().Kind() == reflect.Uint8) {
			return fmt.Errorf("column [%s]: %s is one value, but a REPEATED field takes a slice of values", cn.exPath, val.Type())
		}
		// A present value reaches an OPTIONAL node's own level; pointers and interfaces around it add none.
		dl = cn.presentDL(dl)
	}

	if cn.isGroup {
		return re.encodeGroup(cn, val, dl, rl, guard)
	}
	return re.encodeLeaf(cn, val, dl, rl, guard)
}

func (re *RowEncoder) encodeGroup(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	switch val.Kind() {
	case reflect.Pointer:
		if val.IsNil() {
			return re.appendNull(cn, dl, rl)
		}
		if err := guard.Enter(val); err != nil {
			return err
		}
		defer guard.Leave(val)
		return re.encodeValue(cn, val.Elem(), dl, rl, guard)
	case reflect.Interface:
		if val.IsNil() {
			return re.appendNull(cn, dl, rl)
		}
		return re.encodeValue(cn, val.Elem(), dl, rl, guard)
	case reflect.Struct:
		return re.encodeStruct(cn, val, dl, rl, guard)
	case reflect.Slice:
		if val.Type().Elem().Kind() == reflect.Uint8 && cn.listElem == nil {
			return fmt.Errorf("expected a group for %s, got []byte", cn.exPath)
		}
		return re.encodeSlice(cn, val, dl, rl, guard)
	case reflect.Map:
		if cn.isMapStruct {
			return re.encodeMapStruct(cn, val, dl, rl, guard)
		}
		return re.encodeMap(cn, val, dl, rl, guard)
	default:
		return fmt.Errorf("expected a group for %s, got %s", cn.exPath, val.Kind())
	}
}

func (re *RowEncoder) encodeLeaf(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	switch val.Kind() {
	case reflect.Pointer:
		if val.IsNil() {
			return re.appendNull(cn, dl, rl)
		}
		if err := guard.Enter(val); err != nil {
			return err
		}
		defer guard.Leave(val)
		return re.encodeValue(cn, val.Elem(), dl, rl, guard)
	case reflect.Interface:
		if val.IsNil() {
			return re.appendNull(cn, dl, rl)
		}
		return re.encodeValue(cn, val.Elem(), dl, rl, guard)
	case reflect.Slice:
		if val.Type().Elem().Kind() != reflect.Uint8 {
			return re.encodeSlice(cn, val, dl, rl, guard)
		}
	}
	return re.encodePrimitive(cn, val, dl, rl)
}

func (re *RowEncoder) encodeUnknown(cn *compiledNode, val reflect.Value, dl, rl int32) error {
	isNil := !val.IsValid()
	if !isNil {
		switch val.Kind() {
		case reflect.Pointer, reflect.Interface:
			isNil = val.IsNil()
		}
	}
	if !isNil {
		return errors.New("UNKNOWN column must have nil value, got non-nil")
	}
	re.appendLeaf(cn.leafIdx, nil, dl, rl, 0)
	return nil
}

func (re *RowEncoder) encodeVariant(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	if cn.isRepeated && dl < cn.maxDL {
		return re.encodeRepeatedVariant(cn, val, dl, rl, guard)
	}
	if dl < cn.maxDL && nilVariantField(val) {
		return re.appendNil(cn, dl, rl)
	}
	var input any
	if val.IsValid() {
		input = val.Interface()
		if ptr, ok := input.(*any); ok && ptr != nil {
			input = *ptr
		}
	}
	v, err := types.AnyToVariant(input)
	if err != nil {
		return fmt.Errorf("convert to variant for %s: %w", cn.exPath, err)
	}
	if cn.variantMetaLeaf < 0 || cn.variantValLeaf < 0 {
		return fmt.Errorf("VARIANT schema missing required children (Value and/or Metadata) for %s", cn.exPath)
	}
	metaStr := string(v.Metadata)
	valStr := string(v.Value)
	re.appendLeaf(cn.variantMetaLeaf, metaStr, cn.maxDL, rl, int64(len(metaStr))+4)
	re.appendLeaf(cn.variantValLeaf, valStr, cn.maxDL, rl, int64(len(valStr))+4)
	return nil
}

// encodeRepeatedVariant writes a whole REPEATED VARIANT field, which takes a slice of elements.
func (re *RowEncoder) encodeRepeatedVariant(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	switch val.Kind() {
	case reflect.Invalid:
		return re.appendNil(cn, dl, rl)
	case reflect.Pointer, reflect.Interface:
		if val.IsNil() {
			return re.appendNil(cn, dl, rl)
		}
		if val.Kind() == reflect.Pointer {
			if err := guard.Enter(val); err != nil {
				return err
			}
			defer guard.Leave(val)
		}
		return re.encodeRepeatedVariant(cn, val.Elem(), dl, rl, guard)
	case reflect.Slice:
		// As at any REPEATED node, a []byte is one value rather than a slice of elements.
		if val.Type().Elem().Kind() == reflect.Uint8 {
			break
		}
		if val.Len() == 0 {
			return re.appendNil(cn, dl, rl)
		}
		return re.encodeSlice(cn, val, dl, rl, guard)
	}
	return fmt.Errorf("column [%s]: %s is one value, but a REPEATED field takes a slice of values", cn.exPath, val.Type())
}

func (re *RowEncoder) encodePrimitive(cn *compiledNode, val reflect.Value, dl, rl int32) error {
	if val.Kind() == reflect.String && cn.binaryValue {
		return fmt.Errorf("column [%s]: %s does not accept string, use []byte", cn.exPath, cn.elem.GetType())
	}
	var raw any
	if val.IsValid() {
		raw = val.Interface()
	}
	pv, err := types.WriterValue(raw, cn.elem.Type, cn.elem.ConvertedType, cn.elem.LogicalType)
	if err != nil {
		return fmt.Errorf("convert value for %s: %w", cn.exPath, err)
	}
	if pv == nil {
		return re.appendNil(cn, dl, rl)
	}
	if cn.fixedWidth > 0 {
		if s, ok := pv.(string); ok && len(s) != cn.fixedWidth {
			return fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(s), cn.fixedWidth)
		}
	}
	re.appendLeaf(cn.leafIdx, pv, dl, rl, physicalValueSize(pv))
	return nil
}

func physicalValueSize(v any) int64 {
	switch x := v.(type) {
	case bool:
		return 1
	case int32, float32:
		return 4
	case int64, float64:
		return 8
	case string:
		return int64(len(x)) + 4
	default:
		return 8
	}
}
