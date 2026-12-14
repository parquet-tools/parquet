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
	sh            *schema.SchemaHandler
	root          *compiledNode
	paths         []string
	tables        []*layout.Table
	leafNodes     []*compiledNode
	tableMap      map[string]*layout.Table
	marks         []int
	structPlans   map[structPlanKey]*structPlan
	jsonNodeBuf   *NodeBufType
	jsonStack     []*Node
	bufferedBytes int64
	numRows       int64
}

// NewRowEncoder compiles sh into a reusable per-row encoder.
func NewRowEncoder(sh *schema.SchemaHandler) (*RowEncoder, error) {
	root, paths, tables, leafNodes, err := compileSchema(sh)
	if err != nil {
		return nil, err
	}
	tableMap := make(map[string]*layout.Table, len(tables))
	for i, tbl := range tables {
		tableMap[paths[i]] = tbl
	}
	return &RowEncoder{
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

// Drain returns the buffered column tables keyed by internal path and resets the encoder for the next batch.
func (re *RowEncoder) Drain() (map[string]*layout.Table, int64) {
	n := re.numRows
	out := make(map[string]*layout.Table, len(re.tables))
	for i, tbl := range re.tables {
		out[re.paths[i]] = tbl
		next := layout.NewEmptyTable()
		next.Path = tbl.Path
		next.MaxDefinitionLevel = tbl.MaxDefinitionLevel
		next.MaxRepetitionLevel = tbl.MaxRepetitionLevel
		next.RepetitionType = tbl.RepetitionType
		next.Schema = tbl.Schema
		next.Info = tbl.Info
		if capHint := len(tbl.Values); capHint > 0 {
			next.Values = make([]any, 0, capHint)
			next.DefinitionLevels = make([]int32, 0, capHint)
			next.RepetitionLevels = make([]int32, 0, capHint)
		}
		re.tables[i] = next
		re.tableMap[re.paths[i]] = next
	}
	re.bufferedBytes = 0
	re.numRows = 0
	return out, n
}

func (re *RowEncoder) appendLeaf(leafIdx int, val any, dl, rl int32, valBytes int64) {
	tbl := re.tables[leafIdx]
	tbl.Values = append(tbl.Values, val)
	tbl.DefinitionLevels = append(tbl.DefinitionLevels, dl)
	tbl.RepetitionLevels = append(tbl.RepetitionLevels, rl)
	re.bufferedBytes += valBytes + levelPairOverhead
}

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
	if cn.isVariant {
		return re.encodeVariant(cn, val, dl, rl, guard)
	}
	if cn.isUnknown {
		return re.encodeUnknown(cn, val, dl, rl)
	}
	if !val.IsValid() {
		return re.appendNil(cn, dl, rl)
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
			return re.appendNil(cn, dl, rl)
		}
		if err := guard.Enter(val); err != nil {
			return err
		}
		defer guard.Leave(val)
		return re.encodeValue(cn, val.Elem(), dl+1, rl, guard)
	case reflect.Interface:
		if val.IsNil() {
			return re.appendNil(cn, dl, rl)
		}
		return re.encodeValue(cn, val.Elem(), dl, rl, guard)
	case reflect.Struct:
		return re.encodeStruct(cn, val, dl, rl, guard)
	case reflect.Slice:
		if val.Type().Elem().Kind() == reflect.Uint8 {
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
			return re.appendNil(cn, dl, rl)
		}
		if err := guard.Enter(val); err != nil {
			return err
		}
		defer guard.Leave(val)
		return re.encodeValue(cn, val.Elem(), dl+1, rl, guard)
	case reflect.Interface:
		if val.IsNil() {
			return re.appendNil(cn, dl, rl)
		}
		return re.encodeValue(cn, val.Elem(), dl, rl, guard)
	case reflect.Slice:
		if val.Type().Elem().Kind() != reflect.Uint8 {
			return re.encodeSlice(cn, val, dl, rl, guard)
		}
	}
	return re.encodePrimitive(cn, val, dl, rl)
}

func (re *RowEncoder) encodeStruct(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	key := structPlanKey{node: cn, typ: val.Type()}
	plan, ok := re.structPlans[key]
	if !ok {
		plan = buildStructPlan(cn, val.Type())
		re.structPlans[key] = plan
	}
	for i := range plan.fields {
		f := &plan.fields[i]
		fv := val.Field(f.fieldIdx)
		if err := re.encodeStructField(f, fv, dl, rl, guard); err != nil {
			return err
		}
	}
	return nil
}

func (re *RowEncoder) encodeStructField(f *structFieldPlan, fv reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	switch f.fast {
	case fkBool:
		re.appendLeaf(f.node.leafIdx, fv.Bool(), dl, rl, 1)
	case fkInt32:
		re.appendLeaf(f.node.leafIdx, int32(fv.Int()), dl, rl, 4)
	case fkInt64:
		re.appendLeaf(f.node.leafIdx, fv.Int(), dl, rl, 8)
	case fkFloat32:
		re.appendLeaf(f.node.leafIdx, float32(fv.Float()), dl, rl, 4)
	case fkFloat64:
		re.appendLeaf(f.node.leafIdx, fv.Float(), dl, rl, 8)
	case fkString:
		s := fv.String()
		re.appendLeaf(f.node.leafIdx, s, dl, rl, int64(len(s))+4)
	case fkBytes:
		s := string(fv.Bytes())
		re.appendLeaf(f.node.leafIdx, s, dl, rl, int64(len(s))+4)
	case fkPtrBool, fkPtrInt32, fkPtrInt64, fkPtrFloat32, fkPtrFloat64, fkPtrString, fkPtrBytes:
		return re.encodeFastPtrField(f, fv, dl, rl)
	default:
		return re.encodeValue(f.node, fv, dl, rl, guard)
	}
	return nil
}

func (re *RowEncoder) encodeFastPtrField(f *structFieldPlan, fv reflect.Value, dl, rl int32) error {
	if fv.IsNil() {
		return re.appendNil(f.node, dl, rl)
	}
	ev := fv.Elem()
	switch f.fast {
	case fkPtrBool:
		re.appendLeaf(f.node.leafIdx, ev.Bool(), dl+1, rl, 1)
	case fkPtrInt32:
		re.appendLeaf(f.node.leafIdx, int32(ev.Int()), dl+1, rl, 4)
	case fkPtrInt64:
		re.appendLeaf(f.node.leafIdx, ev.Int(), dl+1, rl, 8)
	case fkPtrFloat32:
		re.appendLeaf(f.node.leafIdx, float32(ev.Float()), dl+1, rl, 4)
	case fkPtrFloat64:
		re.appendLeaf(f.node.leafIdx, ev.Float(), dl+1, rl, 8)
	case fkPtrString:
		s := ev.String()
		re.appendLeaf(f.node.leafIdx, s, dl+1, rl, int64(len(s))+4)
	case fkPtrBytes:
		s := string(ev.Bytes())
		re.appendLeaf(f.node.leafIdx, s, dl+1, rl, int64(len(s))+4)
	}
	return nil
}

func (re *RowEncoder) encodeMapStruct(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	if val.Len() == 0 {
		return re.appendNil(cn, dl, rl)
	}
	keyType := val.Type().Key()
	if keyType.Kind() != reflect.String {
		return fmt.Errorf("expected string-keyed map for %s, got %s", cn.exPath, val.Type())
	}
	for _, child := range cn.childrenList {
		kv := child.inNameVal
		if keyType != stringReflectType {
			kv = kv.Convert(keyType)
		}
		mv := val.MapIndex(kv)
		if !mv.IsValid() {
			if err := re.appendNil(child, dl, rl); err != nil {
				return err
			}
			continue
		}
		childDL := dl
		if mv.Kind() == reflect.Interface {
			mv = mv.Elem()
			if mv.IsValid() && !child.isVariant && !child.isRequired {
				childDL++
			}
		}
		if err := re.encodeValue(child, mv, childDL, rl, guard); err != nil {
			return err
		}
	}
	return nil
}

func (re *RowEncoder) encodeSlice(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	elemNode := cn
	rlNow := cn.maxRL
	if !cn.isRepeated {
		if cn.listElem == nil {
			return re.appendNil(cn, dl, rl)
		}
		elemNode = cn.listElem
		rlNow = cn.listElemRL
	}
	ln := val.Len()
	if ln == 0 {
		return re.appendNil(cn, dl, rl)
	}
	for j := range ln {
		ev := val.Index(j)
		if ev.Kind() == reflect.Interface {
			ev = ev.Elem()
		}
		elemRL := rlNow
		if j == 0 {
			elemRL = rl
		}
		if err := re.encodeValue(elemNode, ev, dl+1, elemRL, guard); err != nil {
			return err
		}
	}
	return nil
}

func (re *RowEncoder) encodeMap(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	if val.Len() == 0 {
		return re.appendNil(cn, dl, rl)
	}
	iter := val.MapRange()
	j := 0
	for iter.Next() {
		elemRL := cn.mapKVRL
		if j == 0 {
			elemRL = rl
		}
		if err := re.encodeValue(cn.mapKey, iter.Key(), dl+1, elemRL, guard); err != nil {
			return err
		}
		if err := re.encodeValue(cn.mapVal, iter.Value(), dl+1, elemRL, guard); err != nil {
			return err
		}
		j++
	}
	return nil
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
	if cn.isRepeated && dl < cn.maxDL && val.IsValid() && val.Kind() == reflect.Slice {
		if val.Len() == 0 {
			return re.appendNil(cn, dl, rl)
		}
		return re.encodeSlice(cn, val, dl, rl, guard)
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

func (re *RowEncoder) encodePrimitive(cn *compiledNode, val reflect.Value, dl, rl int32) error {
	var raw any
	if val.IsValid() {
		raw = val.Interface()
	}
	pv, err := types.InterfaceToParquetTypeWithLogical(raw, cn.elem.Type, cn.elem.ConvertedType, cn.elem.LogicalType)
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
