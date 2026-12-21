package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/internal/cycle"
)

func (re *RowEncoder) encodeStruct(cn *compiledNode, val reflect.Value, dl, rl int32, guard *cycle.Guard) error {
	key := structPlanKey{node: cn, typ: val.Type()}
	plan, ok := re.structPlans[key]
	if !ok {
		plan = buildStructPlan(cn, val.Type())
		re.structPlans[key] = plan
	}
	for i := range plan.fields {
		f := &plan.fields[i]
		if f.fieldIdx < 0 {
			if err := re.appendNil(f.node, dl, rl); err != nil {
				return err
			}
			continue
		}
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
		if mv.Kind() == reflect.Interface {
			mv = mv.Elem()
		}
		if err := re.encodeValue(child, mv, dl, rl, guard); err != nil {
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
			return fmt.Errorf("unexpected slice for column %s", cn.exPath)
		}
		elemNode = cn.listElem
		rlNow = cn.listElemRL
	}
	// An element of a REPEATED field already holds its one repeated level. Any other
	// slice descends a schema level, so a slice that holds itself runs out of schema.
	if cn.isRepeated && dl >= cn.maxDL {
		return fmt.Errorf("column [%s]: a REPEATED field takes one level of elements, got %s inside one", cn.exPath, val.Type())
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
	if cn.mapKey == nil || cn.mapVal == nil {
		return fmt.Errorf("unexpected map for column %s", cn.exPath)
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
