package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/annotation"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
)

type compiledNode struct {
	idx             int32
	inName          string
	inNameVal       reflect.Value
	exPath          string
	elem            *format.SchemaElement
	isGroup         bool
	isRequired      bool
	isRepeated      bool
	isVariant       bool
	isUnknown       bool
	isMapStruct     bool
	binaryValue     bool
	leafIdx         int
	childLeaves     []int
	maxDL           int32
	maxRL           int32
	listElem        *compiledNode
	listElemRL      int32
	mapKey          *compiledNode
	mapVal          *compiledNode
	mapKVRL         int32
	variantMetaLeaf int
	variantValLeaf  int
	fixedWidth      int
	plainDirectInt  bool
	children        map[string]*compiledNode
	childrenList    []*compiledNode
}

type fastFieldKind uint8

const (
	fkGeneric fastFieldKind = iota
	fkBool
	fkInt32
	fkInt64
	fkFloat32
	fkFloat64
	fkString
	fkBytes
	fkPtrBool
	fkPtrInt32
	fkPtrInt64
	fkPtrFloat32
	fkPtrFloat64
	fkPtrString
	fkPtrBytes
)

type structFieldPlan struct {
	fieldIdx int
	node     *compiledNode
	fast     fastFieldKind
}

type structPlan struct {
	fields []structFieldPlan
}

type structPlanKey struct {
	node *compiledNode
	typ  reflect.Type
}

func compileSchema(sh *schema.SchemaHandler) (*compiledNode, []*layout.Table, []*compiledNode, error) {
	if sh == nil || len(sh.SchemaElements) == 0 {
		return nil, nil, nil, fmt.Errorf("schema handler is empty")
	}
	leaves := schema.Leaves(sh)
	tables := make([]*layout.Table, len(leaves))
	for i, idx := range leaves {
		tables[i] = newLeafTable(sh, idx)
	}
	leafNodes := make([]*compiledNode, len(tables))
	root, err := compileNode(sh, 0, leafNodes)
	if err != nil {
		return nil, nil, nil, err
	}
	return root, tables, leafNodes, nil
}

func newLeafTable(sh *schema.SchemaHandler, idx int32) *layout.Table {
	se := sh.SchemaElements[idx]
	table := layout.NewEmptyTable()
	table.Path = schema.ColumnPath(sh, idx)
	table.MaxDefinitionLevel, table.MaxRepetitionLevel = schema.MaxLevels(sh, idx)
	table.RepetitionType = se.GetRepetitionType()
	table.Schema = se
	table.Info = sh.Infos[idx]
	return table
}

// compileNode compiles the element at idx and its subtree; struct fields bind to it by its Go name.
func compileNode(sh *schema.SchemaHandler, idx int32, leafNodes []*compiledNode) (*compiledNode, error) {
	if sh.SchemaElements[idx] == nil || sh.Infos[idx] == nil {
		return nil, fmt.Errorf("no schema element at index %d", idx)
	}
	se, inName := sh.SchemaElements[idx], sh.Infos[idx].InName
	maxDL, maxRL := schema.MaxLevels(sh, idx)
	cn := &compiledNode{
		idx:             idx,
		inName:          inName,
		inNameVal:       reflect.ValueOf(inName),
		exPath:          schema.Display(sh, idx),
		elem:            se,
		binaryValue:     schema.IsBinaryValue(sh, idx),
		isGroup:         isGroup(sh, idx),
		isRequired:      se.GetRepetitionType() == format.FieldRepetitionType_REQUIRED,
		isRepeated:      se.GetRepetitionType() == format.FieldRepetitionType_REPEATED,
		isVariant:       se.LogicalType != nil && se.LogicalType.VARIANT != nil,
		isUnknown:       se.LogicalType != nil && se.LogicalType.UNKNOWN != nil,
		isMapStruct:     !se.IsSetConvertedType(),
		leafIdx:         -1,
		maxDL:           maxDL,
		maxRL:           maxRL,
		variantMetaLeaf: -1,
		variantValLeaf:  -1,
		fixedWidth:      leafFixedWidth(se),
		plainDirectInt:  isPlainDirectInt(se),
	}

	if !cn.isGroup {
		cn.leafIdx = schema.LeafOrdinal(sh, idx)
		if cn.leafIdx < 0 {
			return nil, fmt.Errorf("missing leaf table for %s", cn.exPath)
		}
		cn.childLeaves = []int{cn.leafIdx}
		leafNodes[cn.leafIdx] = cn
		return cn, nil
	}

	children := schema.Children(sh, idx)
	if len(children) > 0 {
		cn.children = make(map[string]*compiledNode, len(children))
		cn.childrenList = make([]*compiledNode, 0, len(children))
		for _, childIdx := range children {
			child, err := compileNode(sh, childIdx, leafNodes)
			if err != nil {
				return nil, err
			}
			cn.children[child.inName] = child
			cn.childrenList = append(cn.childrenList, child)
			cn.childLeaves = append(cn.childLeaves, child.childLeaves...)
		}
	}

	if _, ok := schema.ListElement(sh, idx); ok && !cn.isRepeated {
		cn.listElem = cn.childrenList[0].childrenList[0]
		cn.listElemRL = cn.listElem.maxRL
	}
	// A MAP binds its key and value only when it has both; a key alone reads as its group.
	if _, ok := schema.MapField(sh, idx, 1); ok {
		kv := cn.childrenList[0]
		cn.mapKVRL = kv.maxRL
		cn.mapKey, cn.mapVal = kv.childrenList[0], kv.childrenList[1]
	}
	if info := schema.VariantInfo(sh, idx); cn.isVariant && info != nil {
		cn.variantMetaLeaf = schema.LeafOrdinal(sh, info.MetadataIdx)
		cn.variantValLeaf = schema.LeafOrdinal(sh, info.ValueIdx)
	}
	return cn, nil
}

func leafFixedWidth(se *format.SchemaElement) int {
	if se == nil || se.Type == nil {
		return 0
	}
	switch *se.Type {
	case format.Type_FIXED_LEN_BYTE_ARRAY:
		return int(se.GetTypeLength())
	case format.Type_INT96:
		return 12
	default:
		return 0
	}
}

func isPlainDirectInt(se *format.SchemaElement) bool {
	if se == nil || se.Type == nil {
		return false
	}
	if *se.Type != format.Type_INT32 && *se.Type != format.Type_INT64 {
		return false
	}
	if annotation.UnsignedWidth(se.ConvertedType, se.LogicalType) > 0 {
		return false
	}
	if se.LogicalType != nil && se.LogicalType.IsSetINTEGER() {
		bw := se.LogicalType.INTEGER.BitWidth
		if (*se.Type == format.Type_INT32 && bw < 32) || (*se.Type == format.Type_INT64 && bw < 64) {
			return false
		}
	}
	if se.ConvertedType != nil {
		switch *se.ConvertedType {
		case format.ConvertedType_INT_8, format.ConvertedType_INT_16:
			return false
		}
	}
	return true
}

func buildStructPlan(cn *compiledNode, typ reflect.Type) *structPlan {
	fields := make([]structFieldPlan, 0, len(cn.children))
	for _, child := range cn.childrenList {
		field := structFieldPlan{fieldIdx: -1, node: child}
		if tf, ok := typ.FieldByName(child.inName); ok && tf.IsExported() && len(tf.Index) == 1 {
			field.fieldIdx = tf.Index[0]
			field.fast = classifyFastField(child, tf.Type)
		}
		fields = append(fields, field)
	}
	return &structPlan{fields: fields}
}

func pickFastKind(isPtr bool, direct, ptr fastFieldKind) fastFieldKind {
	if isPtr {
		return ptr
	}
	return direct
}

func classifyFastField(cn *compiledNode, ft reflect.Type) fastFieldKind {
	if cn.isGroup || cn.isUnknown || cn.isVariant || cn.elem.Type == nil || cn.fixedWidth > 0 {
		return fkGeneric
	}
	isPtr := ft.Kind() == reflect.Pointer
	// The fast paths write a pointer at its OPTIONAL level and any other value as REQUIRED.
	if cn.isRepeated || isPtr == cn.isRequired {
		return fkGeneric
	}
	if isPtr {
		ft = ft.Elem()
	}
	switch *cn.elem.Type {
	case format.Type_BOOLEAN:
		if ft.Kind() == reflect.Bool {
			return pickFastKind(isPtr, fkBool, fkPtrBool)
		}
	case format.Type_INT32:
		if cn.plainDirectInt && ft.Kind() == reflect.Int32 {
			return pickFastKind(isPtr, fkInt32, fkPtrInt32)
		}
	case format.Type_INT64:
		if cn.plainDirectInt && ft.Kind() == reflect.Int64 {
			return pickFastKind(isPtr, fkInt64, fkPtrInt64)
		}
	case format.Type_FLOAT:
		if ft.Kind() == reflect.Float32 {
			return pickFastKind(isPtr, fkFloat32, fkPtrFloat32)
		}
	case format.Type_DOUBLE:
		if ft.Kind() == reflect.Float64 {
			return pickFastKind(isPtr, fkFloat64, fkPtrFloat64)
		}
	case format.Type_BYTE_ARRAY:
		if ft.Kind() == reflect.String && schema.IsText(cn.elem) {
			return pickFastKind(isPtr, fkString, fkPtrString)
		}
		if ft.Kind() == reflect.Slice && ft.Elem().Kind() == reflect.Uint8 {
			return pickFastKind(isPtr, fkBytes, fkPtrBytes)
		}
	}
	return fkGeneric
}

// presentDL is the level a present value reaches at cn: only an OPTIONAL node adds one.
func (cn *compiledNode) presentDL(dl int32) int32 {
	if cn.isRequired || cn.isRepeated {
		return dl
	}
	return dl + 1
}
