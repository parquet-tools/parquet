package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/annotation"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
)

type compiledNode struct {
	idx             int32
	inName          string
	inNameVal       reflect.Value
	path            string
	exPath          string
	elem            *format.SchemaElement
	isGroup         bool
	isRequired      bool
	isOptional      bool
	isRepeated      bool
	isVariant       bool
	isUnknown       bool
	isMapStruct     bool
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

func compileSchema(sh *schema.SchemaHandler) (*compiledNode, []string, []*layout.Table, []*compiledNode, error) {
	if sh == nil || len(sh.SchemaElements) == 0 {
		return nil, nil, nil, nil, fmt.Errorf("schema handler is empty")
	}

	var (
		paths  []string
		tables []*layout.Table
		byPath = make(map[string]int)
	)
	for i := range len(sh.SchemaElements) {
		if isGroup(sh, int32(i)) {
			continue
		}
		pathStr := sh.IndexMap[int32(i)]
		tbl, err := newLeafTable(sh, int32(i), pathStr, 0)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		byPath[pathStr] = len(tables)
		paths = append(paths, pathStr)
		tables = append(tables, tbl)
	}

	leafNodes := make([]*compiledNode, len(tables))
	root, err := compilePathNode(sh, sh.PathMap, sh.GetRootInName(), byPath, leafNodes)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return root, paths, tables, leafNodes, nil
}

func newLeafTable(sh *schema.SchemaHandler, idx int32, pathStr string, capHint int) (*layout.Table, error) {
	se := sh.SchemaElements[idx]
	table := layout.NewEmptyTable()
	table.Path = common.StrToPath(pathStr)
	var err error
	if table.MaxDefinitionLevel, err = sh.MaxDefinitionLevel(table.Path); err != nil {
		return nil, fmt.Errorf("max definition level for %v: %w", columnpath.FromInternal(sh.InPathToExPath, pathStr), err)
	}
	if table.MaxRepetitionLevel, err = sh.MaxRepetitionLevel(table.Path); err != nil {
		return nil, fmt.Errorf("max repetition level for %v: %w", columnpath.FromInternal(sh.InPathToExPath, pathStr), err)
	}
	table.RepetitionType = se.GetRepetitionType()
	table.Schema = se
	table.Info = sh.Infos[idx]
	if capHint > 0 {
		table.Values = make([]any, 0, capHint)
		table.DefinitionLevels = make([]int32, 0, capHint)
		table.RepetitionLevels = make([]int32, 0, capHint)
	}
	return table, nil
}

func compilePathNode(sh *schema.SchemaHandler, pm *schema.PathMapType, inName string, leafByPath map[string]int, leafNodes []*compiledNode) (*compiledNode, error) {
	idx := sh.MapIndex[pm.Path]
	se := sh.SchemaElements[idx]
	pathParts := common.StrToPath(pm.Path)
	maxDL, err := sh.MaxDefinitionLevel(pathParts)
	if err != nil {
		return nil, fmt.Errorf("max definition level for %s: %w", columnpath.FromInternal(sh.InPathToExPath, pm.Path), err)
	}
	maxRL, err := sh.MaxRepetitionLevel(pathParts)
	if err != nil {
		return nil, fmt.Errorf("max repetition level for %s: %w", columnpath.FromInternal(sh.InPathToExPath, pm.Path), err)
	}

	cn := &compiledNode{
		idx:             idx,
		inName:          inName,
		inNameVal:       reflect.ValueOf(inName),
		path:            pm.Path,
		exPath:          columnpath.FromInternal(sh.InPathToExPath, pm.Path),
		elem:            se,
		isGroup:         isGroup(sh, idx),
		isRequired:      se.GetRepetitionType() == format.FieldRepetitionType_REQUIRED,
		isOptional:      se.GetRepetitionType() == format.FieldRepetitionType_OPTIONAL,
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
		cn.leafIdx = leafByPath[pm.Path]
		cn.childLeaves = []int{cn.leafIdx}
		leafNodes[cn.leafIdx] = cn
		return cn, nil
	}

	if len(pm.Children) > 0 {
		cn.children = make(map[string]*compiledNode, len(pm.Children))
		cn.childrenList = make([]*compiledNode, 0, len(pm.Children))
		for name, childPM := range pm.Children {
			child, err := compilePathNode(sh, childPM, name, leafByPath, leafNodes)
			if err != nil {
				return nil, err
			}
			cn.children[name] = child
			cn.childrenList = append(cn.childrenList, child)
			cn.childLeaves = append(cn.childLeaves, child.childLeaves...)
		}
	}

	if !cn.isRepeated {
		if listChild := cn.children["List"]; listChild != nil {
			if elemChild := listChild.children["Element"]; elemChild != nil {
				cn.listElem = elemChild
				cn.listElemRL = elemChild.maxRL
			}
		}
	}
	if kvChild := cn.children["Key_value"]; kvChild != nil {
		cn.mapKVRL = kvChild.maxRL
		cn.mapKey = kvChild.children["Key"]
		cn.mapVal = kvChild.children["Value"]
	}
	if cn.isVariant {
		if metaChild := cn.children["Metadata"]; metaChild != nil {
			cn.variantMetaLeaf = metaChild.leafIdx
		}
		if valChild := cn.children["Value"]; valChild != nil {
			cn.variantValLeaf = valChild.leafIdx
		}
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
	n := typ.NumField()
	fields := make([]structFieldPlan, 0, len(cn.children))
	for i := range n {
		tf := typ.Field(i)
		child, ok := cn.children[tf.Name]
		if !ok {
			continue
		}
		fields = append(fields, structFieldPlan{
			fieldIdx: i,
			node:     child,
			fast:     classifyFastField(child, tf.Type),
		})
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
		if ft.Kind() == reflect.String {
			return pickFastKind(isPtr, fkString, fkPtrString)
		}
		if ft.Kind() == reflect.Slice && ft.Elem().Kind() == reflect.Uint8 {
			return pickFastKind(isPtr, fkBytes, fkPtrBytes)
		}
	}
	return fkGeneric
}
