package schema

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schematree"
)

type Item struct {
	GoType reflect.Type
	Info   *Tag
}

// expandsGoType reports an item whose Go fields or elements become further schema items, rather than one column or a whole VARIANT.
func expandsGoType(item *Item) bool {
	if item.Info.Type == "VARIANT" {
		return variantUsesStruct(item.GoType)
	}
	switch item.GoType.Kind() {
	case reflect.Struct, reflect.Map:
		return true
	case reflect.Slice:
		return item.Info.RepetitionType == format.FieldRepetitionType_REPEATED || !isByteArrayTag(item.Info)
	}
	return false
}

// isByteArrayTag reports a tag whose type takes a []byte as one value.
func isByteArrayTag(info *Tag) bool {
	return info.Type == "BYTE_ARRAY" || info.Type == "FIXED_LEN_BYTE_ARRAY" || info.Type == "INT96"
}

func NewItem() *Item {
	item := new(Item)
	item.Info = &Tag{}
	return item
}

// NewSchemaHandlerFromStruct builds a schema from a pointer to a tagged struct.
func NewSchemaHandlerFromStruct(obj any) (sh *SchemaHandler, err error) {
	return builder{}.fromStruct(obj)
}

func (b builder) fromStruct(obj any) (*SchemaHandler, error) {
	objType := reflect.TypeOf(obj)
	if objType == nil || objType.Kind() != reflect.Pointer || objType.Elem().Kind() != reflect.Struct {
		return nil, fmt.Errorf("schema object must be a pointer to a struct")
	}
	return b.newSchemaHandlerFromStruct(objType.Elem())
}

// enterItem returns the types enclosing item's children, or an error when item's type already encloses it.
func enterItem(path []reflect.Type, item *Item) ([]reflect.Type, error) {
	// A type written whole, as a leaf or a VARIANT, has no Go fields or elements to recurse into.
	if !expandsGoType(item) {
		return path, nil
	}
	if slices.Contains(path, item.GoType) {
		return nil, fmt.Errorf("field [%s]: recursive type %v", item.Info.InName, item.GoType)
	}
	return append(path[:len(path):len(path)], item.GoType), nil
}

// expandItem adds item's schema elements and pushes the items it contains onto stack.
func (b builder) expandItem(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag, binaryStrings *[]int32) error {
	switch {
	case item.Info.Type == "VARIANT":
		if err := createVariantSchema(item, stack, schemaElements, infos); err != nil {
			return fmt.Errorf("create variant schema for %s: %w", item.Info.InName, err)
		}
	case !expandsGoType(item):
		return b.createLeafSchema(item, schemaElements, infos, binaryStrings)
	case item.GoType.Kind() == reflect.Struct:
		if err := b.createStructSchema(item, stack, schemaElements, infos); err != nil {
			return fmt.Errorf("create struct schema for %s: %w", item.Info.InName, err)
		}
	case item.GoType.Kind() == reflect.Map:
		createMapSchema(item, stack, schemaElements, infos)
	case item.Info.RepetitionType == format.FieldRepetitionType_REPEATED:
		return b.expandRepeated(item, stack, schemaElements, infos, binaryStrings)
	default:
		createListSchema(item, stack, schemaElements, infos)
	}
	return nil
}

func (b builder) newSchemaHandlerFromStruct(ot reflect.Type) (*SchemaHandler, error) {
	item := NewItem()
	item.GoType = ot
	item.Info.InName = common.ParGoRootInName
	item.Info.ExName = common.ParGoRootExName
	item.Info.RepetitionType = format.FieldRepetitionType_REQUIRED

	stack := make([]*Item, 1)
	stack[0] = item
	schemaElements := make([]*format.SchemaElement, 0)
	infos := make([]*Tag, 0)
	var binaryStrings []int32
	// enclosing[i] holds the types expanded around stack[i], so a type that contains itself is caught.
	enclosing := make([][]reflect.Type, 1)

	for len(stack) > 0 {
		ln := len(stack)
		item = stack[ln-1]
		path, err := enterItem(enclosing[ln-1], item)
		if err != nil {
			return nil, err
		}
		stack, enclosing = stack[:ln-1], enclosing[:ln-1]
		pending := len(stack)
		if err := b.expandItem(item, &stack, &schemaElements, &infos, &binaryStrings); err != nil {
			return nil, err
		}
		for range len(stack) - pending {
			enclosing = append(enclosing, path)
		}
	}

	res := &SchemaHandler{SchemaElements: schemaElements, Infos: infos}
	res.setPaths()
	for _, idx := range binaryStrings {
		if IsBinaryValue(res, idx) {
			return nil, fmt.Errorf("field [%s]: %s does not accept string, use []byte", infos[idx].InName, schemaElements[idx].GetType())
		}
	}
	if err := res.ValidateUniqueNames(); err != nil {
		return nil, fmt.Errorf("validate column names: %w", err)
	}
	return res, nil
}

// ValidateIntegerKind rejects platform-sized integer kinds used as Parquet row fields.
func ValidateIntegerKind(kind reflect.Kind) error {
	switch kind {
	case reflect.Int, reflect.Uint, reflect.Uintptr:
		return fmt.Errorf("unsupported %s field: use a fixed-width integer type", kind)
	}
	return nil
}

// expandRepeated adds the element of a REPEATED field, which holds one level of non-null values.
func (b builder) expandRepeated(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag, binaryStrings *[]int32) error {
	// The encoder writes a []uint8 as one byte array, but each *uint8 of a []*uint8 as its own value.
	if item.GoType.Elem().Kind() == reflect.Uint8 {
		return fmt.Errorf("field [%s]: []byte is one value, but a REPEATED field takes a slice of values", item.Info.InName)
	}
	// An element is never null, so a pointer element stands for the value it points to.
	elem, err := pointee(item.Info.InName, item.GoType.Elem())
	if err != nil {
		return err
	}
	newItem := &Item{GoType: elem, Info: item.Info}
	if elem.Kind() != reflect.Slice {
		*stack = append(*stack, newItem)
		return nil
	}
	if elem.Elem().Kind() != reflect.Uint8 || !isByteArrayTag(item.Info) {
		return fmt.Errorf("field [%s]: a REPEATED field takes one level of elements, not %v", item.Info.InName, item.GoType)
	}
	// Each []byte is one byte-array value rather than another REPEATED level.
	return b.createLeafSchema(newItem, schemaElements, infos, binaryStrings)
}

// pointee returns the type t points to through any number of pointers.
func pointee(name string, t reflect.Type) (reflect.Type, error) {
	// type P *P never stops being a pointer.
	for seen := map[reflect.Type]bool{}; t.Kind() == reflect.Pointer; t = t.Elem() {
		if seen[t] {
			return nil, fmt.Errorf("field [%s]: %v points to itself", name, t)
		}
		seen[t] = true
	}
	return t, nil
}

// createLeafSchema adds a primitive column.
func (b builder) createLeafSchema(item *Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag, binaryStrings *[]int32) error {
	// A pointer chain such as **int32 reaches here still behind a pointer.
	leaf, err := pointee(item.Info.InName, item.GoType)
	if err != nil {
		return err
	}
	if err := ValidateIntegerKind(leaf.Kind()); err != nil {
		return fmt.Errorf("field [%s]: %w", item.Info.InName, err)
	}
	schema, err := b.element(item.Info)
	if err != nil {
		return fmt.Errorf("create schema from tag map: %w", err)
	}
	if leaf.Kind() == reflect.String && IsBinary(schema) {
		*binaryStrings = append(*binaryStrings, int32(len(*schemaElements)))
	}
	*schemaElements = append(*schemaElements, schema)
	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)
	return nil
}

// NewSchemaHandlerFromSchemaList checks tree completeness and builds a handler; physical/group compatibility is not checked.
func NewSchemaHandlerFromSchemaList(schemas []*format.SchemaElement) (*SchemaHandler, error) {
	if err := schematree.Validate(schemas); err != nil {
		return nil, err
	}
	return newSchemaHandlerFromSchemaList(schemas), nil
}

func newSchemaHandlerFromSchemaList(schemas []*format.SchemaElement) *SchemaHandler {
	schemaHandler := &SchemaHandler{SchemaElements: schemas, Infos: make([]*Tag, len(schemas))}
	for i, element := range schemas {
		name := element.GetName()
		schemaHandler.Infos[i] = &Tag{
			InName: StringToVariableName(name),
			ExName: name,
		}
	}
	schemaHandler.childrenMap = schemaHandler.buildChildrenMap()
	schemaHandler.normalizeListWrapperNames()
	schemaHandler.normalizeMapNames()
	// Normalized fields are an only child or a MAP's key and value, so their names stay reserved.
	for _, siblings := range schemaHandler.childrenMap {
		schemaHandler.disambiguateSiblingNames(siblings)
	}
	schemaHandler.setPaths()
	return schemaHandler
}

// newSchemaHandlerFromTags builds a handler whose paths all follow the given tags.
func newSchemaHandlerFromTags(schemas []*format.SchemaElement, infos []*Tag) *SchemaHandler {
	// JSON rows match keys, and GetTypes names exported struct fields, in StringToVariableName
	// form, so an explicit inname in a JSON or CSV schema takes that form too.
	for _, info := range infos {
		info.InName = StringToVariableName(info.InName)
	}
	sh := &SchemaHandler{SchemaElements: schemas, Infos: infos}
	sh.childrenMap = sh.buildChildrenMap()
	// LIST and MAP levels take the internal names they get when the file is read back.
	sh.normalizeListWrapperNames()
	sh.normalizeMapNames()
	// As in a struct schema, elements carry internal names until the writer renames them.
	for i, info := range infos {
		schemas[i].Name = info.InName
	}
	sh.setPaths()
	return sh
}

// setPaths derives the path maps, value columns and groups from Infos.
func (sh *SchemaHandler) setPaths() {
	sh.MapIndex = make(map[string]int32)
	sh.IndexMap = make(map[int32]string)
	// use DFS get path of schema
	ln := int32(len(sh.SchemaElements))
	var pos int32 = 0
	stack := make([][2]int32, 0) // stack item[0]: index of schemas; item[1]: numChildren
	for pos < ln || len(stack) > 0 {
		// pos < ln guards against malformed schemas whose declared child counts
		// exceed the number of elements, which would otherwise index out of range.
		if pos < ln && (len(stack) == 0 || stack[len(stack)-1][1] > 0) {
			if len(stack) > 0 {
				stack[len(stack)-1][1]--
			}
			item := [2]int32{pos, sh.SchemaElements[pos].GetNumChildren()}
			stack = append(stack, item)
			pos++
		} else {
			path := make([]string, 0)
			for i := range len(stack) {
				path = append(path, sh.Infos[stack[i][0]].InName)
			}
			topPos := stack[len(stack)-1][0]
			sh.MapIndex[common.PathToStr(path)] = topPos
			sh.IndexMap[topPos] = common.PathToStr(path)
			stack = stack[:len(stack)-1]
		}
	}
	sh.setPathMap()
	sh.setValueColumns()
	sh.indexGroups()
	sh.CreateInExMap()
}

// disambiguateSiblingNames reserves existing field names before assigning suffixes to collisions.
func (sh *SchemaHandler) disambiguateSiblingNames(siblings []int32) {
	if len(siblings) < 2 {
		return
	}
	owners := make(map[string]int32, len(siblings))
	for _, idx := range siblings {
		info := sh.Infos[idx]
		owner, exists := owners[info.InName]
		switch {
		case !exists:
			owners[info.InName] = idx
		case info.InName == info.ExName && owner >= 0:
			// Reserve a repeated file spelling so every matching field gets a suffix.
			if sh.Infos[owner].ExName == info.ExName {
				owners[info.InName] = -1
			} else {
				owners[info.InName] = idx
			}
		}
	}
	if len(owners) == len(siblings) {
		return
	}
	nextSuffix := make(map[string]int)
	for _, idx := range siblings {
		info := sh.Infos[idx]
		base := info.InName
		if owners[base] == idx {
			continue
		}
		for {
			nextSuffix[base]++
			name := base + "_" + strconv.Itoa(nextSuffix[base])
			if _, used := owners[name]; !used {
				owners[name] = idx
				info.InName = name
				break
			}
		}
	}
}

// normalizeListWrapperNames gives three-level LIST wrappers the internal names List and Element.
func (sh *SchemaHandler) normalizeListWrapperNames() {
	// Writers may name the wrapper and element anything (Athena uses bag and
	// array_element); keeping their external names lets footer paths still resolve.
	for idx := range sh.SchemaElements {
		if wrapperIdx, ok := sh.listWrapperIndex(int32(idx), sh.childrenMap); ok {
			sh.Infos[wrapperIdx].InName = "List"
			sh.Infos[sh.childrenMap[wrapperIdx][0]].InName = "Element"
		}
	}
}

// IsListWrapper reports whether the element at idx is the repeated group of a three-level LIST.
func (sh *SchemaHandler) IsListWrapper(idx int32) bool {
	parentIdx, children, ok := sh.parentOf(idx)
	if !ok {
		return false
	}
	wrapperIdx, ok := sh.listWrapperIndex(parentIdx, children)
	return ok && wrapperIdx == idx
}

// parentOf returns the parent of the element at idx and the children map to look it up in.
func (sh *SchemaHandler) parentOf(idx int32) (int32, [][]int32, bool) {
	if idx <= 0 || int(idx) >= len(sh.SchemaElements) {
		return 0, nil, false
	}
	path := common.StrToPath(sh.IndexMap[idx])
	parentIdx, ok := sh.MapIndex[common.PathToStr(path[:len(path)-1])]
	if !ok {
		return 0, nil, false
	}
	return parentIdx, sh.children(), true
}

// children returns the cached children map, or builds one, which keeps concurrent readers safe when none is cached.
func (sh *SchemaHandler) children() [][]int32 {
	if sh.childrenMap != nil {
		return sh.childrenMap
	}
	return sh.buildChildrenMap()
}

// fileName returns the element's name in the file, which a handler built from tags keeps only in its tag.
func (sh *SchemaHandler) fileName(idx int32) string {
	if int(idx) < len(sh.Infos) && sh.Infos[idx] != nil {
		return sh.Infos[idx].ExName
	}
	return sh.SchemaElements[idx].GetName()
}

// listWrapperIndex returns the repeated wrapper of the LIST group at idx, if the group has one.
func (sh *SchemaHandler) listWrapperIndex(idx int32, children [][]int32) (int32, bool) {
	elem := sh.SchemaElements[idx]
	if !IsListAnnotated(elem) || len(children[idx]) != 1 {
		return 0, false
	}
	wrapperIdx := children[idx][0]
	wrapper := sh.SchemaElements[wrapperIdx]
	if wrapper.GetRepetitionType() != format.FieldRepetitionType_REPEATED || len(children[wrapperIdx]) != 1 {
		return 0, false
	}
	// The spec's backward-compatibility rules make the repeated group the element
	// itself when its only field is repeated or when it is named array or <list>_tuple.
	if sh.SchemaElements[children[wrapperIdx][0]].GetRepetitionType() == format.FieldRepetitionType_REPEATED ||
		sh.fileName(wrapperIdx) == "array" || sh.fileName(wrapperIdx) == sh.fileName(idx)+"_tuple" {
		return 0, false
	}
	return wrapperIdx, true
}
