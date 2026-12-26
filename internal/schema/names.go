package schema

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/perr"
)

// sharedName marks a file name that several siblings carry.
const sharedName = -1

// indexNames records each element's parent and each group's children by file name.
func (sh *SchemaHandler) indexNames() {
	if sh.childrenMap == nil {
		sh.childrenMap = sh.buildChildrenMap()
	}
	sh.parents = make([]int32, len(sh.SchemaElements))
	sh.childNames = make([]map[string]int32, len(sh.SchemaElements))
	sh.childGoNames = make([]map[string]int32, len(sh.SchemaElements))
	for i := range sh.parents {
		sh.parents[i] = -1
	}
	for parent, children := range sh.childrenMap {
		if len(children) == 0 {
			continue
		}
		names := make(map[string]int32, len(children))
		goNames := make(map[string]int32, len(children))
		for _, child := range children {
			sh.parents[child] = int32(parent)
			if int(child) >= len(sh.Infos) || sh.Infos[child] == nil {
				continue
			}
			goNames[sh.Infos[child].InName] = child
			name := sh.Infos[child].ExName
			if _, shared := names[name]; shared {
				names[name] = sharedName
			} else {
				names[name] = child
			}
		}
		sh.childNames[parent] = names
		sh.childGoNames[parent] = goNames
	}
	sh.indexLeaves()
}

// ColumnPath returns the file path of the element at index, empty for the root and nil for no element.
func ColumnPath(sh *SchemaHandler, index int32) columnpath.Path {
	if sh == nil || index < 0 || int(index) >= len(sh.parents) || int(index) >= len(sh.Infos) {
		return nil
	}
	depth := 0
	i := index
	for ; i > 0; i = sh.parents[i] {
		depth++
	}
	if i != 0 {
		return nil
	}
	path := make(columnpath.Path, depth)
	for i := index; i > 0; i = sh.parents[i] {
		depth--
		if sh.Infos[i] == nil {
			return nil
		}
		path[depth] = sh.Infos[i].ExName
	}
	return path
}

// Lookup returns the index of the element at path, walking the schema by file names; an empty path is the root.
func Lookup(sh *SchemaHandler, path columnpath.Path) (int32, error) {
	return lookup(sh, path, false)
}

// LookupLeaf returns the index of the leaf column at path, ignoring groups that share the path.
func LookupLeaf(sh *SchemaHandler, path columnpath.Path) (int32, error) {
	return lookup(sh, path, true)
}

// IsLeaf reports whether the element at index is a column; the root is a group even when it has no children.
func IsLeaf(sh *SchemaHandler, index int32) bool {
	return sh != nil && index >= 0 && int(index) < len(sh.SchemaElements) && sh.SchemaElements[index] != nil && sh.isLeaf(index)
}

func lookup(sh *SchemaHandler, path columnpath.Path, leafOnly bool) (int32, error) {
	if sh == nil || len(sh.childNames) == 0 {
		return -1, fmt.Errorf("column %s not found", path)
	}
	index := int32(0)
	for i, name := range path {
		child, ok := sh.childNames[index][name]
		switch {
		case !ok:
			return -1, fmt.Errorf("column %s not found", path)
		case child == sharedName:
			return sh.lookupShared(index, path, i, leafOnly)
		}
		index = child
	}
	if leafOnly && !IsLeaf(sh, index) {
		return -1, fmt.Errorf("column %s is not a leaf column", path)
	}
	return index, nil
}

// lookupShared finishes a lookup from parent, where several children carry path[i], following each of them;
// the path is ambiguous only if several elements remain at its end.
func (sh *SchemaHandler) lookupShared(parent int32, path columnpath.Path, i int, leafOnly bool) (int32, error) {
	found := []int32{parent}
	for _, name := range path[i:] {
		var next []int32
		for _, index := range found {
			next = sh.appendChildren(next, index, name)
		}
		found = next
	}
	elements := len(found)
	if leafOnly {
		found = slices.DeleteFunc(found, func(index int32) bool { return !IsLeaf(sh, index) })
	}
	switch {
	case len(found) == 1:
		return found[0], nil
	case len(found) > 1:
		return -1, perr.Errorf(perr.ErrSchemaMismatch, "column %s matches several file columns", path)
	case elements > 0:
		return -1, fmt.Errorf("column %s is not a leaf column", path)
	default:
		return -1, fmt.Errorf("column %s not found", path)
	}
}

// appendChildren appends the children of parent that carry name to dst.
func (sh *SchemaHandler) appendChildren(dst []int32, parent int32, name string) []int32 {
	switch child, ok := sh.childNames[parent][name]; {
	case !ok:
		return dst
	case child != sharedName:
		return append(dst, child)
	}
	for _, child := range sh.childrenMap[parent] {
		if int(child) < len(sh.Infos) && sh.Infos[child] != nil && sh.Infos[child].ExName == name {
			dst = append(dst, child)
		}
	}
	return dst
}

// Display formats the element at index by its file names, naming the root by its own.
func Display(sh *SchemaHandler, index int32) string {
	if index == 0 && sh != nil && len(sh.Infos) > 0 && sh.Infos[0] != nil {
		return columnpath.Format([]string{sh.Infos[0].ExName})
	}
	return ColumnPath(sh, index).String()
}

// JSONKeyTag is the struct tag that gives an inferred field its exact JSON key, which a json tag cannot always spell.
const JSONKeyTag = "jsonkey"

// jsonKeyTags returns the tags of an inferred field with this key, adding a JSONKeyTag only where its json tag misreads it.
func jsonKeyTags(key string) reflect.StructTag {
	tags := "json:" + strconv.Quote(key)
	// A json tag reads the name before a comma, and an empty name or "-" as the Go field name or "skip".
	if key == "" || key == "-" || strings.Contains(key, ",") {
		tags += " " + JSONKeyTag + ":" + strconv.Quote(key)
	}
	return reflect.StructTag(tags)
}

// jsonKeys returns each sibling's file name, suffixing a later repeat with the first number no sibling's name uses.
func (sh *SchemaHandler) jsonKeys(siblings []int32) []string {
	keys := make([]string, len(siblings))
	taken := make(map[string]bool, len(siblings))
	for _, idx := range siblings {
		taken[sh.Infos[idx].ExName] = true
	}
	first, next := make(map[string]bool, len(siblings)), map[string]int{}
	for i, idx := range siblings {
		name := sh.Infos[idx].ExName
		keys[i] = name
		if !first[name] {
			first[name] = true
			continue
		}
		for taken[keys[i]] {
			next[name]++
			keys[i] = name + "_" + strconv.Itoa(next[name])
		}
		taken[keys[i]] = true
	}
	return keys
}

// Children returns the indexes of the children of the element at index.
func Children(sh *SchemaHandler, index int32) []int32 {
	if sh == nil || index < 0 || int(index) >= len(sh.childrenMap) {
		return nil
	}
	return sh.childrenMap[index]
}

// Ancestry returns the indexes of the elements from the root down to index, or nil for no element.
func Ancestry(sh *SchemaHandler, index int32) []int32 {
	if sh == nil || index < 0 || int(index) >= len(sh.parents) {
		return nil
	}
	depth := 0
	for i := index; i >= 0; i = sh.parents[i] {
		depth++
	}
	chain := make([]int32, depth)
	for i := index; i >= 0; i = sh.parents[i] {
		depth--
		chain[depth] = i
	}
	return chain
}

// GoChild returns the child of the group at index whose Go name, the struct field it binds to, is name.
func GoChild(sh *SchemaHandler, index int32, name string) (int32, bool) {
	if sh == nil || index < 0 || int(index) >= len(sh.childGoNames) {
		return -1, false
	}
	child, ok := sh.childGoNames[index][name]
	return child, ok
}

// Parent returns the index of the parent of the element at index, or -1 for the root or no element.
func Parent(sh *SchemaHandler, index int32) int32 {
	if sh == nil || index < 0 || int(index) >= len(sh.parents) {
		return -1
	}
	return sh.parents[index]
}
