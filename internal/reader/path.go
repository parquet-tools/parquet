package reader

import (
	"slices"
	"strings"

	"github.com/parquet-tools/parquet/internal/schema"
)

// schemaPaths finds the elements of a schema by file path, indexing names by lower case on first use.
type schemaPaths struct {
	sh *schema.SchemaHandler
	// folded maps each group's lower-case child names to the children that carry them.
	folded []map[string][]int32
}

// lookup returns the element at path, or with caseInsensitive the one that path names when case is ignored.
func (p *schemaPaths) lookup(path []string, caseInsensitive bool) (int32, bool) {
	if p.sh == nil {
		return -1, false
	}
	if index, err := schema.Lookup(p.sh, path); err == nil {
		return index, true
	}
	if !caseInsensitive {
		return -1, false
	}
	return p.lookupFolded(path, false)
}

// lookupFolded returns the element, a leaf with leavesOnly, that path names when case is ignored, if exactly one does.
func (p *schemaPaths) lookupFolded(path []string, leavesOnly bool) (int32, bool) {
	matches := p.foldedMatches(path, leavesOnly)
	if len(matches) != 1 {
		return -1, false
	}
	return matches[0], true
}

// foldedMatches returns the elements, leaves with leavesOnly, whose file paths equal path when case is ignored.
func (p *schemaPaths) foldedMatches(path []string, leavesOnly bool) []int32 {
	if p.sh == nil || len(p.sh.SchemaElements) == 0 {
		return nil
	}
	if p.folded == nil {
		p.folded = make([]map[string][]int32, len(p.sh.SchemaElements))
		for parent := range p.folded {
			for _, child := range schema.Children(p.sh, int32(parent)) {
				if p.folded[parent] == nil {
					p.folded[parent] = make(map[string][]int32)
				}
				if info := p.sh.Infos[child]; info != nil {
					name := strings.ToLower(info.ExName)
					p.folded[parent][name] = append(p.folded[parent][name], child)
				}
			}
		}
	}
	current := []int32{0}
	for _, name := range path {
		name = strings.ToLower(name)
		var next []int32
		for _, index := range current {
			next = append(next, p.folded[index][name]...)
		}
		current = next
	}
	if leavesOnly {
		current = slices.DeleteFunc(current, func(index int32) bool { return !schema.IsLeaf(p.sh, index) })
	}
	return current
}

// childPath returns path extended by name, leaving path's backing array alone.
func childPath(path []string, name string) []string {
	return append(slices.Clip(path), name)
}

// pathMatch ranks how a footer path matched a reader leaf, closest first.
type pathMatch int

const (
	matchPrimary pathMatch = iota // the exact file names
	matchLoose                    // case-folded, or a LIST or MAP under other names
	matchNone
)

// columnPathToIndex maps a footer column path to the leaf of sh it reads, or -1; fileSchema, when
// set, lets LIST and MAP levels match under other names.
func columnPathToIndex(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path []string, caseInsensitive bool) int32 {
	index, _ := newColumnResolver(sh, fileSchema, caseInsensitive).resolve(path)
	return index
}

// columnResolver maps rootless footer column paths to a reader schema.
type columnResolver struct {
	reader, file    schemaPaths // file is filled on first use
	fileSchema      func() *schema.SchemaHandler
	caseInsensitive bool
}

func newColumnResolver(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, caseInsensitive bool) *columnResolver {
	return &columnResolver{reader: schemaPaths{sh: sh}, fileSchema: fileSchema, caseInsensitive: caseInsensitive}
}

// resolve maps path to the leaf of the reader schema it reads and says how it matched, or returns -1.
func (r *columnResolver) resolve(path []string) (int32, pathMatch) {
	sh := r.reader.sh
	if sh == nil || len(sh.SchemaElements) == 0 {
		return -1, matchNone
	}
	// A path through a file MAP skips whole-path name matches, which could pick the wrong side of a MAP
	// whose key and value names are swapped. A footer column path names a leaf, so no step may match it to a reader group.
	if r.crossesFileMap(path) {
		mapped, ok := r.collectionAlias(path)
		switch {
		case !ok || !schema.IsLeaf(sh, mapped):
			return -1, matchNone
		case !slices.Equal(schema.ColumnPath(sh, mapped), path):
			return mapped, matchLoose
		default:
			return mapped, matchPrimary
		}
	}
	if index, err := schema.LookupLeaf(sh, path); err == nil {
		return index, matchPrimary
	}
	if r.caseInsensitive {
		if index, ok := r.reader.lookupFolded(path, true); ok {
			return index, matchLoose
		}
	}
	if index, ok := r.collectionAlias(path); ok && schema.IsLeaf(sh, index) {
		return index, matchLoose
	}
	return -1, matchNone
}

// loadFile reports whether the file schema is at hand, loading it on first use.
func (r *columnResolver) loadFile() bool {
	if r.file.sh == nil && r.fileSchema != nil {
		r.file.sh = r.fileSchema()
	}
	return r.file.sh != nil && len(r.file.sh.SchemaElements) > 0
}

// crossesFileMap reports whether path passes through the key_value group of a MAP in the file.
func (r *columnResolver) crossesFileMap(path []string) bool {
	if len(path) < 2 || !r.loadFile() {
		return false
	}
	for i := range len(path) - 1 {
		if isFileMapKeyValue(&r.file, path[:i+1], r.caseInsensitive) {
			return true
		}
	}
	return false
}

// collectionAlias resolves path while letting a reader LIST or MAP match a file one with other level names.
func (r *columnResolver) collectionAlias(path []string) (int32, bool) {
	sh := r.reader.sh
	if !r.loadFile() {
		return -1, false
	}
	index := int32(0)
	for i := 0; i < len(path); i++ {
		filePath := path[:i+1]
		if next, ok := r.legacyListStep(index, filePath); ok {
			index = next
			continue
		}
		if i+1 < len(path) {
			if next, ok := r.collectionStep(index, filePath, path[i+1]); ok {
				index = next
				i++
				continue
			}
		}
		next, ok := r.reader.lookup(childPath(schema.ColumnPath(sh, index), path[i]), r.caseInsensitive)
		if !ok {
			return -1, false
		}
		index = next
	}
	return index, true
}

// collectionStep maps the file LIST wrapper or MAP key_value group at filePath, with its child, into the reader group at index.
func (r *columnResolver) collectionStep(index int32, filePath []string, child string) (int32, bool) {
	// Both sides must be a three-level LIST: a legacy file group that is the
	// element itself must not have its struct layer skipped.
	if elemIdx, ok := schema.ListElement(r.reader.sh, index); ok && isFileListWrapper(&r.file, filePath, r.caseInsensitive) {
		return elemIdx, true
	}
	if pos, ok := fileMapField(&r.file, filePath, child, r.caseInsensitive); ok {
		return schema.MapField(r.reader.sh, index, pos)
	}
	return -1, false
}

// legacyListStep maps the file field at filePath into the reader LIST at index by position.
func (r *columnResolver) legacyListStep(index int32, filePath []string) (int32, bool) {
	// Both fields must be the element itself, so the struct layer such a field may hold is kept.
	elemIdx, ok := schema.LegacyListElement(r.reader.sh, index)
	if !ok || !isFileLegacyListElement(&r.file, filePath, r.caseInsensitive) {
		return -1, false
	}
	return elemIdx, true
}

// isFileLegacyListElement reports whether the file element at path is the repeated field of a LIST and the element itself.
func isFileLegacyListElement(file *schemaPaths, path []string, caseInsensitive bool) bool {
	index, ok := file.lookup(path, caseInsensitive)
	if !ok {
		return false
	}
	elemIdx, ok := schema.LegacyListElement(file.sh, schema.Parent(file.sh, index))
	return ok && elemIdx == index
}

// isFileMapKeyValue reports whether the file element at path is a MAP's key_value group.
func isFileMapKeyValue(file *schemaPaths, path []string, caseInsensitive bool) bool {
	index, ok := file.lookup(path, caseInsensitive)
	return ok && schema.IsMapKeyValue(file.sh, index)
}

// fileMapField returns the position, 0 for the key and 1 for the value, of the file field child of a MAP's key_value group at kvPath.
func fileMapField(file *schemaPaths, kvPath []string, child string, caseInsensitive bool) (int, bool) {
	index, ok := file.lookup(childPath(kvPath, child), caseInsensitive)
	if !ok {
		return 0, false
	}
	return schema.MapFieldPosition(file.sh, index)
}

// isFileListWrapper reports whether the file element at path is a LIST's repeated wrapper.
func isFileListWrapper(file *schemaPaths, path []string, caseInsensitive bool) bool {
	index, ok := file.lookup(path, caseInsensitive)
	return ok && file.sh.IsListWrapper(index)
}
