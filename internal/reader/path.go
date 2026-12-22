package reader

import (
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
)

// schemaRootInName reports the root element's internal name and whether a root exists.
func schemaRootInName(sh *schema.SchemaHandler) (string, bool) {
	// parquet-mr names the root "", so presence is reported separately: treating
	// "" as "no root" drops the root prefix and no column ever matches.
	if sh == nil || len(sh.Infos) == 0 || sh.Infos[0] == nil {
		return "", false
	}
	return sh.Infos[0].InName, true
}

// schemaRootExName reports the root element's external name and whether a root exists.
func schemaRootExName(sh *schema.SchemaHandler) (string, bool) {
	if sh == nil || len(sh.Infos) == 0 || sh.Infos[0] == nil {
		return "", false
	}
	return sh.Infos[0].ExName, true
}

// schemaPaths finds a schema's internal paths by external path, indexing them by lower case on first use.
type schemaPaths struct {
	sh *schema.SchemaHandler
	// folded and foldedLeaves map lower-case external paths to internal paths; "" marks one that several share.
	folded, foldedLeaves map[string]string
}

// addUniquePath maps key to inPath, or to "" once another path shares key.
func addUniquePath(paths map[string]string, key, inPath string) {
	if prev, ok := paths[key]; ok && prev != inPath {
		inPath = ""
	}
	paths[key] = inPath
}

// lookup returns the internal path of exPath, or with caseInsensitive the one that exPath names when case is ignored.
func (p *schemaPaths) lookup(exPath string, caseInsensitive bool) (string, bool) {
	if p.sh == nil || p.sh.ExPathToInPath == nil {
		return "", false
	}
	if inPath, ok := p.sh.ExPathToInPath[exPath]; ok {
		return inPath, true
	}
	if !caseInsensitive {
		return "", false
	}
	return p.lookupFolded(exPath, false)
}

// lookupFolded returns the internal path, of a leaf with leavesOnly, that exPath names when case is ignored, if exactly one does.
func (p *schemaPaths) lookupFolded(exPath string, leavesOnly bool) (string, bool) {
	if p.folded == nil {
		p.folded = make(map[string]string, len(p.sh.ExPathToInPath))
		p.foldedLeaves = make(map[string]string, len(p.sh.ExPathToInPath))
		for ex, in := range p.sh.ExPathToInPath {
			lower := strings.ToLower(ex)
			addUniquePath(p.folded, lower, in)
			if !isGroupPath(p.sh, in) {
				addUniquePath(p.foldedLeaves, lower, in)
			}
		}
	}
	index := p.folded
	if leavesOnly {
		index = p.foldedLeaves
	}
	inPath := index[strings.ToLower(exPath)]
	return inPath, inPath != ""
}

// isGroupPath reports whether inPath names a group in sh.
func isGroupPath(sh *schema.SchemaHandler, inPath string) bool {
	idx, ok := sh.MapIndex[inPath]
	return ok && idx >= 0 && int(idx) < len(sh.SchemaElements) && sh.SchemaElements[idx] != nil && sh.SchemaElements[idx].GetNumChildren() > 0
}

// pathMatch ranks how a footer path matched a reader leaf, closest first.
type pathMatch int

const (
	matchPrimary   pathMatch = iota // the exact name tried first: the tag name, or the Go name when those come first
	matchSecondary                  // the other exact name
	matchLoose                      // case-folded, or a LIST or MAP under other names
	matchNone
)

// columnPathToInPath maps a footer column path to sh, trying internal names first as a footer
// renamed by RenameSchema stores them; fileSchema, when set, lets LIST and MAP levels match under other names.
func columnPathToInPath(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path []string, caseInsensitive bool) string {
	inPath, _ := newColumnResolver(sh, fileSchema, caseInsensitive, true).resolve(path)
	return inPath
}

// columnResolver maps rootless footer column paths to a reader schema.
type columnResolver struct {
	reader, file    schemaPaths // file is filled on first use
	fileSchema      func() *schema.SchemaHandler
	caseInsensitive bool
	internalFirst   bool
}

func newColumnResolver(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, caseInsensitive, internalFirst bool) *columnResolver {
	return &columnResolver{reader: schemaPaths{sh: sh}, fileSchema: fileSchema, caseInsensitive: caseInsensitive, internalFirst: internalFirst}
}

// resolve maps path to the reader schema and says how it matched; with no match it returns the path under the reader's internal root.
func (r *columnResolver) resolve(path []string) (string, pathMatch) {
	sh := r.reader.sh
	rootInName, ok := schemaRootInName(sh)
	if !ok {
		return common.PathToStr(path), matchPrimary
	}
	// The root is known to exist by now, and "" is still a name to build a path from.
	rootExName, _ := schemaRootExName(sh)
	inPath := common.PathToStr(append([]string{rootInName}, path...))
	exPath := common.PathToStr(append([]string{rootExName}, path...))

	// A footer column path names a leaf, so no step may match it to a reader group.
	if r.internalFirst {
		if _, ok := sh.MapIndex[inPath]; ok && !isGroupPath(sh, inPath) {
			return inPath, matchPrimary
		}
	}
	// A path through a file MAP skips whole-path name matches, which could pick the wrong side of a MAP whose key
	// and value names are swapped. Internal names come first: a footer RenameSchema rewrote has no names to walk.
	if r.crossesFileMap(path) {
		mapped, ok := r.collectionAlias(rootInName, rootExName, path)
		switch {
		case !ok || isGroupPath(sh, mapped):
			return inPath, matchNone
		case sh.InPathToExPath[mapped] != exPath:
			return mapped, matchLoose
		case r.internalFirst:
			return mapped, matchSecondary
		default:
			return mapped, matchPrimary
		}
	}
	if external, ok := sh.ExPathToInPath[exPath]; ok && !isGroupPath(sh, external) {
		if r.internalFirst {
			return external, matchSecondary
		}
		return external, matchPrimary
	}
	if r.caseInsensitive {
		if mappedPath, ok := r.reader.lookupFolded(exPath, true); ok {
			return mappedPath, matchLoose
		}
	}
	if mappedPath, ok := r.collectionAlias(rootInName, rootExName, path); ok && !isGroupPath(sh, mappedPath) {
		return mappedPath, matchLoose
	}
	return inPath, matchNone
}

// loadFile reports whether the file schema is at hand, loading it on first use.
func (r *columnResolver) loadFile() bool {
	if r.file.sh == nil && r.fileSchema != nil {
		r.file.sh = r.fileSchema()
	}
	return r.file.sh != nil && r.file.sh.ExPathToInPath != nil
}

// crossesFileMap reports whether path passes through the key_value group of a MAP in the file.
func (r *columnResolver) crossesFileMap(path []string) bool {
	if len(path) < 2 || !r.loadFile() {
		return false
	}
	exPath := r.file.sh.GetRootExName()
	for _, name := range path[:len(path)-1] {
		exPath += common.ParGoPathDelimiter + name
		if isFileMapKeyValue(&r.file, exPath, r.caseInsensitive) {
			return true
		}
	}
	return false
}

// collectionAlias resolves path while letting a reader LIST or MAP match a file one with other level names.
func (r *columnResolver) collectionAlias(rootInName, rootExName string, path []string) (string, bool) {
	sh := r.reader.sh
	if sh.MapIndex == nil || sh.InPathToExPath == nil || !r.loadFile() {
		return "", false
	}
	inPath, exPath := rootInName, rootExName
	fileExPath := r.file.sh.GetRootExName()
	for i := 0; i < len(path); i++ {
		fileExPath += common.ParGoPathDelimiter + path[i]
		if next, ok := r.legacyListStep(inPath, fileExPath); ok {
			inPath, exPath = next, sh.InPathToExPath[next]
			continue
		}
		if i+1 < len(path) {
			if next, ok := r.collectionStep(inPath, fileExPath, path[i+1]); ok {
				inPath, exPath = next, sh.InPathToExPath[next]
				i++
				fileExPath += common.ParGoPathDelimiter + path[i]
				continue
			}
		}
		next, ok := r.reader.lookup(exPath+common.ParGoPathDelimiter+path[i], r.caseInsensitive)
		if !ok {
			return "", false
		}
		inPath, exPath = next, sh.InPathToExPath[next]
	}
	return inPath, true
}

// collectionStep maps the file LIST wrapper or MAP key_value group at fileExPath, with its child, into the reader group at inPath.
func (r *columnResolver) collectionStep(inPath, fileExPath, child string) (string, bool) {
	// Both sides must be a three-level LIST: a legacy file group that is the
	// element itself must not have its struct layer skipped.
	if elementPath, ok := listElementInPath(r.reader.sh, inPath); ok && isFileListWrapper(&r.file, fileExPath, r.caseInsensitive) {
		return elementPath, true
	}
	if pos, ok := fileMapField(&r.file, fileExPath, child, r.caseInsensitive); ok {
		return mapFieldInPath(r.reader.sh, inPath, pos)
	}
	return "", false
}

// legacyListStep maps the file field at fileExPath into the reader LIST at inPath by position.
func (r *columnResolver) legacyListStep(inPath, fileExPath string) (string, bool) {
	// Both fields must be the element itself, so the struct layer such a field may hold is kept.
	elemIdx, ok := schema.LegacyListElement(r.reader.sh, r.reader.sh.MapIndex[inPath])
	if !ok || !isFileLegacyListElement(&r.file, fileExPath, r.caseInsensitive) {
		return "", false
	}
	return r.reader.sh.IndexMap[elemIdx], true
}

// isFileLegacyListElement reports whether the file element at exPath is the repeated field of a LIST and the element itself.
func isFileLegacyListElement(file *schemaPaths, exPath string, caseInsensitive bool) bool {
	inPath, ok := file.lookup(exPath, caseInsensitive)
	if !ok {
		return false
	}
	path := common.StrToPath(inPath)
	elemIdx, ok := schema.LegacyListElement(file.sh, file.sh.MapIndex[common.PathToStr(path[:len(path)-1])])
	return ok && elemIdx == file.sh.MapIndex[inPath]
}

// isFileMapKeyValue reports whether the file element at exPath is a MAP's key_value group.
func isFileMapKeyValue(file *schemaPaths, exPath string, caseInsensitive bool) bool {
	inPath, ok := file.lookup(exPath, caseInsensitive)
	return ok && schema.IsMapKeyValue(file.sh, file.sh.MapIndex[inPath])
}

// fileMapField returns the position, 0 for the key and 1 for the value, of the file field child of a MAP's key_value group at kvExPath.
func fileMapField(file *schemaPaths, kvExPath, child string, caseInsensitive bool) (int, bool) {
	fieldInPath, ok := file.lookup(kvExPath+common.ParGoPathDelimiter+child, caseInsensitive)
	if !ok {
		return 0, false
	}
	return schema.MapFieldPosition(file.sh, file.sh.MapIndex[fieldInPath])
}

// mapFieldInPath returns the path of the key, at pos 0, or value, at pos 1, of the MAP group at inPath, if it is one.
func mapFieldInPath(sh *schema.SchemaHandler, inPath string, pos int) (string, bool) {
	idx, ok := sh.MapIndex[inPath]
	if !ok {
		return "", false
	}
	fieldIdx, ok := schema.MapField(sh, idx, pos)
	return sh.IndexMap[fieldIdx], ok
}

// isFileListWrapper reports whether the file element at exPath is a LIST's repeated wrapper.
func isFileListWrapper(file *schemaPaths, exPath string, caseInsensitive bool) bool {
	inPath, ok := file.lookup(exPath, caseInsensitive)
	return ok && file.sh.IsListWrapper(file.sh.MapIndex[inPath])
}

// listElementInPath returns the element path of the LIST group at inPath, if it is one.
func listElementInPath(sh *schema.SchemaHandler, inPath string) (string, bool) {
	idx, ok := sh.MapIndex[inPath]
	if !ok || int(idx) >= len(sh.SchemaElements) || sh.SchemaElements[idx] == nil {
		return "", false
	}
	// converted_type is optional, so a LIST may carry only the logical annotation.
	if !schema.IsListAnnotated(sh.SchemaElements[idx]) {
		return "", false
	}
	elementPath := common.PathToStr([]string{inPath, "List", "Element"})
	if _, ok := sh.MapIndex[elementPath]; !ok {
		return "", false
	}
	return elementPath, true
}

// columnMetaDataForRead returns a copy of meta whose path is inPath without its root, as pages decode by that path.
func columnMetaDataForRead(meta *format.ColumnMetaData, inPath string) *format.ColumnMetaData {
	if meta == nil {
		return nil
	}
	metaCopy := *meta
	metaCopy.PathInSchema = common.StrToPath(inPath)[1:]
	return &metaCopy
}
