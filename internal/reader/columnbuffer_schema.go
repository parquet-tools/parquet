package reader

import (
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// columnSchemaMapping indexes the original file leaves, by ordinal, by their paths in a reader schema.
type columnSchemaMapping struct {
	mu         sync.Mutex // concurrent bloom filter lookups may each start the match
	requested  *schema.SchemaHandler
	fileLeaves map[string]int
	tiedLeaves map[string][]int          // the file leaves that match a reader path equally closely
	leafPaths  [][]*format.SchemaElement // each file leaf's elements below the root, by ordinal
	// internalFirst serves a footer that RenameSchema may have given internal names.
	internalFirst bool
}

func (m *columnSchemaMapping) validate(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path string, caseInsensitive bool) error {
	index, ok := requested.MapIndex[path]
	file := fileSchema()
	if !ok || file == nil || file == requested {
		return nil
	}
	leaf := m.leafOrdinal(requested, fileSchema, path, caseInsensitive)
	if leaf < 0 {
		candidates := m.tiedLeaves[path]
		if len(candidates) == 0 && caseInsensitive {
			candidates = m.foldedLeaves(requested, path)
		}
		if len(candidates) > 1 {
			return perr.Errorf(perr.ErrSchemaMismatch, "column %s matches several file columns: %s", columnDisplayName(requested, path), m.leafNames(candidates))
		}
		return perr.Errorf(perr.ErrSchemaMismatch, "column not found in file schema: %s", columnDisplayName(requested, path))
	}
	elements := m.leafPaths[leaf]
	return validateLeaf(requested, path, index, elements, elementNames(elements))
}

func validateLeaf(requested *schema.SchemaHandler, path string, index int32, elements []*format.SchemaElement, external []string) error {
	name := columnpath.Format(external)
	want, got := requested.SchemaElements[index], elements[len(elements)-1]
	if want.GetType() != got.GetType() {
		return perr.Errorf(perr.ErrSchemaMismatch, "column %s: physical type %s in reader schema, %s in file", name, want.GetType(), got.GetType())
	}
	if schema.IsText(want) && !schema.IsText(got) {
		return perr.Errorf(perr.ErrSchemaMismatch, "column %s: file has no text annotation, use []byte", name)
	}
	if want.GetType() == format.Type_FIXED_LEN_BYTE_ARRAY && want.GetTypeLength() != got.GetTypeLength() {
		return perr.Errorf(perr.ErrSchemaMismatch, "column %s: fixed byte-array length %d in reader schema, %d in file", name, want.GetTypeLength(), got.GetTypeLength())
	}
	requestedParts := common.StrToPath(path)
	// Matching preserves path depth, including the wrapper and element of a LIST.
	for i := range external {
		want, err := requested.GetRepetitionType(requestedParts[:i+2])
		if err != nil {
			return perr.Errorf(perr.ErrSchemaMismatch, "column %s: get repetition type: %w", name, err)
		}
		got := elements[i].GetRepetitionType()
		if want != got {
			return perr.Errorf(perr.ErrSchemaMismatch, "column %s: repetition at %s is %s in reader schema, %s in file", name, columnpath.Format(external[:i+1]), want, got)
		}
	}
	return nil
}

// leafOrdinal returns the ordinal of the file leaf that path in requested reads, or -1.
func (m *columnSchemaMapping) leafOrdinal(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path string, caseInsensitive bool) int {
	if fileSchema() == nil {
		return -1
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.requested != requested {
		m.requested = requested
		m.matchFileLeaves(requested, fileSchema, caseInsensitive)
	}
	if leaf, ok := m.fileLeaves[path]; ok {
		return leaf
	}
	return -1
}

// matchFileLeaves maps reader paths to the file leaves they read: the closest match wins, and matches that tie read nothing.
func (m *columnSchemaMapping) matchFileLeaves(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, caseInsensitive bool) {
	type candidate struct {
		leaf  int
		match pathMatch
	}
	file := fileSchema()
	// UTF-8 validation needs the original leaf annotations even for inferred rows.
	m.leafPaths = make([][]*format.SchemaElement, 0, len(file.ValueColumns))
	for _, elements := range schemaLeafPaths(file.SchemaElements) {
		m.leafPaths = append(m.leafPaths, slices.Clone(elements))
	}
	// Standalone buffers rebuild the file handler, so compare their names.
	if file == requested || (m.internalFirst && sameNames(file, requested)) {
		// Each inferred internal path is unique even when file names repeat.
		m.fileLeaves = make(map[string]int, len(file.ValueColumns))
		for i, path := range file.ValueColumns {
			m.fileLeaves[path] = i
		}
		return
	}
	resolver := newColumnResolver(requested, fileSchema, caseInsensitive, m.internalFirst)
	best := make(map[string]candidate, len(file.ValueColumns))
	m.tiedLeaves = make(map[string][]int)
	for i, elements := range m.leafPaths {
		readerPath, match := resolver.resolve(elementNames(elements))
		if match == matchNone {
			continue
		}
		switch prev, found := best[readerPath]; {
		case !found || match < prev.match:
			best[readerPath] = candidate{leaf: i, match: match}
			delete(m.tiedLeaves, readerPath)
		case match == prev.match:
			if len(m.tiedLeaves[readerPath]) == 0 {
				m.tiedLeaves[readerPath] = []int{prev.leaf}
			}
			m.tiedLeaves[readerPath] = append(m.tiedLeaves[readerPath], i)
		}
	}
	m.fileLeaves = make(map[string]int, len(best))
	for readerPath, c := range best {
		if _, tied := m.tiedLeaves[readerPath]; !tied {
			m.fileLeaves[readerPath] = c.leaf
		}
	}
}

// foldedLeaves returns the file leaves whose paths equal path's file path when case is ignored.
func (m *columnSchemaMapping) foldedLeaves(requested *schema.SchemaHandler, path string) []int {
	want := lowerNames(schema.ColumnPath(requested, requested.MapIndex[path]))
	var leaves []int
	for i, elements := range m.leafPaths {
		if slices.Equal(lowerNames(elementNames(elements)), want) {
			leaves = append(leaves, i)
		}
	}
	return leaves
}

// lowerNames lower-cases names in place, as the reader's case-insensitive lookups fold them.
func lowerNames(names []string) []string {
	for i, name := range names {
		names[i] = strings.ToLower(name)
	}
	return names
}

// sameNames reports whether a and b hold the same tree under the same internal and file names.
func sameNames(a, b *schema.SchemaHandler) bool {
	if len(a.SchemaElements) != len(b.SchemaElements) || len(a.Infos) != len(b.Infos) {
		return false
	}
	for i, info := range a.Infos {
		other := b.Infos[i]
		if info == nil || other == nil || info.InName != other.InName || info.ExName != other.ExName ||
			a.SchemaElements[i].GetNumChildren() != b.SchemaElements[i].GetNumChildren() {
			return false
		}
	}
	return true
}

// leafNames joins the dotted file paths of leaves.
func (m *columnSchemaMapping) leafNames(leaves []int) string {
	names := make([]string, len(leaves))
	for i, leaf := range leaves {
		names[i] = columnpath.Format(elementNames(m.leafPaths[leaf]))
	}
	return strings.Join(names, ", ")
}

func elementNames(elements []*format.SchemaElement) []string {
	names := make([]string, len(elements))
	for i, element := range elements {
		names[i] = element.GetName()
	}
	return names
}

// locateChunk returns the position of file leaf leaf's chunk, or -1; without a file schema it matches stored paths instead.
// A column-key chunk whose metadata is hidden is found too, and callers check hiddenChunk.
func locateChunk(chunks []*format.ColumnChunk, rowGroup int64, file *schema.SchemaHandler, leaf int, matches func(path []string) bool) (int, error) {
	if file == nil {
		for i, chunk := range chunks {
			if chunk == nil {
				continue
			}
			path := hiddenChunkPath(chunk)
			if chunk.MetaData != nil {
				path = chunk.MetaData.GetPathInSchema()
			}
			if path != nil && matches(path) {
				return i, nil
			}
		}
		return -1, nil
	}
	// Chunks follow the file's leaf order, so a corrupt stored path still finds its chunk.
	if len(chunks) != len(file.ValueColumns) {
		return -1, fmt.Errorf("row group %d has %d column chunks for %d leaf columns", rowGroup, len(chunks), len(file.ValueColumns))
	}
	if leaf < 0 {
		return -1, nil
	}
	if chunks[leaf] == nil || (chunks[leaf].MetaData == nil && !hiddenChunk(chunks[leaf])) {
		return -1, fmt.Errorf("row group %d column chunk %d has no metadata", rowGroup, leaf)
	}
	return leaf, nil
}

// hiddenChunk reports a column-key chunk whose metadata is still encrypted, as an encrypted footer
// stores it for a reader without the column key.
func hiddenChunk(chunk *format.ColumnChunk) bool {
	return hiddenChunkPath(chunk) != nil
}

// hiddenChunkPath returns a hidden chunk's path from its crypto metadata, or nil for any other chunk.
func hiddenChunkPath(chunk *format.ColumnChunk) []string {
	if chunk == nil || chunk.MetaData != nil || !chunk.IsSetEncryptedColumnMetadata() ||
		chunk.CryptoMetadata == nil || chunk.CryptoMetadata.ENCRYPTION_WITH_COLUMN_KEY == nil {
		return nil
	}
	return chunk.CryptoMetadata.ENCRYPTION_WITH_COLUMN_KEY.GetPathInSchema()
}

func (cbt *ColumnBufferType) validateStandaloneColumn() error {
	requested, path := cbt.SchemaHandler, cbt.PathStr
	index, ok := requested.MapIndex[path]
	if !ok || len(cbt.Footer.RowGroups) == 0 || len(cbt.Footer.Schema) == 0 || cbt.Footer.Schema[0] == nil {
		return nil
	}
	ordinal, err := cbt.chunkIndex(0)
	if err != nil {
		return fmt.Errorf("column %s: %w", columnDisplayName(requested, path), err)
	}
	inPath := common.StrToPath(path)
	external := schema.ColumnPath(requested, index)
	for i, elements := range schemaLeafPaths(cbt.Footer.Schema) {
		// Chunk order identifies the original leaf even after RenameSchema rewrites the footer names.
		if i != ordinal {
			continue
		}
		if len(elements) != len(external) || len(elements)+1 != len(inPath) {
			return fmt.Errorf("column %s: different path depth in reader and file schemas", columnDisplayName(requested, path))
		}
		return validateLeaf(requested, path, index, elements, external)
	}
	return perr.Errorf(perr.ErrSchemaMismatch, "column not found in file schema: %s", columnDisplayName(requested, path))
}

// schemaLeafPaths yields each leaf ordinal and its rootless path in footer order.
func schemaLeafPaths(schemaList []*format.SchemaElement) iter.Seq2[int, []*format.SchemaElement] {
	return func(yield func(int, []*format.SchemaElement) bool) {
		ordinal := 0
		remaining := []int32{schemaList[0].GetNumChildren()}
		var ancestors []*format.SchemaElement
		for _, el := range schemaList[1:] {
			for len(remaining) > 1 && remaining[len(remaining)-1] == 0 {
				remaining = remaining[:len(remaining)-1]
				ancestors = ancestors[:len(ancestors)-1]
			}
			if el == nil || remaining[len(remaining)-1] <= 0 || el.GetNumChildren() < 0 {
				return
			}
			remaining[len(remaining)-1]--
			ancestors = append(ancestors, el)
			if n := el.GetNumChildren(); n > 0 {
				remaining = append(remaining, n)
				continue
			}
			if !yield(ordinal, ancestors) {
				return
			}
			ancestors = ancestors[:len(ancestors)-1]
			ordinal++
		}
	}
}
