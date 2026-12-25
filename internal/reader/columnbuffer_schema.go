package reader

import (
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// columnSchemaMapping indexes the original file leaves, by ordinal, by the reader leaves that read them.
type columnSchemaMapping struct {
	mu         sync.Mutex // concurrent bloom filter lookups may each start the match
	requested  *schema.SchemaHandler
	fileLeaves map[int32]int             // by reader element index
	tiedLeaves map[int32][]int           // the file leaves that match a reader leaf equally closely
	leafPaths  [][]*format.SchemaElement // each file leaf's elements below the root, by ordinal
	// positional maps a reader schema that names the same tree as the file by position, as a standalone
	// buffer rebuilds the file's own handler.
	positional bool
}

func (m *columnSchemaMapping) validate(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, index int32, caseInsensitive bool) error {
	file := fileSchema()
	if file == nil || file == requested {
		return nil
	}
	leaf := m.leafOrdinal(requested, fileSchema, index, caseInsensitive)
	if leaf < 0 {
		candidates := m.tiedLeaves[index]
		if len(candidates) == 0 && caseInsensitive {
			candidates = m.foldedLeaves(requested, index)
		}
		if len(candidates) > 1 {
			return perr.Errorf(perr.ErrSchemaMismatch, "column %s matches several file columns: %s", columnDisplayName(requested, index), m.leafNames(candidates))
		}
		return perr.Errorf(perr.ErrSchemaMismatch, "column not found in file schema: %s", columnDisplayName(requested, index))
	}
	elements := m.leafPaths[leaf]
	return validateLeaf(requested, index, elements, elementNames(elements))
}

func validateLeaf(requested *schema.SchemaHandler, index int32, elements []*format.SchemaElement, external []string) error {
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
	// Matching preserves path depth, including the wrapper and element of a LIST.
	ancestry := schema.Ancestry(requested, index)
	if len(ancestry) != len(external)+1 {
		return perr.Errorf(perr.ErrSchemaMismatch, "column %s: different path depth in reader and file schemas", name)
	}
	for i := range external {
		want := requested.SchemaElements[ancestry[i+1]].GetRepetitionType()
		got := elements[i].GetRepetitionType()
		if want != got {
			return perr.Errorf(perr.ErrSchemaMismatch, "column %s: repetition at %s is %s in reader schema, %s in file", name, columnpath.Format(external[:i+1]), want, got)
		}
	}
	return nil
}

// leafOrdinal returns the ordinal of the file leaf that the reader leaf at index reads, or -1.
func (m *columnSchemaMapping) leafOrdinal(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, index int32, caseInsensitive bool) int {
	if fileSchema() == nil {
		return -1
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.requested != requested {
		m.requested = requested
		m.matchFileLeaves(requested, fileSchema, caseInsensitive)
	}
	if leaf, ok := m.fileLeaves[index]; ok {
		return leaf
	}
	return -1
}

// matchFileLeaves maps reader leaves to the file leaves they read: the closest match wins, and matches that tie read nothing.
func (m *columnSchemaMapping) matchFileLeaves(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, caseInsensitive bool) {
	type candidate struct {
		leaf  int
		match pathMatch
	}
	file := fileSchema()
	// UTF-8 validation needs the original leaf annotations even for inferred rows.
	m.leafPaths = make([][]*format.SchemaElement, 0, len(schema.Leaves(file)))
	for _, elements := range schemaLeafPaths(file.SchemaElements) {
		m.leafPaths = append(m.leafPaths, slices.Clone(elements))
	}
	// Leaves match by position where file names repeat, as their elements tell them apart.
	if file == requested || (m.positional && sameTree(file, requested)) {
		m.fileLeaves = make(map[int32]int, len(schema.Leaves(file)))
		for leaf, index := range schema.Leaves(requested) {
			m.fileLeaves[index] = leaf
		}
		return
	}
	resolver := newColumnResolver(requested, fileSchema, caseInsensitive)
	best := make(map[int32]candidate, len(m.leafPaths))
	m.tiedLeaves = make(map[int32][]int)
	for i, elements := range m.leafPaths {
		index, match := resolver.resolve(elementNames(elements))
		if match == matchNone {
			continue
		}
		switch prev, found := best[index]; {
		case !found || match < prev.match:
			best[index] = candidate{leaf: i, match: match}
			delete(m.tiedLeaves, index)
		case match == prev.match:
			if len(m.tiedLeaves[index]) == 0 {
				m.tiedLeaves[index] = []int{prev.leaf}
			}
			m.tiedLeaves[index] = append(m.tiedLeaves[index], i)
		}
	}
	m.fileLeaves = make(map[int32]int, len(best))
	for index, c := range best {
		if _, tied := m.tiedLeaves[index]; !tied {
			m.fileLeaves[index] = c.leaf
		}
	}
}

// foldedLeaves returns the file leaves whose paths equal the reader leaf's file path when case is ignored.
func (m *columnSchemaMapping) foldedLeaves(requested *schema.SchemaHandler, index int32) []int {
	want := lowerNames(schema.ColumnPath(requested, index))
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

// sameTree reports whether a and b hold the same tree under the same file names.
func sameTree(a, b *schema.SchemaHandler) bool {
	if len(a.SchemaElements) != len(b.SchemaElements) || len(a.Infos) != len(b.Infos) {
		return false
	}
	for i, info := range a.Infos {
		other := b.Infos[i]
		if info == nil || other == nil || info.ExName != other.ExName ||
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
	if columns := len(schema.Leaves(file)); len(chunks) != columns {
		return -1, fmt.Errorf("row group %d has %d column chunks for %d leaf columns", rowGroup, len(chunks), columns)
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
	requested, index := cbt.SchemaHandler, cbt.index
	if len(cbt.Footer.RowGroups) == 0 || len(cbt.Footer.Schema) == 0 || cbt.Footer.Schema[0] == nil {
		return nil
	}
	ordinal, err := cbt.chunkIndex(0)
	if err != nil {
		return fmt.Errorf("column %s: %w", columnDisplayName(requested, index), err)
	}
	external := schema.ColumnPath(requested, index)
	for i, elements := range schemaLeafPaths(cbt.Footer.Schema) {
		// Chunk order identifies the leaf, so a footer with corrupt names still validates the right one.
		if i != ordinal {
			continue
		}
		if len(elements) != len(external) {
			return fmt.Errorf("column %s: different path depth in reader and file schemas", columnDisplayName(requested, index))
		}
		return validateLeaf(requested, index, elements, external)
	}
	return perr.Errorf(perr.ErrSchemaMismatch, "column not found in file schema: %s", columnDisplayName(requested, index))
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
