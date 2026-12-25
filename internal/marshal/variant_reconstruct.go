package marshal

import (
	"fmt"
	"strings"

	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

// variantReconstructor rebuilds shredded VARIANT columns row by row from their metadata, value and
// typed_value tables.
type variantReconstructor struct {
	children         map[int32]variantChildren
	primitives       map[int]types.ShreddedPrimitive // the converter of each typed_value leaf, by leaf ordinal
	elementLevel     int32                           // repetition level separating occurrences of the enclosing VARIANT
	index            int32                           // the VARIANT group
	Info             *schema.VariantSchemaInfo       // Schema info for this variant
	MetadataTable    *layout.Table                   // metadata column (always present)
	metadataLeaf     int                             // the metadata column's leaf ordinal, or -1
	ValueTable       *layout.Table                   // value column (may be nil if fully shredded)
	TypedValueTables []*layout.Table                 // typed_value columns (legacy, kept for tests)
	tables           []*layout.Table                 // leaf columns by ordinal, of which this VARIANT reads its own
	SchemaHandler    *schema.SchemaHandler
}

// leafTable returns the table of the leaf at ordinal leaf, or nil if there is none.
func leafTable(tables []*layout.Table, leaf int) *layout.Table {
	if leaf < 0 || leaf >= len(tables) {
		return nil
	}
	return tables[leaf]
}

// newVariantReconstructor creates a reconstructor for the shredded VARIANT group at index.
func newVariantReconstructor(
	index int32,
	info *schema.VariantSchemaInfo,
	tables []*layout.Table,
	sh *schema.SchemaHandler,
) (*variantReconstructor, error) {
	r := &variantReconstructor{
		index:         index,
		Info:          info,
		SchemaHandler: sh,
		tables:        tables,
		metadataLeaf:  schema.LeafOrdinal(sh, info.MetadataIdx),
	}
	r.MetadataTable = leafTable(tables, r.metadataLeaf)
	valueLeaf := -1
	if info.ValueIdx >= 0 {
		valueLeaf = schema.LeafOrdinal(sh, info.ValueIdx)
		r.ValueTable = leafTable(tables, valueLeaf)
	}

	first, end := schema.LeafRange(sh, index)
	leaves := schema.Leaves(sh)
	for leaf := first; leaf < end; leaf++ {
		table := leafTable(tables, leaf)
		if table == nil {
			continue
		}
		if err := r.indexShreddedPrimitive(leaf); err != nil {
			return nil, err
		}
		if leaf == r.metadataLeaf || leaf == valueLeaf {
			continue
		}
		if child := leaves[leaf]; schema.Parent(sh, child) == index &&
			(strings.EqualFold(sh.Infos[child].InName, "Metadata") || strings.EqualFold(sh.Infos[child].InName, "Value")) {
			continue
		}
		r.TypedValueTables = append(r.TypedValueTables, table)
	}

	return r, nil
}

// collectionTable reconstructs a logical column with one value per metadata occurrence.
func (r *variantReconstructor) collectionTable(begins, ends leafBounds) (*layout.Table, error) {
	meta := r.MetadataTable
	first, last := begins[r.metadataLeaf], ends[r.metadataLeaf]
	table := &layout.Table{
		Path:             schema.ColumnPath(r.SchemaHandler, r.index),
		DefinitionLevels: meta.DefinitionLevels[first:last],
		RepetitionLevels: meta.RepetitionLevels[first:last],
		Values:           make([]any, last-first),
	}
	window := r.newElementWindow(r.index, begins)
	for i, rl := range table.RepetitionLevels {
		if err := window.advance(rl, r.elementLevel, ends); err != nil {
			return nil, err
		}
		value, err := r.Reconstruct(0, window.start, window.stop)
		if err != nil {
			return nil, err
		}
		table.Values[i] = value
	}
	if err := window.finish(ends); err != nil {
		return nil, err
	}
	return table, nil
}

// getValueAtRow reads a row or a single enclosing VARIANT of the leaf at ordinal leaf, collecting values repeated within it.
func (r *variantReconstructor) getValueAtRow(leaf, rowIdx int, tableBgn, tableEnd leafBounds) (any, error) {
	table := leafTable(r.tables, leaf)
	if table == nil {
		return nil, nil
	}

	bgn, ok1 := tableBgn[leaf]
	end, ok2 := tableEnd[leaf]
	if !ok1 || !ok2 || bgn < 0 {
		return nil, nil
	}

	maxDL, maxRL := schema.MaxLevels(r.SchemaHandler, schema.Leaves(r.SchemaHandler)[leaf])
	// Find the values for this row by scanning repetition levels
	currentRow := -1
	var values []any
	for i := bgn; i < end; i++ {
		if table.RepetitionLevels[i] <= r.elementLevel {
			currentRow++
		}
		if currentRow < rowIdx {
			continue
		}
		if currentRow > rowIdx {
			break
		}
		// Check definition level to see if value is present
		if table.DefinitionLevels[i] >= maxDL {
			values = append(values, table.Values[i])
		} else {
			values = append(values, nil)
		}
	}

	if len(values) == 0 {
		return nil, nil
	}

	// Check if the field is repeated in the schema
	if maxRL > r.elementLevel {
		return values, nil
	}
	return values[0], nil
}

func (r *variantReconstructor) reconstructVariantGroup(
	node int32, rowIdx int, tableBgn, tableEnd leafBounds, metadata elementMetadata,
	childTables variantChildren, names variantChildNames,
) (any, error) {
	metadataValues, metadataSet, err := r.reconstructChildValues(childTables, names.meta, rowIdx, tableBgn, tableEnd, nil)
	if err != nil {
		return nil, fmt.Errorf("variant %s metadata: %w", schema.Display(r.SchemaHandler, node), err)
	}
	valueValues, valueSet, err := r.reconstructChildValues(childTables, names.value, rowIdx, tableBgn, tableEnd, nil)
	if err != nil {
		return nil, fmt.Errorf("variant %s value: %w", schema.Display(r.SchemaHandler, node), err)
	}

	typedMeta, err := metadataForElements(metadataValues, metadata)
	if err != nil {
		return nil, fmt.Errorf("variant %s: %w", schema.Display(r.SchemaHandler, node), err)
	}
	typedValueValues, typedValueSet, err := r.reconstructChildValues(childTables, names.typed, rowIdx, tableBgn, tableEnd, typedMeta)
	if err != nil {
		return nil, fmt.Errorf("variant %s typed value: %w", schema.Display(r.SchemaHandler, node), err)
	}

	if !metadataSet && !valueSet && !typedValueSet {
		return nil, nil
	}

	maxLen := max(len(metadataValues), len(valueValues), len(typedValueValues))
	if maxLen == 0 {
		return nil, nil
	}

	isRepeated := (metadataSet && len(metadataValues) > 1) || (valueSet && len(valueValues) > 1) || (typedValueSet && len(typedValueValues) > 1)
	if !isRepeated && r.elementLevel == 0 {
		isRepeated = r.isChildTablesRepeated(childTables)
	}

	results, err := buildVariantResults(maxLen, valueValues, typedValueValues, typedMeta)
	if err != nil {
		return nil, fmt.Errorf("build variant results: %w", err)
	}
	return variantResultsToAny(results, isRepeated)
}

// reconstructValue recursively builds a Go value from the shredded columns under the element at node.
func (r *variantReconstructor) reconstructValue(node int32, rowIdx int, tableBgn, tableEnd leafBounds, metadata elementMetadata) (any, error) {
	if leaf := schema.LeafOrdinal(r.SchemaHandler, node); leaf >= 0 && leafTable(r.tables, leaf) != nil {
		val, err := r.getValueAtRow(leaf, rowIdx, tableBgn, tableEnd)
		if err != nil {
			return nil, err
		}
		return r.shreddedValue(leaf, val)
	}

	childTables := r.findChildTables(node)
	if len(childTables) == 0 {
		return nil, nil
	}

	if names, isVariant := findVariantChildNames(childTables); isVariant {
		return r.reconstructVariantGroup(node, rowIdx, tableBgn, tableEnd, metadata, childTables, names)
	}

	if len(childTables) == 1 {
		for name, child := range childTables {
			if name == "Value" || name == "Typed_value" {
				return r.reconstructValue(child.index, rowIdx, tableBgn, tableEnd, metadata)
			}
		}
	}

	if schema.IsListAnnotated(r.SchemaHandler.SchemaElements[node]) {
		if r.elementLevel > 0 {
			return r.reconstructArray(node, tableBgn, tableEnd, metadata)
		}
		return r.reconstructNamedChild(childTables, "List", rowIdx, tableBgn, tableEnd, metadata)
	}

	switch r.SchemaHandler.Infos[node].InName {
	case "List":
		return r.reconstructNamedChild(childTables, "Element", rowIdx, tableBgn, tableEnd, metadata)
	case "Element":
		return r.reconstructElementChildren(node, rowIdx, tableBgn, tableEnd, metadata, childTables)
	}

	return r.reconstructMapChildren(rowIdx, tableBgn, tableEnd, metadata, childTables)
}

// reconstructNamedChild reconstructs the child with Go name name, or nil if node has none with columns.
func (r *variantReconstructor) reconstructNamedChild(childTables variantChildren, name string, rowIdx int, tableBgn, tableEnd leafBounds, metadata elementMetadata) (any, error) {
	child, ok := childTables[name]
	if !ok {
		return nil, nil
	}
	return r.reconstructValue(child.index, rowIdx, tableBgn, tableEnd, metadata)
}

// Reconstruct reconstructs a Variant value for the given row index.
func (r *variantReconstructor) Reconstruct(rowIdx int, tableBgn, tableEnd leafBounds) (types.Variant, error) {
	val, err := r.reconstructValue(r.index, rowIdx, tableBgn, tableEnd, nil)
	if err != nil {
		return types.Variant{}, fmt.Errorf("reconstruct variant at %s row %d: %w", schema.Display(r.SchemaHandler, r.index), rowIdx, err)
	}
	if val == nil {
		// Return a NULL variant
		return types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    types.EncodeVariantNull(),
		}, nil
	}
	if v, ok := val.(types.Variant); ok {
		return v, nil
	}
	v, err := types.AnyToVariant(val)
	if err != nil {
		return types.Variant{}, fmt.Errorf("failed to encode reconstructed value at %s: %w", schema.Display(r.SchemaHandler, r.index), err)
	}
	return v, nil
}
