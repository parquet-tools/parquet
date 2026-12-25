package marshal

import (
	"fmt"

	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
)

// variantElementWindow tracks the physical range of one logical occurrence in each descendant column.
type variantElementWindow struct {
	r           *variantReconstructor
	start, stop leafBounds
}

func (r *variantReconstructor) newElementWindow(node int32, begins leafBounds) variantElementWindow {
	w := variantElementWindow{r: r, start: make(leafBounds), stop: make(leafBounds)}
	for _, child := range r.findChildTables(node) {
		for _, leaf := range child.leaves {
			w.stop[leaf] = begins[leaf]
		}
	}
	return w
}

func (w variantElementWindow) advance(rl, level int32, ends leafBounds) error {
	for leaf, begin := range w.stop {
		table := w.r.tables[leaf]
		if begin >= ends[leaf] || table.RepetitionLevels[begin] != rl {
			return fmt.Errorf("misaligned VARIANT child %s at offset %d", w.r.leafName(leaf), begin)
		}
		end := begin + 1
		for end < ends[leaf] && table.RepetitionLevels[end] > level {
			end++
		}
		w.start[leaf], w.stop[leaf] = begin, end
	}
	return nil
}

func (w variantElementWindow) finish(ends leafBounds) error {
	for leaf, end := range w.stop {
		if end != ends[leaf] {
			return fmt.Errorf("misaligned VARIANT child %s after final element", w.r.leafName(leaf))
		}
	}
	return nil
}

// leafName formats the file path of the leaf at ordinal leaf for a message.
func (r *variantReconstructor) leafName(leaf int) string {
	return schema.Display(r.SchemaHandler, schema.Leaves(r.SchemaHandler)[leaf])
}

// reconstructArray reads a shredded LIST within the bounds of one VARIANT occurrence.
func (r *variantReconstructor) reconstructArray(node int32, begins, ends leafBounds, metadata elementMetadata) (any, error) {
	window := r.newElementWindow(node, begins)
	listDL, _ := schema.MaxLevels(r.SchemaHandler, node)
	// All descendant columns carry the same definition and repetition levels up to the list wrapper.
	anchor := -1
	for leaf := range window.stop {
		anchor = leaf
		break
	}
	table := r.tables[anchor]
	first := begins[anchor]
	dl := table.DefinitionLevels[first]
	if dl < listDL {
		return nil, nil
	}
	array := []any{}
	if dl > listDL {
		element := *r
		element.elementLevel++
		elementNode := r.listElement(node)
		for i := first; i < ends[anchor]; i = window.stop[anchor] {
			if err := window.advance(table.RepetitionLevels[i], element.elementLevel, ends); err != nil {
				return nil, err
			}
			var value any
			if elementNode >= 0 {
				var err error
				if value, err = element.reconstructValue(elementNode, 0, window.start, window.stop, metadata); err != nil {
					return nil, err
				}
			}
			array = append(array, value)
		}
		if err := window.finish(ends); err != nil {
			return nil, err
		}
	}
	// An encoded array stays a single typed value when its parent collects child occurrences.
	return types.AnyToVariant(array)
}

// listElement returns the element of the LIST at node, its List child's Element child, or -1.
func (r *variantReconstructor) listElement(node int32) int32 {
	wrapper, ok := r.findChildTables(node)["List"]
	if !ok {
		return -1
	}
	element, ok := r.findChildTables(wrapper.index)["Element"]
	if !ok {
		return -1
	}
	return element.index
}
