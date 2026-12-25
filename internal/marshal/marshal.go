package marshal

import (
	"reflect"

	"github.com/parquet-tools/parquet/internal/schema"
)

// jsonNode is a JSON value waiting to be written at the schema element at Index and its levels.
type jsonNode struct {
	Val   reflect.Value
	Index int32
	RL    int32
	DL    int32
}

// fieldIndex finds a group's fields by the Go names JSON property names are matched with.
type fieldIndex map[int32]map[string]int

// find returns the position among the children of group of the field named name.
func (f *fieldIndex) find(sh *schema.SchemaHandler, group int32, name string) (int, bool) {
	fields, ok := (*f)[group]
	if !ok {
		if *f == nil {
			*f = fieldIndex{}
		}
		children := schema.Children(sh, group)
		fields = make(map[string]int, len(children))
		for pos, child := range children {
			fields[sh.Infos[child].InName] = pos
		}
		(*f)[group] = fields
	}
	pos, ok := fields[name]
	return pos, ok
}

// nodePool hands out reusable nodes, and reset takes them all back for the next row.
type nodePool struct {
	nodes []*jsonNode
	used  int
}

func newNodePool(n int) *nodePool {
	p := &nodePool{nodes: make([]*jsonNode, n)}
	for i := range p.nodes {
		p.nodes[i] = new(jsonNode)
	}
	return p
}

func (p *nodePool) get() *jsonNode {
	if p.used == len(p.nodes) {
		p.nodes = append(p.nodes, new(jsonNode))
	}
	p.used++
	return p.nodes[p.used-1]
}

// reset takes back every node handed out, emptied so none keeps a decoded JSON value alive.
func (p *nodePool) reset() {
	for _, n := range p.nodes[:p.used] {
		*n = jsonNode{}
	}
	p.used = 0
}

// isGroup reports whether element idx holds children; the root is a group even when it has none.
func isGroup(schemaHandler *schema.SchemaHandler, idx int32) bool {
	return idx == 0 || schemaHandler.SchemaElements[idx].GetNumChildren() > 0
}
