package marshal

import (
	"reflect"

	"github.com/parquet-tools/parquet/internal/schema"
)

// jsonNode is a JSON value waiting to be written at its schema path and levels.
type jsonNode struct {
	Val     reflect.Value
	PathMap *schema.PathMapType
	RL      int32
	DL      int32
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
