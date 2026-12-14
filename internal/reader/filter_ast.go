package reader

// FilterOp identifies the operation of a FilterNode.
type FilterOp int

const (
	FilterOpEq FilterOp = iota + 1
	FilterOpNe
	FilterOpLt
	FilterOpLe
	FilterOpGt
	FilterOpGe
	FilterOpIn
	FilterOpIsNull
	FilterOpNotNull
	FilterOpAnd
	FilterOpOr
	FilterOpNot
)

// FilterNode is an immutable AST node representing a row predicate.
type FilterNode struct {
	Op       FilterOp
	Column   string
	Value    any
	Values   []any
	Children []*FilterNode
}
