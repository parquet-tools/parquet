package parquet

import (
	ireader "github.com/parquet-tools/parquet/internal/reader"
)

// Predicate filters rows on read and enables row-group statistics, Bloom filter, and page-index pruning.
type Predicate interface {
	toFilterNode() *ireader.FilterNode
}

type predicateNode struct {
	node *ireader.FilterNode
}

func (p predicateNode) toFilterNode() *ireader.FilterNode {
	return p.node
}

// Eq matches rows where column equals value (NULL values do not match).
func Eq(column string, value any) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpEq, Column: column, Value: value}}
}

// Ne matches rows where column does not equal value (NULL values do not match).
func Ne(column string, value any) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpNe, Column: column, Value: value}}
}

// Lt matches rows where column is less than value (NULL values do not match).
func Lt(column string, value any) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpLt, Column: column, Value: value}}
}

// Le matches rows where column is less than or equal to value (NULL values do not match).
func Le(column string, value any) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpLe, Column: column, Value: value}}
}

// Gt matches rows where column is greater than value (NULL values do not match).
func Gt(column string, value any) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpGt, Column: column, Value: value}}
}

// Ge matches rows where column is greater than or equal to value (NULL values do not match).
func Ge(column string, value any) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpGe, Column: column, Value: value}}
}

// In matches rows where column equals any of values (NULL values do not match).
func In(column string, values ...any) Predicate {
	vals := append([]any(nil), values...)
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpIn, Column: column, Values: vals}}
}

// IsNull matches rows where column is NULL.
func IsNull(column string) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpIsNull, Column: column}}
}

// NotNull matches rows where column is non-NULL.
func NotNull(column string) Predicate {
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpNotNull, Column: column}}
}

// And matches rows satisfying all predicates.
func And(preds ...Predicate) Predicate {
	children := make([]*ireader.FilterNode, len(preds))
	for i, p := range preds {
		if p != nil {
			children[i] = p.toFilterNode()
		}
	}
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpAnd, Children: children}}
}

// Or matches rows satisfying at least one predicate.
func Or(preds ...Predicate) Predicate {
	children := make([]*ireader.FilterNode, len(preds))
	for i, p := range preds {
		if p != nil {
			children[i] = p.toFilterNode()
		}
	}
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpOr, Children: children}}
}

// Not negates predicate.
func Not(pred Predicate) Predicate {
	var children []*ireader.FilterNode
	if pred != nil {
		children = []*ireader.FilterNode{pred.toFilterNode()}
	}
	return predicateNode{node: &ireader.FilterNode{Op: ireader.FilterOpNot, Children: children}}
}

// WithFilter applies a row predicate to Reader[T], pruning non-matching row groups and pages and filtering remaining rows exactly.
func WithFilter(pred Predicate) ReaderOption {
	return readerOptionFunc(func(cfg *readerConfig) {
		cfg.filter = pred
		cfg.hasFilter = true
	})
}
