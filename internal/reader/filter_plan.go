package reader

import (
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

type filterCol struct {
	leafIdx     int
	fileInPath  string
	tableKey    string // key in ColumnBuffers or filterState.extraBuffers
	isExtra     bool
	elem        *format.SchemaElement
	maxDefLevel int32
}

type compiledNode struct {
	op       FilterOp
	col      *filterCol
	value    any
	values   []any
	children []*compiledNode
}

type compiledFilter struct {
	root      *compiledNode
	cols      []*filterCol // unique referenced columns
	extraCols []*filterCol // referenced columns not present in reader's projected SchemaHandler
}

// rangeEval holds 3-valued pruning bounds for a row group or page:
// canMatch=false proves no row matches; allMatch=true proves every row matches.
type rangeEval struct {
	canMatch bool
	allMatch bool
}

type rowInterval struct {
	start int64
	end   int64
}

func (pr *ParquetReader) compileFilter(node *FilterNode) (*compiledFilter, error) {
	if node == nil {
		return nil, nil
	}
	fileSchema := pr.fileSchemaHandler()
	if fileSchema == nil {
		return nil, perr.Errorf(perr.ErrInvalidFile, "file schema is unavailable for filter compilation")
	}

	colByLeaf := make(map[int]*filterCol)
	cf := &compiledFilter{}
	root, err := pr.compileFilterNode(node, fileSchema, colByLeaf, cf)
	if err != nil {
		return nil, err
	}
	cf.root = root
	return cf, nil
}

func (pr *ParquetReader) compileFilterNode(
	node *FilterNode,
	fileSchema *schema.SchemaHandler,
	colByLeaf map[int]*filterCol,
	cf *compiledFilter,
) (*compiledNode, error) {
	if node == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "filter node is nil")
	}
	switch node.Op {
	case FilterOpAnd, FilterOpOr:
		if len(node.Children) == 0 {
			return nil, perr.Errorf(perr.ErrInvalidOption, "logical filter requires at least one child")
		}
		children := make([]*compiledNode, len(node.Children))
		for i, ch := range node.Children {
			c, err := pr.compileFilterNode(ch, fileSchema, colByLeaf, cf)
			if err != nil {
				return nil, err
			}
			children[i] = c
		}
		return &compiledNode{op: node.Op, children: children}, nil
	case FilterOpNot:
		if len(node.Children) != 1 {
			return nil, perr.Errorf(perr.ErrInvalidOption, "Not filter requires exactly one child")
		}
		ch, err := pr.compileFilterNode(node.Children[0], fileSchema, colByLeaf, cf)
		if err != nil {
			return nil, err
		}
		return &compiledNode{op: FilterOpNot, children: []*compiledNode{ch}}, nil
	case FilterOpIsNull, FilterOpNotNull:
		col, err := pr.resolveFilterColumn(node.Column, fileSchema, colByLeaf, cf)
		if err != nil {
			return nil, err
		}
		return &compiledNode{op: node.Op, col: col}, nil
	case FilterOpEq, FilterOpNe, FilterOpLt, FilterOpLe, FilterOpGt, FilterOpGe:
		col, err := pr.resolveFilterColumn(node.Column, fileSchema, colByLeaf, cf)
		if err != nil {
			return nil, err
		}
		v, err := coerceFilterValue(node.Value, col.elem)
		if err != nil {
			return nil, err
		}
		return &compiledNode{op: node.Op, col: col, value: v}, nil
	case FilterOpIn:
		col, err := pr.resolveFilterColumn(node.Column, fileSchema, colByLeaf, cf)
		if err != nil {
			return nil, err
		}
		vals := make([]any, len(node.Values))
		for i, raw := range node.Values {
			v, err := coerceFilterValue(raw, col.elem)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		return &compiledNode{op: FilterOpIn, col: col, values: vals}, nil
	default:
		return nil, perr.Errorf(perr.ErrInvalidOption, "unknown filter op %d", node.Op)
	}
}

func (pr *ParquetReader) resolveFilterColumn(
	name string,
	fileSchema *schema.SchemaHandler,
	colByLeaf map[int]*filterCol,
	cf *compiledFilter,
) (*filterCol, error) {
	if name == "" {
		return nil, perr.Errorf(perr.ErrInvalidOption, "filter column name is empty")
	}
	leafIdx, err := findFileLeaf(fileSchema, name, pr.caseInsensitive)
	if err != nil {
		return nil, err
	}
	if existing, ok := colByLeaf[leafIdx]; ok {
		return existing, nil
	}

	fileInPath := fileSchema.ValueColumns[leafIdx]
	pathParts := common.StrToPath(fileInPath)
	if rep, _ := fileSchema.MaxRepetitionLevel(pathParts); rep > 0 {
		return nil, perr.Errorf(perr.ErrUnsupported, "filtering on repeated column %q is not supported", name)
	}
	maxDef, _ := fileSchema.MaxDefinitionLevel(pathParts)
	elemIdx := fileSchema.MapIndex[fileInPath]
	elem := fileSchema.SchemaElements[elemIdx]

	tableKey := fileInPath
	isExtra := true
	if pr.SchemaHandler != nil {
		for _, readerPath := range pr.SchemaHandler.ValueColumns {
			if pr.columnSchema.leafOrdinal(pr.SchemaHandler, pr.fileSchemaHandler, readerPath, pr.caseInsensitive) == leafIdx {
				tableKey = readerPath
				isExtra = false
				break
			}
		}
	}

	fc := &filterCol{
		leafIdx:     leafIdx,
		fileInPath:  fileInPath,
		tableKey:    tableKey,
		isExtra:     isExtra,
		elem:        elem,
		maxDefLevel: maxDef,
	}
	colByLeaf[leafIdx] = fc
	cf.cols = append(cf.cols, fc)
	if isExtra {
		cf.extraCols = append(cf.extraCols, fc)
	}
	return fc, nil
}

func findFileLeaf(fileSchema *schema.SchemaHandler, name string, caseInsensitive bool) (int, error) {
	rootEx := fileSchema.GetRootExName()
	rootIn := fileSchema.GetRootInName()

	matchCandidate := func(target string, fold bool) []int {
		var matches []int
		for i, inPath := range fileSchema.ValueColumns {
			exPath := fileSchema.InPathToExPath[inPath]
			rootlessEx := strings.TrimPrefix(exPath, rootEx+common.ParGoPathDelimiter)
			rootlessIn := strings.TrimPrefix(inPath, rootIn+common.ParGoPathDelimiter)
			for _, candidate := range []string{rootlessEx, exPath, rootlessIn, inPath} {
				if (!fold && candidate == target) || (fold && strings.EqualFold(candidate, target)) {
					matches = append(matches, i)
					break
				}
			}
		}
		return matches
	}

	candidates := []string{name}
	if !strings.Contains(name, common.ParGoPathDelimiter) && strings.Contains(name, ".") {
		candidates = append(candidates, common.PathToStr(strings.Split(name, ".")))
	}

	for _, target := range candidates {
		if m := matchCandidate(target, false); len(m) == 1 {
			return m[0], nil
		} else if len(m) > 1 {
			return -1, perr.Errorf(perr.ErrSchemaMismatch, "filter column %q matches multiple schema columns", name)
		}
	}
	if caseInsensitive {
		for _, target := range candidates {
			if m := matchCandidate(target, true); len(m) == 1 {
				return m[0], nil
			} else if len(m) > 1 {
				return -1, perr.Errorf(perr.ErrSchemaMismatch, "filter column %q ambiguously matches multiple schema columns", name)
			}
		}
	}
	return -1, perr.Errorf(perr.ErrSchemaMismatch, "filter column %q not found in file schema", name)
}
