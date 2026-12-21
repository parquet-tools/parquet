package reader

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
)

// InternalFooter returns a copy of Footer in internal Go names, or an error if those names would be ambiguous.
func (pr *ParquetReader) InternalFooter() (*format.FileMetaData, error) {
	if pr == nil || pr.Footer == nil {
		return nil, nil
	}
	footer, err := cloneFileMetaData(pr.Footer)
	if err != nil {
		return nil, fmt.Errorf("clone footer: %w", err)
	}
	if err := renameFooterSchema(pr.SchemaHandler, pr.fileSchemaHandler, footer, pr.caseInsensitive); err != nil {
		return nil, fmt.Errorf("convert footer names: %w", err)
	}
	return footer, nil
}

func cloneFileMetaData(footer *format.FileMetaData) (*format.FileMetaData, error) {
	if footer == nil {
		return nil, nil
	}
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	buf, err := ts.Write(context.Background(), footer)
	if err != nil {
		return nil, fmt.Errorf("encode file metadata: %w", err)
	}
	return readFileMetaDataFromBytes(context.Background(), buf)
}

// renameFooterSchema converts footer names to the internal names of sh, leaving footer unchanged on error.
func renameFooterSchema(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, footer *format.FileMetaData, caseInsensitive bool) error {
	if sh == nil || len(sh.Infos) == 0 || sh.Infos[0] == nil || footer == nil || len(footer.Schema) == 0 {
		return nil
	}
	// The file schema keeps the file's own names however often footer is renamed.
	fileSH := fileSchema()
	if fileSH == nil || len(fileSH.SchemaElements) != len(footer.Schema) {
		return errors.New("footer schema is malformed")
	}
	names, leafPaths, err := internalSchemaNames(sh, fileSH, caseInsensitive)
	if err != nil {
		return err
	}
	// Chunks follow schema leaf order, so they match by position: their paths may already be converted.
	for i, rowGroup := range footer.RowGroups {
		if rowGroup != nil && len(rowGroup.Columns) != len(leafPaths) {
			return fmt.Errorf("row group %d has %d column chunks for %d leaf columns", i, len(rowGroup.Columns), len(leafPaths))
		}
	}
	for i, element := range footer.Schema {
		if element != nil {
			element.Name = names[i]
		}
	}
	for _, rowGroup := range footer.RowGroups {
		if rowGroup == nil {
			continue
		}
		for i, chunk := range rowGroup.Columns {
			if chunk != nil && chunk.MetaData != nil {
				chunk.MetaData.PathInSchema = slices.Clone(leafPaths[i])
			}
		}
	}
	return nil
}

// internalSchemaNames returns the internal name of each file schema element and each leaf's path in those names.
func internalSchemaNames(sh, fileSH *schema.SchemaHandler, caseInsensitive bool) ([]string, [][]string, error) {
	elements := fileSH.SchemaElements
	parents, err := schemaParents(elements)
	if err != nil {
		return nil, nil, err
	}
	names := make([]string, len(elements))
	if sh == fileSH {
		for i, info := range sh.Infos {
			names[i] = info.InName
		}
		paths := make([][]string, len(sh.ValueColumns))
		for i, path := range sh.ValueColumns {
			paths[i] = common.StrToPath(path)[1:]
		}
		return names, paths, nil
	}
	resolve := footerPathResolver(sh, fileSH, caseInsensitive)
	matched := make([]bool, len(elements))
	exPaths := make([][]string, len(elements))
	for i := 1; i < len(elements); i++ {
		exPaths[i] = append(slices.Clone(exPaths[parents[i]]), elements[i].Name)
		if elements[i].GetNumChildren() > 0 {
			continue
		}
		inPath, ok := resolve(exPaths[i])
		if !ok {
			continue
		}
		// Leaves name their groups, as a group matched alone may fold onto another group.
		inNames := common.StrToPath(inPath)
		for j, k := i, len(inNames)-1; j > 0 && k > 0; j, k = parents[j], k-1 {
			if matched[j] && names[j] != inNames[k] {
				return nil, nil, fmt.Errorf("column %s matches both %q and %q", columnpath.Format(exPaths[j]), names[j], inNames[k])
			}
			names[j], matched[j] = inNames[k], true
		}
	}

	type sibling struct {
		parent int
		name   string
	}
	used := make(map[sibling]bool, len(elements))
	inPaths := make([][]string, len(elements))
	var leafPaths [][]string
	names[0] = sh.Infos[0].InName
	for i := 1; i < len(elements); i++ {
		if !matched[i] {
			names[i] = elements[i].Name
		}
		if used[sibling{parents[i], names[i]}] {
			return nil, nil, fmt.Errorf("column %s would share internal name %q with a sibling", columnpath.Format(exPaths[i]), names[i])
		}
		used[sibling{parents[i], names[i]}] = true
		inPaths[i] = append(slices.Clone(inPaths[parents[i]]), names[i])
		if elements[i].GetNumChildren() == 0 {
			leafPaths = append(leafPaths, inPaths[i])
		}
	}
	return names, leafPaths, nil
}

// schemaParents returns the index of each schema element's parent, with -1 for the root.
func schemaParents(elements []*format.SchemaElement) ([]int, error) {
	type group struct {
		index     int
		remaining int32
	}
	parents := make([]int, len(elements))
	parents[0] = -1
	stack := []group{{index: 0, remaining: elements[0].GetNumChildren()}}
	for i := 1; i < len(elements); i++ {
		for len(stack) > 0 && stack[len(stack)-1].remaining == 0 {
			stack = stack[:len(stack)-1]
		}
		if len(stack) == 0 {
			return nil, fmt.Errorf("schema element %d is outside the root", i)
		}
		parents[i] = stack[len(stack)-1].index
		stack[len(stack)-1].remaining--
		if n := elements[i].GetNumChildren(); n > 0 {
			stack = append(stack, group{index: i, remaining: n})
		}
	}
	return parents, nil
}

// footerPathResolver maps a rootless file path to the reader's internal path, reporting whether it matched.
func footerPathResolver(sh, fileSH *schema.SchemaHandler, caseInsensitive bool) func([]string) (string, bool) {
	// Reads resolve each LIST and MAP level on its own, and the footer must name the columns they read.
	resolver := newColumnResolver(sh, func() *schema.SchemaHandler { return fileSH }, caseInsensitive, false)
	return func(path []string) (string, bool) {
		inPath, match := resolver.resolve(path)
		return inPath, match != matchNone
	}
}
