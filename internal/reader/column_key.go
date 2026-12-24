package reader

import (
	"errors"
	"slices"

	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// columnKeyOption is a decryption key that WithColumnKey set for a column's file path.
type columnKeyOption struct {
	path columnpath.Path
	key  []byte
}

// lookupColumnKey returns the key for a leaf's rootless file path from column crypto metadata.
func (pr *ParquetReader) lookupColumnKey(path []string) ([]byte, bool) {
	// ReadFooter has already resolved the configured keys to the leaves of the file schema.
	if len(pr.resolvedColumnKeys) == 0 {
		return nil, false
	}
	index, err := schema.LookupLeaf(pr.columnKeySchema, path)
	if err != nil {
		return nil, false
	}
	key, ok := pr.resolvedColumnKeys[index]
	return key, ok
}

// resolveColumnKeyPaths finds the leaf of fileSchema that each configured key names.
func (pr *ParquetReader) resolveColumnKeyPaths(fileSchema *schema.SchemaHandler) error {
	if len(pr.columnKeys) == 0 {
		return nil
	}
	// Keys name file columns, so the reader's own schema, which can project or rename the root, plays no part.
	paths := &schemaPaths{sh: fileSchema}
	resolved := make(map[int32][]byte, len(pr.columnKeys))
	for _, option := range pr.columnKeys {
		index, err := pr.columnKeyLeaf(paths, option.path)
		if err != nil {
			return err
		}
		if _, exists := resolved[index]; exists {
			return perr.Errorf(perr.ErrSchemaMismatch,
				"WithColumnKey: multiple configured paths resolve to schema column %s",
				schema.ColumnPath(fileSchema, index),
			)
		}
		resolved[index] = option.key
	}
	pr.resolvedColumnKeys, pr.columnKeySchema = resolved, fileSchema
	return nil
}

// columnKeyLeaf returns the leaf of the file schema at path, or with WithCaseInsensitive the one leaf it names when case is ignored.
func (pr *ParquetReader) columnKeyLeaf(file *schemaPaths, path columnpath.Path) (int32, error) {
	index, err := schema.LookupLeaf(file.sh, path)
	if err == nil {
		return index, nil
	}
	if errors.Is(err, perr.ErrSchemaMismatch) {
		return -1, perr.Errorf(perr.ErrSchemaMismatch, "WithColumnKey: ambiguous column path %s", path)
	}
	if pr.caseInsensitive {
		switch matches := file.foldedMatches(path, true); len(matches) {
		case 1:
			return matches[0], nil
		case 0:
		default:
			return -1, perr.Errorf(perr.ErrSchemaMismatch,
				"WithColumnKey: path %s ambiguously matches multiple schema columns when WithCaseInsensitive is enabled", path)
		}
	}
	return -1, perr.Errorf(perr.ErrSchemaMismatch, "WithColumnKey: path %s does not match any schema column", path)
}

// setColumnKey records key for path, replacing an earlier key for the same path.
func (pr *ParquetReader) setColumnKey(path columnpath.Path, key []byte) {
	option := columnKeyOption{path: slices.Clone(path), key: key}
	id := columnpath.Key(path)
	if i, ok := pr.columnKeyIndex[id]; ok {
		pr.columnKeys[i] = option
		return
	}
	if pr.columnKeyIndex == nil {
		pr.columnKeyIndex = make(map[string]int)
	}
	pr.columnKeyIndex[id] = len(pr.columnKeys)
	pr.columnKeys = append(pr.columnKeys, option)
}
