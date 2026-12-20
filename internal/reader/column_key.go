package reader

import (
	"strings"

	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// lookupColumnKey returns the key for a rootless file path from column crypto metadata.
func (pr *ParquetReader) lookupColumnKey(path []string) ([]byte, bool) {
	// ReadFooter has already rekeyed the configured keys by their exact file paths.
	key, ok := pr.columnKeys[common.PathToStr(path)]
	return key, ok
}

// resolveColumnKeyPaths rekeys the configured keys by the leaf of fileSchema each path names.
func (pr *ParquetReader) resolveColumnKeyPaths(fileSchema *schema.SchemaHandler) error {
	if len(pr.columnKeys) == 0 {
		return nil
	}
	// Keys name file columns, so the reader's own schema, which can project or rename the root, plays no part.
	rootExName := fileSchema.GetRootExName()
	valid := leafColumnFullExternalPaths(fileSchema)
	resolved := make(map[string][]byte, len(pr.columnKeys))
	for path, key := range pr.columnKeys {
		parts := common.StrToPath(path)
		matchedPath, ok, ambiguous := pr.matchLeafColumnFullExternalPath(valid, common.PathToStr(append([]string{rootExName}, parts...)))
		if ambiguous {
			return perr.Errorf(perr.ErrSchemaMismatch,
				"WithColumnKey: path %s ambiguously matches multiple schema columns when WithCaseInsensitive is enabled",
				columnpath.Format(parts),
			)
		}
		if !ok {
			return perr.Errorf(perr.ErrSchemaMismatch,
				"WithColumnKey: path %s does not match any schema column",
				columnpath.Format(parts),
			)
		}
		filePath := common.StrToPath(matchedPath)[1:]
		if _, exists := resolved[common.PathToStr(filePath)]; exists {
			return perr.Errorf(perr.ErrSchemaMismatch,
				"WithColumnKey: multiple configured paths resolve to schema column %s",
				columnpath.Format(filePath),
			)
		}
		resolved[common.PathToStr(filePath)] = key
	}
	pr.columnKeys = resolved
	return nil
}

// lookupColumnKeyPath returns the key and the caller's spelling of its path.
func (pr *ParquetReader) lookupColumnKeyPath(path string) ([]byte, string, bool) {
	if key, ok := pr.columnKeys[path]; ok {
		return key, path, true
	}
	if !pr.caseInsensitive {
		return nil, "", false
	}
	foldedPath := strings.ToLower(path)
	for configuredPath, key := range pr.columnKeys {
		if strings.ToLower(configuredPath) == foldedPath {
			return key, configuredPath, true
		}
	}
	return nil, "", false
}

func (pr *ParquetReader) matchLeafColumnFullExternalPath(valid map[string]struct{}, path string) (string, bool, bool) {
	if _, ok := valid[path]; ok {
		return path, true, false
	}
	if !pr.caseInsensitive {
		return "", false, false
	}
	foldedPath := strings.ToLower(path)
	var match string
	for validPath := range valid {
		if strings.ToLower(validPath) != foldedPath {
			continue
		}
		if match != "" {
			return "", false, true
		}
		match = validPath
	}
	if match == "" {
		return "", false, false
	}
	return match, true, false
}

// leafColumnFullExternalPaths returns full external paths for leaf columns.
func leafColumnFullExternalPaths(sh *schema.SchemaHandler) map[string]struct{} {
	paths := make(map[string]struct{})
	for _, inPath := range sh.ValueColumns {
		if exPath, ok := sh.InPathToExPath[inPath]; ok {
			paths[exPath] = struct{}{}
		}
	}
	return paths
}
