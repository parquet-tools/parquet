package schema

import "github.com/parquet-tools/parquet/internal/common"

// PathDelimiter separates path segments in internal column path strings.
const PathDelimiter = common.ParGoPathDelimiter

// PathToStr joins column path segments with PathDelimiter.
func PathToStr(path []string) string {
	return common.PathToStr(path)
}

// StrToPath splits a PathDelimiter-separated column path string into segments.
func StrToPath(str string) []string {
	return common.StrToPath(str)
}
