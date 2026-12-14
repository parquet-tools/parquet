package writer

import (
	"strings"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
)

// SetDistinctCount sets a caller-supplied distinct count for column on the row group currently
// being buffered. Counts are cleared after each row group is flushed. A count overrides any
// dictionary-derived distinct count, is suppressed when the column sets omitstats=true, and is
// validated against the column chunk's non-null value count at flush time.
func (pw *ParquetWriter) SetDistinctCount(column string, count int64) error {
	if err := pw.checkWritable(); err != nil {
		return err
	}
	if count < 0 {
		return perr.Errorf(perr.ErrInvalidOption, "SetDistinctCount: count must be non-negative, got %d", count)
	}
	inPath, ok := pw.resolveLeafColumn(column)
	if !ok {
		return perr.Errorf(perr.ErrSchemaMismatch, "SetDistinctCount: unknown leaf column %q", column)
	}
	if pw.distinctCounts == nil {
		pw.distinctCounts = make(map[string]int64)
	}
	pw.distinctCounts[inPath] = count
	return nil
}

func (pw *ParquetWriter) resolveLeafColumn(column string) (string, bool) {
	sh := pw.SchemaHandler
	if sh == nil || column == "" {
		return "", false
	}
	isLeaf := func(inPath string) bool {
		idx, ok := sh.MapIndex[inPath]
		if !ok || int(idx) >= len(sh.SchemaElements) {
			return false
		}
		return idx != 0 && sh.SchemaElements[idx].GetNumChildren() == 0
	}

	rootEx := sh.GetRootExName()
	rootIn := sh.GetRootInName()

	// 1. Rootless external path (exact, preserving literal dots).
	if inPath, ok := sh.ExPathToInPath[rootEx+common.ParGoPathDelimiter+column]; ok && isLeaf(inPath) {
		return inPath, true
	}
	// 2. Rootless internal path.
	if candidate := rootIn + common.ParGoPathDelimiter + column; isLeaf(candidate) {
		return candidate, true
	}
	// 3. Full external or internal path already including root prefix.
	if inPath, ok := sh.ExPathToInPath[column]; ok && isLeaf(inPath) {
		return inPath, true
	}
	if isLeaf(column) {
		return column, true
	}
	// 4. Dot-separated nested path fallback (e.g. "user.id").
	if strings.Contains(column, ".") {
		joined := strings.Join(strings.Split(column, "."), common.ParGoPathDelimiter)
		if inPath, ok := sh.ExPathToInPath[rootEx+common.ParGoPathDelimiter+joined]; ok && isLeaf(inPath) {
			return inPath, true
		}
		if candidate := rootIn + common.ParGoPathDelimiter + joined; isLeaf(candidate) {
			return candidate, true
		}
	}
	return "", false
}

func (pw *ParquetWriter) applyDistinctCount(name string, chunk *layout.Chunk) error {
	count, ok := pw.distinctCounts[name]
	if !ok || chunk == nil || chunk.ChunkHeader == nil || chunk.ChunkHeader.MetaData == nil {
		return nil
	}
	if idx, exists := pw.SchemaHandler.MapIndex[name]; exists && int(idx) < len(pw.SchemaHandler.Infos) {
		if info := pw.SchemaHandler.Infos[idx]; info != nil && info.OmitStats {
			return nil
		}
	}
	md := chunk.ChunkHeader.MetaData
	var nullCount int64
	if md.Statistics != nil && md.Statistics.IsSetNullCount() {
		nullCount = md.Statistics.GetNullCount()
	}
	nonNull := md.GetNumValues() - nullCount
	if count > nonNull {
		return perr.Errorf(
			perr.ErrInvalidOption,
			"SetDistinctCount: column %s distinct count %d exceeds non-null value count %d",
			columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, name),
			count,
			nonNull,
		)
	}
	if md.Statistics == nil {
		md.Statistics = format.NewStatistics()
	}
	v := count
	md.Statistics.DistinctCount = &v
	return nil
}
