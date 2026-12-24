package writer

import (
	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// SetDistinctCount sets the distinct count of the leaf column at path for the open row group.
func (pw *ParquetWriter) SetDistinctCount(path columnpath.Path, count int64) error {
	if err := pw.checkWritable(); err != nil {
		return err
	}
	if count < 0 {
		return perr.Errorf(perr.ErrInvalidOption, "SetDistinctCount: count must be non-negative, got %d", count)
	}
	index, err := schema.LookupLeaf(pw.SchemaHandler, path)
	if err != nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "SetDistinctCount: %w", err)
	}
	if pw.distinctCounts == nil {
		pw.distinctCounts = make(map[string]int64)
	}
	pw.distinctCounts[pw.SchemaHandler.IndexMap[index]] = count
	return nil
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
			schema.DisplayPath(pw.SchemaHandler, name),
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
