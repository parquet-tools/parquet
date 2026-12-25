package writer

import (
	"fmt"
	"sync"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/layout"
)

func (pw *ParquetWriter) tableCompressionCodec(table *layout.Table) format.CompressionCodec {
	if table.Info != nil && table.Info.CompressionCodec != nil {
		return *table.Info.CompressionCodec
	}
	return pw.compressionType
}

func (pw *ParquetWriter) tableToPlainPages(table *layout.Table, compressionType format.CompressionCodec, compressor *compress.Compressor) ([]*layout.Page, error) {
	pages, _, err := layout.TableToDataPagesWithOption(table, layout.PageWriteOption{
		Context:         pw.context(),
		PageSize:        int32(pw.pageSize),
		CompressType:    compressionType,
		DataPageVersion: pw.dataPageVersion,
		WriteCRC:        pw.writeCRC,
		Compressor:      compressor,
	})
	if err != nil {
		return nil, fmt.Errorf("build data pages for column [%s]: %w", columnpath.Format(table.Path), err)
	}
	return pages, nil
}

func (pw *ParquetWriter) convertTableToPages(leaf int, table *layout.Table) ([]*layout.Page, error) {
	compressionType := pw.tableCompressionCodec(table)
	compressor := pw.compressorForColumn(leaf)
	if usesDictionaryEncoding(table) {
		return pw.tableToDictPages(leaf, table, compressionType, compressor)
	}
	return pw.tableToPlainPages(table, compressionType, compressor)
}

// mergePages adds each leaf's new pages to the row group's.
func (pw *ParquetWriter) mergePages(pageLists [][]*layout.Page) {
	if pw.pagesBuf == nil {
		pw.pagesBuf = make([][]*layout.Page, len(pageLists))
	}
	for leaf, pages := range pageLists {
		pw.pagesBuf[leaf] = append(pw.pagesBuf[leaf], pages...)
		if state := pw.encryptionState; state != nil {
			if _, encrypted := state.columnKeys[leaf]; encrypted {
				pw.maxEncryptedPagesBuffered = max(pw.maxEncryptedPagesBuffered, len(pw.pagesBuf[leaf]))
			}
		}
		for _, page := range pages {
			pw.size += int64(len(page.RawData))
			if !isDictionaryDataPage(page) {
				page.DataTable = nil // release memory
			}
		}
	}
}

type dictColumnRollback struct {
	leaf int
	rec  *layout.DictRecType // nil when the column had no recorder yet
	snap layout.DictSnapshot
}

func (pw *ParquetWriter) snapshotDictColumns(tables []*layout.Table) []dictColumnRollback {
	if pw.dictRecs == nil {
		pw.dictRecs = make([]*layout.DictRecType, len(tables))
	}
	var snaps []dictColumnRollback
	for leaf, table := range tables {
		if !usesDictionaryEncoding(table) {
			continue
		}
		snap := dictColumnRollback{leaf: leaf, rec: pw.dictRecs[leaf]}
		if snap.rec != nil {
			snap.snap = snap.rec.Snapshot()
		}
		snaps = append(snaps, snap)
	}
	return snaps
}

func (pw *ParquetWriter) rollbackDictColumns(snaps []dictColumnRollback) {
	for _, s := range snaps {
		if s.rec != nil {
			s.rec.Restore(s.snap)
		} else {
			pw.dictRecs[s.leaf] = nil
		}
	}
}

// flushTables converts the per-column buffers into data pages atomically: if any column
// fails, no pages, dictionary entries, bloom entries, or row counts are committed.
func (pw *ParquetWriter) flushTables() error {
	if pw.rowEncoder == nil || pw.rowEncoder.NumRows() == 0 {
		return nil
	}
	batchBytes := pw.rowEncoder.BufferedBytes()
	tables, batchRows := pw.rowEncoder.Tables(), pw.rowEncoder.NumRows()
	if len(tables) == 0 {
		// Schema with zero columns: track buffered rows and size directly.
		pw.rowEncoder.Reset()
		pw.size += batchBytes
		pw.numRows += batchRows
		pw.Footer.NumRows += batchRows
		return nil
	}

	snaps := pw.snapshotDictColumns(tables)

	pageLists := make([][]*layout.Page, len(tables))
	errs := make([]error, len(tables))

	workers := min(int(pw.np), len(tables))
	if workers <= 1 {
		for leaf, table := range tables {
			pageLists[leaf], errs[leaf] = pw.convertTableToPages(leaf, table)
		}
	} else {
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		for leaf, table := range tables {
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				pageLists[leaf], errs[leaf] = pw.convertTableToPages(leaf, table)
			}()
		}
		wg.Wait()
	}

	for _, err := range errs {
		if err != nil {
			pw.rollbackDictColumns(snaps)
			return fmt.Errorf("flush objects: %w", err)
		}
	}

	for leaf, table := range tables {
		pw.insertBloomValues(leaf, table)
	}

	pw.rowEncoder.Reset()
	pw.mergePages(pageLists)
	pw.numRows += batchRows
	pw.Footer.NumRows += batchRows
	return nil
}
