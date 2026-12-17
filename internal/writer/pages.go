package writer

import (
	"fmt"
	"sync"

	"github.com/parquet-tools/parquet/internal/schema"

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

func (pw *ParquetWriter) tableToPlainPages(name string, table *layout.Table, compressionType format.CompressionCodec, compressor *compress.Compressor) ([]*layout.Page, error) {
	pages, _, err := layout.TableToDataPagesWithOption(table, layout.PageWriteOption{
		Context:         pw.context(),
		PageSize:        int32(pw.pageSize),
		CompressType:    compressionType,
		DataPageVersion: pw.dataPageVersion,
		WriteCRC:        pw.writeCRC,
		Compressor:      compressor,
	})
	if err != nil {
		return nil, fmt.Errorf("build data pages for column [%s]: %w", columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, name), err)
	}
	return pages, nil
}

func (pw *ParquetWriter) convertTableToPages(name string, table *layout.Table) ([]*layout.Page, error) {
	// A caller may have edited the schema since the encoder was built.
	if err := schema.ValidateAnnotation(table.Schema); err != nil {
		return nil, fmt.Errorf("column [%s]: %w", columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, name), err)
	}
	compressionType := pw.tableCompressionCodec(table)
	compressor := pw.compressorForColumn(name)
	if usesDictionaryEncoding(table) {
		return pw.tableToDictPages(name, table, compressionType, compressor)
	}
	return pw.tableToPlainPages(name, table, compressionType, compressor)
}

func (pw *ParquetWriter) mergePagesMap(pagesMap map[string][]*layout.Page) {
	for name, pages := range pagesMap {
		pw.pagesMapBuf[name] = append(pw.pagesMapBuf[name], pages...)
		if state := pw.encryptionState; state != nil {
			if _, encrypted := state.columnKeys[name]; encrypted {
				pw.maxEncryptedPagesBuffered = max(pw.maxEncryptedPagesBuffered, len(pw.pagesMapBuf[name]))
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
	name    string
	existed bool
	rec     *layout.DictRecType
	snap    layout.DictSnapshot
}

func (pw *ParquetWriter) snapshotDictColumns(tableMap map[string]*layout.Table) []dictColumnRollback {
	var snaps []dictColumnRollback
	for name, table := range tableMap {
		if !usesDictionaryEncoding(table) {
			continue
		}
		if v, ok := pw.DictRecs.Load(name); ok {
			rec := v.(*layout.DictRecType)
			snaps = append(snaps, dictColumnRollback{name: name, existed: true, rec: rec, snap: rec.Snapshot()})
		} else {
			snaps = append(snaps, dictColumnRollback{name: name, existed: false})
		}
	}
	return snaps
}

func (pw *ParquetWriter) rollbackDictColumns(snaps []dictColumnRollback) {
	for _, s := range snaps {
		if s.existed {
			s.rec.Restore(s.snap)
		} else {
			pw.DictRecs.Delete(s.name)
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
	tableMap, batchRows := pw.rowEncoder.Tables(), pw.rowEncoder.NumRows()
	if len(tableMap) == 0 {
		// Schema with zero columns: track buffered rows and size directly.
		pw.rowEncoder.Reset()
		pw.size += batchBytes
		pw.numRows += batchRows
		pw.Footer.NumRows += batchRows
		return nil
	}

	snaps := pw.snapshotDictColumns(tableMap)

	names := make([]string, 0, len(tableMap))
	for name := range tableMap {
		names = append(names, name)
	}
	pageLists := make([][]*layout.Page, len(names))
	errs := make([]error, len(names))

	workers := min(int(pw.np), len(names))
	if workers <= 1 {
		for i, name := range names {
			pageLists[i], errs[i] = pw.convertTableToPages(name, tableMap[name])
		}
	} else {
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		for i, name := range names {
			sem <- struct{}{}
			wg.Add(1)
			go func(idx int, colName string, tbl *layout.Table) {
				defer wg.Done()
				defer func() { <-sem }()
				pageLists[idx], errs[idx] = pw.convertTableToPages(colName, tbl)
			}(i, name, tableMap[name])
		}
		wg.Wait()
	}

	for _, err := range errs {
		if err != nil {
			pw.rollbackDictColumns(snaps)
			return fmt.Errorf("flush objects: %w", err)
		}
	}

	pagesMap := make(map[string][]*layout.Page, len(names))
	var bloomMu sync.Mutex
	for i, name := range names {
		pw.insertBloomValues(name, tableMap[name], &bloomMu)
		pagesMap[name] = pageLists[i]
	}

	pw.rowEncoder.Reset()
	pw.mergePagesMap(pagesMap)
	pw.numRows += batchRows
	pw.Footer.NumRows += batchRows
	return nil
}
