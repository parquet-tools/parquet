package writer

import (
	"fmt"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/internal/bloomfilter"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
)

func (pw *ParquetWriter) writeBloomFilters() error {
	if len(pw.bloomFilterData) == 0 {
		return nil
	}
	idx := 0
	for _, rowGroup := range pw.Footer.RowGroups {
		for _, columnChunk := range rowGroup.Columns {
			data := pw.bloomFilterData[idx]
			idx++
			if data == nil {
				continue
			}
			if _, err := pw.write(data); err != nil {
				return fmt.Errorf("write bloom filter: %w", err)
			}
			pos := pw.offset
			columnChunk.MetaData.BloomFilterOffset = &pos
			totalLen := int32(len(data))
			columnChunk.MetaData.BloomFilterLength = &totalLen
			pw.offset += int64(totalLen)
		}
	}
	return nil
}

func (pw *ParquetWriter) insertBloomValues(leaf int, table *layout.Table) {
	bf, ok := pw.bloomFilters[leaf]
	if !ok || table.Schema.Type == nil {
		return
	}
	for _, val := range table.Values {
		if val == nil {
			continue
		}
		if h, hashErr := bloomfilter.HashValue(val, *table.Schema.Type); hashErr == nil {
			bf.Insert(h)
		}
	}
}

func (pw *ParquetWriter) serializeBloomFilters() error {
	if len(pw.bloomFilters) == 0 {
		return nil
	}
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	rowGroup := pw.Footer.RowGroups[len(pw.Footer.RowGroups)-1]
	rowGroupOrdinal := int16(len(pw.Footer.RowGroups) - 1)
	if rowGroup.IsSetOrdinal() {
		rowGroupOrdinal = rowGroup.GetOrdinal()
	}
	// Column k of a row group is leaf k, as buildChunks makes it.
	for leaf, cc := range rowGroup.Columns {
		path := columnpath.Format(cc.MetaData.GetPathInSchema())
		bf, ok := pw.bloomFilters[leaf]
		if !ok {
			pw.bloomFilterData = append(pw.bloomFilterData, nil)
			continue
		}
		headerBuf, err := ts.Write(pw.context(), bf.Header())
		if err != nil {
			return fmt.Errorf("serialize bloom filter header for column %s: %w", path, err)
		}
		classification := pw.classifyColumn(leaf)
		if classification.Kind == columnEncryptionPlaintext {
			// Plaintext columns get plain bloom filter modules: serialized
			// header followed by the raw bitset, no AAD-wrapped encryption.
			pw.bloomFilterData = append(pw.bloomFilterData, append(headerBuf, bf.Bitset()...))
			continue
		}
		headerModule, err := pw.encryptThriftModule(classification.Key, encryption.ModuleBloomFilterHeader, rowGroupOrdinal, int16(leaf), headerBuf)
		if err != nil {
			return fmt.Errorf("encrypt bloom filter header for column %s: %w", path, err)
		}
		bitsetModule, err := pw.encryptThriftModule(classification.Key, encryption.ModuleBloomFilterBitset, rowGroupOrdinal, int16(leaf), bf.Bitset())
		if err != nil {
			return fmt.Errorf("encrypt bloom filter bitset for column %s: %w", path, err)
		}
		pw.bloomFilterData = append(pw.bloomFilterData, append(headerModule, bitsetModule...))
	}
	return pw.initBloomFilters()
}

// initBloomFilters creates bloom filters for columns tagged bloomfilter=true, rejecting a
// bloomfiltersize outside [bloomfilter.MinBytes, bloomfilter.MaxBytes].
func (pw *ParquetWriter) initBloomFilters() error {
	if pw.SchemaHandler == nil {
		return nil
	}
	pw.bloomFilters = make(map[int]*bloomfilter.Filter)
	for i, info := range pw.SchemaHandler.Infos {
		if info == nil {
			continue
		}
		enabled, size := info.BloomFilterConfig()
		if !enabled {
			continue
		}
		numBytes := int(size)
		if numBytes <= 0 {
			numBytes = bloomfilter.DefaultNumBytes
		} else if numBytes < bloomfilter.MinBytes || numBytes > bloomfilter.MaxBytes {
			return fmt.Errorf("column %s: bloomfiltersize %d is out of valid range [%d, %d]",
				schema.Display(pw.SchemaHandler, int32(i)), numBytes, bloomfilter.MinBytes, bloomfilter.MaxBytes)
		}
		// Only a leaf has a column chunk to filter.
		if leaf := schema.LeafOrdinal(pw.SchemaHandler, int32(i)); leaf >= 0 {
			pw.bloomFilters[leaf] = bloomfilter.New(numBytes)
		}
	}
	return nil
}
