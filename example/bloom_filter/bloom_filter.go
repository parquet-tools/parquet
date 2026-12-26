//go:build example

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet"
)

// Student represents our data model with parquet tags.
// Use `bloomfilter=true` to enable a Bloom filter for a specific column.
// Optional: `bloomfiltersize=2048` to specify the size in bytes (rounded to power of 2).
type Student struct {
	ID   int64  `parquet:"name=id, type=INT64, bloomfilter=true"`
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, bloomfilter=true, bloomfiltersize=4096"`
	Age  int32  `parquet:"name=age, type=INT32"` // No bloom filter for Age
}

func main() {
	filename := "student_bloom.parquet"

	// 1. Setup Writer and Write Data
	pw, err := parquet.CreateFile[Student](context.Background(), filename)
	if err != nil {
		log.Fatalf("Failed to create parquet writer: %v", err)
	}

	numRows := 1000
	for i := 0; i < numRows; i++ {
		stu := Student{
			ID:   int64(i),
			Name: fmt.Sprintf("student-%d", i),
			Age:  int32(18 + (i % 10)),
		}
		if err := pw.Write(context.Background(), stu); err != nil {
			log.Fatalf("Write error: %v", err)
		}
	}

	if err := pw.Close(); err != nil {
		log.Fatalf("Close error: %v", err)
	}
	fmt.Printf("Successfully wrote %d rows to %s with Bloom filters\n", numRows, filename)

	// 2. Detect Schema and Verify Bloom Filters
	// NewParquetReader with nil schema automatically detects the schema. Bloom filter state is not
	// part of it and is queried per row group from the footer below.
	pr, err := parquet.OpenFile[any](context.Background(), filename, parquet.WithNP(4))
	if err != nil {
		log.Fatalf("Failed to create parquet reader: %v", err)
	}
	defer func() { _ = pr.CloseContext(context.Background()) }()

	// Bloom filters are per row group, so they are inspected through the footer rather than
	// through the schema. BloomFilterLength is the stored size of header plus bitset; the size
	// lookup below reads the filter header alone to report the bitset size.
	fmt.Println("\nDetected Bloom Filters:")
	// The reader keeps the file's schema, so its leaves follow the column chunks of each row group.
	leaves := pr.Schema().Leaves()
	for rowGroupIndex, rowGroup := range pr.Footer().GetRowGroups() {
		for chunkIndex, columnChunk := range rowGroup.GetColumns() {
			metaData := columnChunk.GetMetaData()
			index := leaves[chunkIndex]
			column := pr.Schema().Path(index)
			if !metaData.IsSetBloomFilterOffset() {
				fmt.Printf("Row group %d | Column: %-10s | BloomFilter: Disabled\n", rowGroupIndex, column)
				continue
			}
			size, err := pr.BloomFilterSize(context.Background(), int32(rowGroupIndex), index)
			if err != nil {
				log.Fatalf("BloomFilterSize error for %s: %v", column, err)
			}
			fmt.Printf("Row group %d | Column: %-10s | BloomFilter: Enabled (bitset %d bytes, stored %d bytes)\n",
				rowGroupIndex, column, size, metaData.GetBloomFilterLength())
		}
	}

	// 3. Use BloomFilterCheck to efficiently check for values.
	fmt.Println("\nBloom Filter Query Results:")
	idColumn, err := pr.Schema().Lookup(parquet.ColumnPath{"id"})
	if err != nil {
		log.Fatalf("Lookup error for id: %v", err)
	}
	nameColumn, err := pr.Schema().Lookup(parquet.ColumnPath{"name"})
	if err != nil {
		log.Fatalf("Lookup error for name: %v", err)
	}
	queryIDs := []int64{500, 1500}
	for _, id := range queryIDs {
		found, err := pr.BloomFilterCheck(context.Background(), 0, idColumn, id)
		if err != nil {
			log.Fatalf("BloomFilterCheck error for ID %d: %v", id, err)
		}
		status := "DEFINITELY DOES NOT exist"
		if found {
			status = "MIGHT exist"
		}
		fmt.Printf("ID %d: %s\n", id, status)
	}

	queryNames := []string{"student-100", "unknown-student"}
	for _, name := range queryNames {
		found, err := pr.BloomFilterCheck(context.Background(), 0, nameColumn, name)
		if err != nil {
			log.Fatalf("BloomFilterCheck error for Name %s: %v", name, err)
		}
		status := "DEFINITELY DOES NOT exist"
		if found {
			status = "MIGHT exist"
		}
		fmt.Printf("Name %q: %s\n", name, status)
	}

	// Dump full schema as JSON for inspection
	fmt.Println("\nFull Schema JSON (first 2 columns):")
	if len(pr.Schema().Infos) > 3 {
		schemaJSON, _ := json.MarshalIndent(pr.Schema().Infos[:3], "", "  ")
		fmt.Println(string(schemaJSON))
	} else {
		schemaJSON, _ := json.MarshalIndent(pr.Schema().Infos, "", "  ")
		fmt.Println(string(schemaJSON))
	}

	// Clean up
	_ = os.Remove(filename)
}
