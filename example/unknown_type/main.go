//go:build example

package main

import (
	"context"
	"fmt"
	"log"

	"github.com/parquet-tools/parquet/reader"
	"github.com/parquet-tools/parquet/source/local"
	"github.com/parquet-tools/parquet/writer"
)

// Row contains an always-null column using the UNKNOWN logical type.
// NullCol must be *int32 (OPTIONAL INT32) and must always be written as nil.
type Row struct {
	ID      int32  `parquet:"name=id, type=INT32"`
	NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
}

func main() {
	const path = "/tmp/unknown-type.parquet"

	// Write
	fw, err := local.NewLocalFileWriter(path)
	if err != nil {
		log.Fatal(err)
	}
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(Row), writer.WithNP(1))
	if err != nil {
		log.Fatal(err)
	}
	for i := range 3 {
		if err := pw.Write(context.Background(), Row{ID: int32(i + 1), NullCol: nil}); err != nil {
			log.Fatal(err)
		}
	}
	if err := pw.WriteStop(context.Background()); err != nil {
		log.Fatal(err)
	}
	_ = fw.Close()

	// Read
	fr, err := local.NewLocalFileReader(path)
	if err != nil {
		log.Fatal(err)
	}
	pr, err := reader.NewParquetReader(context.Background(), fr, new(Row), reader.WithNP(1))
	if err != nil {
		log.Fatal(err)
	}
	defer pr.ReadStop(context.Background())

	rows := make([]Row, pr.GetNumRows())
	if err := pr.Read(context.Background(), &rows); err != nil {
		log.Fatal(err)
	}
	for _, r := range rows {
		fmt.Printf("ID=%d NullCol=%v\n", r.ID, r.NullCol)
	}
}
