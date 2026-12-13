//go:build example

package main

import (
	"context"
	"log"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/reader"
	"github.com/parquet-tools/parquet/schema"
	"github.com/parquet-tools/parquet/source/local"
	"github.com/parquet-tools/parquet/writer"
)

type A struct {
	V1 int32 `parquet:"name=b.c, type=INT32, encoding=PLAIN"`
	V2 B     `parquet:"name=b"`
	V3 int32 `parquet:"name=c, type=INT32, encoding=PLAIN"`
}

type B struct {
	C int32 `parquet:"name=c, type=INT32, encoding=PLAIN"`
}

func main() {
	var err error
	fw, err := local.NewLocalFileWriter("/tmp/a.parquet")
	if err != nil {
		log.Println("Can't create local file", err)
		return
	}

	// write
	pw, err := writer.NewParquetWriter(
		context.Background(), fw, new(A),
		writer.WithRowGroupSize(writer.DefaultRowGroupSize),
		writer.WithPageSize(writer.DefaultPageSize),
		writer.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Println("Can't create parquet writer", err)
		return
	}
	num := 10
	for range num {
		o := A{
			V1: 1,
			V2: B{
				C: 2,
			},
			V3: 3,
		}
		if err = pw.Write(context.Background(), o); err != nil {
			log.Println("Write error", err)
		}
	}
	if err = pw.WriteStop(context.Background()); err != nil {
		log.Println("WriteStop error", err)
		return
	}
	log.Println("Write Finished")
	_ = fw.Close()

	///read all
	fr, err := local.NewLocalFileReader("/tmp/a.parquet")
	if err != nil {
		log.Println("Can't open file")
		return
	}

	pr, err := reader.NewParquetReader(context.Background(), fr, new(A), reader.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}
	num = int(pr.GetNumRows())
	os := make([]A, num)

	if err = pr.Read(context.Background(), &os); err != nil {
		log.Println("Read error", err)
	}
	log.Println(os)

	_ = pr.ReadStop(context.Background())
	_ = fr.Close()

	///read column by path
	fr, err = local.NewLocalFileReader("/tmp/a.parquet")
	if err != nil {
		log.Println("Can't open file")
		return
	}

	pr, err = reader.NewParquetReader(context.Background(), fr, new(A), reader.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}
	cn := pr.GetNumRows()
	// "." is an ordinary character in a name, so "b.c" is a single component:
	// this addresses the column literally named b.c, distinct from the nested b -> c.
	v1, _, _, _ := pr.ReadColumnByPath(context.Background(), schema.PathToStr([]string{"parquet_go_root", "b.c"}), cn)
	v2, _, _, _ := pr.ReadColumnByPath(context.Background(), schema.PathToStr([]string{"parquet_go_root", "b", "c"}), cn)
	v3, _, _, _ := pr.ReadColumnByPath(context.Background(), schema.PathToStr([]string{"parquet_go_root", "c"}), cn)
	log.Println(v1, v2, v3)

	_ = pr.ReadStop(context.Background())
	_ = fr.Close()
}
