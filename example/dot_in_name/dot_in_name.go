//go:build example

package main

import (
	"context"
	"log"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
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

	// write
	pw, err := parquet.CreateFile[A](
		context.Background(), "/tmp/a.parquet",
		parquet.WithRowGroupSize(parquet.DefaultRowGroupSize),
		parquet.WithPageSize(parquet.DefaultPageSize),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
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
	if err = pw.Close(); err != nil {
		log.Println("Close error", err)
		return
	}
	log.Println("Write Finished")

	///read all
	pr, err := parquet.OpenFile[A](context.Background(), "/tmp/a.parquet", parquet.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}
	num = int(pr.NumRows())
	os := make([]A, num)

	if _, err = pr.Read(context.Background(), os); err != nil {
		log.Println("Read error", err)
	}
	log.Println(os)

	_ = pr.CloseContext(context.Background())

	///read column by path
	cr, err := parquet.OpenColumnFile(context.Background(), "/tmp/a.parquet", parquet.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}
	cn := cr.NumRows()
	// "." is an ordinary character in a name, so "b.c" is a single component:
	// this addresses the column literally named b.c, distinct from the nested b -> c.
	for _, path := range []parquet.ColumnPath{{"b.c"}, {"b", "c"}, {"c"}} {
		index, err := cr.Schema().Lookup(path)
		if err != nil {
			log.Println("Can't find column", path, err)
			return
		}
		values, _, _, _ := cr.ReadColumn(context.Background(), index, cn)
		log.Println(path, values)
	}

	_ = cr.CloseContext(context.Background())
}
