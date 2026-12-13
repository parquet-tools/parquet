//go:build example

package main

import (
	"context"
	"log"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/reader"
	"github.com/parquet-tools/parquet/source/local"
	"github.com/parquet-tools/parquet/writer"
)

type (
	NameString string
	AgeInt     int32
	// A type defined from []byte writes and reads like the []byte it is defined from.
	BadgeBytes []byte
)

type Student struct {
	Name  NameString `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Age   AgeInt     `parquet:"name=age, type=INT32, encoding=PLAIN"`
	Badge BadgeBytes `parquet:"name=badge, type=BYTE_ARRAY"`
}

func main() {
	var err error
	fw, err := local.NewLocalFileWriter("/tmp/type_alias.parquet")
	if err != nil {
		log.Println("Can't create local file", err)
		return
	}

	// write
	pw, err := writer.NewParquetWriter(
		context.Background(), fw, new(Student),
		writer.WithRowGroupSize(writer.DefaultRowGroupSize),
		writer.WithPageSize(writer.DefaultPageSize),
		writer.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Println("Can't create parquet writer", err)
		return
	}
	num := 10
	for i := range num {
		stu := Student{
			Name:  "StudentName",
			Age:   AgeInt(20 + i%5),
			Badge: BadgeBytes{byte(i), 0xff},
		}
		if err = pw.Write(context.Background(), stu); err != nil {
			log.Println("Write error", err)
		}
	}
	if err = pw.WriteStop(context.Background()); err != nil {
		log.Println("WriteStop error", err)
		return
	}
	log.Println("Write Finished")
	_ = fw.Close()

	///read
	fr, err := local.NewLocalFileReader("/tmp/type_alias.parquet")
	if err != nil {
		log.Println("Can't open file")
		return
	}

	pr, err := reader.NewParquetReader(context.Background(), fr, new(Student), reader.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}
	num = int(pr.GetNumRows())
	stus := make([]Student, num)
	if err = pr.Read(context.Background(), &stus); err != nil {
		log.Println("Read error", err)
	}
	log.Println(stus)

	_ = pr.ReadStop(context.Background())
	_ = fr.Close()
}
