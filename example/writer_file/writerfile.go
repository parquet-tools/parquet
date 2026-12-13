//go:build example

package main

import (
	"bytes"
	"context"
	"log"
	"time"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/writer"

	"github.com/parquet-tools/parquet/source/writerfile"
)

type Student struct {
	Name   string  `parquet:"name=name, type=UTF8, encoding=PLAIN_DICTIONARY"`
	Age    int32   `parquet:"name=age, type=INT32"`
	Id     int64   `parquet:"name=id, type=INT64"`
	Weight float32 `parquet:"name=weight, type=FLOAT"`
	Sex    bool    `parquet:"name=sex, type=BOOLEAN"`
	Day    int32   `parquet:"name=day, type=DATE"`
}

func main() {
	var err error
	buf := new(bytes.Buffer)
	fw := writerfile.NewWriterFile(buf)

	// write
	pw, err := writer.NewParquetWriter(
		context.Background(), fw, new(Student),
		writer.WithRowGroupSize(writer.DefaultRowGroupSize),
		writer.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Println("Can't create parquet writer", err)
		return
	}
	num := 10
	for i := range num {
		stu := Student{
			Name:   "StudentName",
			Age:    int32(20 + i%5),
			Id:     int64(i),
			Weight: float32(50.0 + float32(i)*0.1),
			Sex:    bool(i%2 == 0),
			Day:    int32(time.Now().Unix() / 3600 / 24),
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
	log.Println(buf)
}
