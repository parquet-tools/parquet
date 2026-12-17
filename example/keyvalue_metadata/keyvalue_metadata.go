//go:build example

package main

import (
	"context"
	"log"
	"time"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

type Student struct {
	Name    string  `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Age     int32   `parquet:"name=age, type=INT32, encoding=PLAIN"`
	Id      int64   `parquet:"name=id, type=INT64"`
	Weight  float32 `parquet:"name=weight, type=FLOAT"`
	Sex     bool    `parquet:"name=sex, type=BOOLEAN"`
	Day     int32   `parquet:"name=day, type=INT32, convertedtype=DATE"`
	Ignored int32   // without parquet tag and won't write
}

func main() {
	var err error

	// write
	pw, err := parquet.CreateFile[Student](
		context.Background(), "/tmp/keyvalue.parquet",
		parquet.WithRowGroupSize(parquet.DefaultRowGroupSize),
		parquet.WithPageSize(parquet.DefaultPageSize),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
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

	dataset := "students"
	if err = pw.SetKeyValueMetadata([]*format.KeyValue{{Key: "dataset", Value: &dataset}}); err != nil {
		log.Println("File metadata error", err)
		_ = pw.Close()
		return
	}
	if err = pw.Flush(context.Background()); err != nil {
		log.Println("Flush error", err)
		_ = pw.Close()
		return
	}
	const weightColumn = 3 // Weight is the fourth leaf in Student.
	unit := "kg"
	for i := range pw.Footer().RowGroups {
		if err = pw.SetColumnKeyValueMetadata(int32(i), weightColumn, []*format.KeyValue{{Key: "unit", Value: &unit}}); err != nil {
			log.Println("Column metadata error", err)
			_ = pw.Close()
			return
		}
	}

	if err = pw.Close(); err != nil {
		log.Println("Close error", err)
		return
	}
	log.Println("Write Finished")

	///read
	pr, err := parquet.OpenFile[Student](context.Background(), "/tmp/keyvalue.parquet", parquet.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}
	for _, entry := range pr.Footer().KeyValueMetadata {
		log.Println(entry.Key, entry.GetValue())
	}
	for _, group := range pr.Footer().RowGroups {
		for _, entry := range group.Columns[weightColumn].MetaData.KeyValueMetadata {
			log.Println("Weight", entry.Key, entry.GetValue())
		}
	}
	num = int(pr.NumRows())
	for range num {
		stus := make([]Student, 1)
		if _, err = pr.Read(context.Background(), stus); err != nil {
			log.Println("Read error", err)
		}
		log.Println(stus)
	}

	_ = pr.CloseContext(context.Background())
}
