//go:build example

package main

import (
	"context"
	"log"

	"github.com/parquet-tools/parquet"

	"github.com/parquet-tools/parquet/source/hdfs"
)

type Student struct {
	Name   string  `parquet:"name=name, type=UTF8"`
	Age    int32   `parquet:"name=age, type=INT32"`
	Id     int64   `parquet:"name=id, type=INT64"`
	Weight float32 `parquet:"name=weight, type=FLOAT"`
	Sex    bool    `parquet:"name=sex, type=BOOLEAN"`
}

func main() {
	var err error
	ctx := context.Background()
	// write
	fw, err := hdfs.NewWriter(ctx, []string{"localhost:9000"}, "/flat.parquet", hdfs.WithUser("root"))
	if err != nil {
		log.Println("Can't create hdfs file", err)
		return
	}
	pw, err := parquet.NewWriter[Student](context.Background(), fw)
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
		}
		if err = pw.Write(context.Background(), stu); err != nil {
			log.Println("Write error", err)
		}
	}
	if err = pw.Close(); err != nil {
		log.Println("Close error", err)
	}
	log.Println("Write Finished")
	_ = fw.Close()

	///read
	fr, err := hdfs.NewReader(ctx, []string{"localhost:9000"}, "/flat.parquet")
	if err != nil {
		log.Println("Can't open hdfs file", err)
		return
	}
	pr, err := parquet.NewReader[Student](context.Background(), fr, fr.Size(), parquet.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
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
	_ = fr.Close()
}
