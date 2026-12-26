//go:build example

package main

import (
	"context"
	"log"
	"time"

	"github.com/parquet-tools/parquet"
)

type Student struct {
	Name   string           `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	Age    int32            `parquet:"name=age, type=INT32"`
	Id     int64            `parquet:"name=id, type=INT64"`
	Weight float32          `parquet:"name=weight, type=FLOAT"`
	Sex    bool             `parquet:"name=sex, type=BOOLEAN"`
	Day    int32            `parquet:"name=day, type=INT32, convertedtype=DATE"`
	Class  []string         `parquet:"name=class, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	Score  map[string]int32 `parquet:"name=score, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
}

func main() {
	var err error
	// write
	pw, err := parquet.CreateFile[Student](context.Background(), "/tmp/column.parquet")
	if err != nil {
		log.Println("Can't create parquet writer", err)
		return
	}
	num := int64(10)
	for i := range num {
		stu := Student{
			Name:   "StudentName",
			Age:    int32(20 + i%5),
			Id:     int64(i),
			Weight: float32(50.0 + float32(i)*0.1),
			Sex:    bool(i%2 == 0),
			Day:    int32(time.Now().Unix() / 3600 / 24),
			Class:  []string{"Math", "Physics", "Algorithm"},
			Score:  map[string]int32{"Math": int32(100 - i), "Physics": int32(100 - i), "Algorithm": int32(100 - i)},
		}
		if err = pw.Write(context.Background(), stu); err != nil {
			log.Println("Write error", err)
		}
	}
	if err = pw.Close(); err != nil {
		log.Println("Close error", err)
	}
	log.Println("Write Finished")

	var names, classes, scores_key, scores_value, ids []any
	var rls, dls []int32

	// read
	pr, err := parquet.OpenColumnFile(context.Background(), "/tmp/column.parquet", parquet.WithNP(4))
	if err != nil {
		log.Println("Can't create column reader", err)
		return
	}
	num = int64(pr.NumRows())

	// Look a column up by its path once, then read and skip it by its index.
	sh := pr.Schema()
	column := func(path ...string) int32 {
		index, err := sh.Lookup(path)
		if err != nil {
			log.Fatalln("Can't find column", err)
		}
		return index
	}

	// skip the first five rows
	name := column("name")
	_ = pr.SkipColumnRows(context.Background(), name, 5)
	names, rls, dls, err = pr.ReadColumn(context.Background(), name, num)
	log.Println("name", names, rls, dls, err)

	classes, rls, dls, err = pr.ReadColumn(context.Background(), column("class", "list", "element"), num)
	log.Println("class", classes, rls, dls, err)

	scores_key, _, _, err = pr.ReadColumn(context.Background(), column("score", "key_value", "key"), num)
	log.Println("score key", scores_key, err)
	scores_value, _, _, err = pr.ReadColumn(context.Background(), column("score", "key_value", "value"), num)
	log.Println("score value", scores_value, err)

	// Leaves lists every leaf column's index in schema order; the third is id.
	id := sh.Leaves()[2]
	_ = pr.SkipColumnRows(context.Background(), id, 5) // skip the first five rows
	ids, _, _, _ = pr.ReadColumn(context.Background(), id, num)
	log.Println(ids)

	_ = pr.CloseContext(context.Background())
}
