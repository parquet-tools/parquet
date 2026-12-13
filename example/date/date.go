//go:build example

package main

import (
	"context"
	"fmt"
	"log"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/reader"
	"github.com/parquet-tools/parquet/writer"
)

type DateItem struct {
	RequiredDate int32  `parquet:"name=requiredDate, type=INT32, convertedtype=DATE"`
	OptionalDate *int32 `parquet:"name=optionalDate, type=INT32, convertedtype=DATE, repetitiontype=OPTIONAL"`
	NullDate     *int32 `parquet:"name=nullDate, type=INT32, convertedtype=DATE, repetitiontype=OPTIONAL"`
}

func main() {
	var err error

	outputFile := "/tmp/date.parquet"
	pw, err := writer.CreateFile(
		context.Background(), outputFile, new(DateItem),
		writer.WithNP(2),
		writer.WithRowGroupSize(writer.DefaultRowGroupSize),
		writer.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Println("Can't create parquet writer", err)
		return
	}

	optionalDate := int32(19619)

	item := DateItem{
		RequiredDate: 19618,
		NullDate:     nil,
		OptionalDate: &optionalDate,
	}
	if err = pw.Write(context.Background(), item); err != nil {
		log.Printf("Write error %s\n", err)
	}

	if err = pw.WriteStop(context.Background()); err != nil {
		log.Printf("WriteStop error %s\n", err)
		return
	}

	log.Println("Write Finished")

	///read
	pr, err := reader.OpenFile(context.Background(), "/tmp/date.parquet", new(DateItem), reader.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}
	num := int(pr.GetNumRows())
	dateItem := make([]DateItem, num)
	if err = pr.Read(context.Background(), &dateItem); err != nil {
		log.Println("Read error", err)
	}
	fmt.Printf("RequiredDate: %v\n", dateItem[0].RequiredDate)
	fmt.Printf("OptionalDate %v\n", *dateItem[0].OptionalDate)
	fmt.Printf("NullDate: %v\n", dateItem[0].NullDate)

	_ = pr.ReadStop(context.Background())
}
