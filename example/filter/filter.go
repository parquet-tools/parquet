//go:build example

// Demonstrates streaming rows with Reader.Rows and predicate pushdown via WithFilter.
package main

import (
	"bytes"
	"context"
	"fmt"
	"log"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/writer"
)

type Event struct {
	ID       int64  `parquet:"name=id, type=INT64, bloomfilter=true"`
	Category string `parquet:"name=category, type=BYTE_ARRAY, logicaltype=STRING"`
	Score    int32  `parquet:"name=score, type=INT32"`
}

func main() {
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(Event), writer.WithNP(1))
	if err != nil {
		log.Fatal(err)
	}
	for i := range 200 {
		cat := "alpha"
		if i%2 == 1 {
			cat = "beta"
		}
		if err := pw.Write(ctx, Event{ID: int64(i), Category: cat, Score: int32(i % 50)}); err != nil {
			log.Fatal(err)
		}
		if i == 99 {
			if err := pw.Flush(ctx, true); err != nil {
				log.Fatal(err)
			}
		}
	}
	if err := pw.WriteStop(ctx); err != nil {
		log.Fatal(err)
	}

	pred := parquet.And(
		parquet.Ge("id", 150),
		parquet.Eq("category", "alpha"),
		parquet.Lt("score", 10),
	)
	r, err := parquet.NewReader[Event](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.WithFilter(pred))
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	for ev, err := range r.Rows(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%+v\n", ev)
	}
}
