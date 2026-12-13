//go:build example

package main

import (
	"context"
	"log"

	"github.com/parquet-tools/parquet/reader"
	sourcehttp "github.com/parquet-tools/parquet/source/http"
)

const fileURL = "https://raw.githubusercontent.com/apache/parquet-testing/master/data/encrypt_columns_plaintext_footer.parquet.encrypted"

var (
	footerKey = []byte("0123456789012345")
	doubleKey = []byte("1234567890123450")
	floatKey  = []byte("1234567890123451")
)

func main() {
	fr, err := sourcehttp.NewHttpReader(context.Background(), fileURL, false, false, map[string]string{})
	if err != nil {
		log.Fatal("open HTTP reader: ", err)
	}
	defer fr.Close()

	pr, err := reader.NewParquetReader(
		context.Background(), fr, nil,
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey("double_field", doubleKey),
		reader.WithColumnKey("float_field", floatKey),
	)
	if err != nil {
		log.Fatal("create parquet reader: ", err)
	}
	defer pr.ReadStop(context.Background())

	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	if err != nil {
		log.Fatal("read rows: ", err)
	}
	log.Printf("%d rows", len(rows))
	for _, row := range rows {
		log.Println(row)
	}
}
