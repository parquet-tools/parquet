//go:build example

package main

import (
	"context"
	"log"

	"github.com/parquet-tools/parquet"
	sourcehttp "github.com/parquet-tools/parquet/source/http"
)

const fileURL = "https://raw.githubusercontent.com/apache/parquet-testing/master/data/encrypt_columns_plaintext_footer.parquet.encrypted"

var (
	footerKey = []byte("0123456789012345")
	doubleKey = []byte("1234567890123450")
	floatKey  = []byte("1234567890123451")
)

func main() {
	fr, err := sourcehttp.NewReader(context.Background(), fileURL)
	if err != nil {
		log.Fatal("open HTTP reader: ", err)
	}
	defer fr.Close()

	pr, err := parquet.NewReader[any](
		context.Background(), fr, fr.Size(),
		parquet.WithFooterKey(footerKey),
		parquet.WithColumnKey(parquet.ColumnPath{"double_field"}, doubleKey),
		parquet.WithColumnKey(parquet.ColumnPath{"float_field"}, floatKey),
	)
	if err != nil {
		log.Fatal("create parquet reader: ", err)
	}
	defer pr.CloseContext(context.Background())

	rows := make([]any, int(pr.NumRows()))
	_, err = pr.Read(context.Background(), rows)
	if err != nil {
		log.Fatal("read rows: ", err)
	}
	log.Printf("%d rows", len(rows))
	for _, row := range rows {
		log.Println(row)
	}
}
