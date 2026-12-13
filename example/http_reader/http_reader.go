//go:build example

package main

import (
	"context"
	"fmt"
	"os"

	"github.com/parquet-tools/parquet/reader"

	"github.com/parquet-tools/parquet/source/http"
)

func main() {
	httpReader, err := http.NewReader(
		context.Background(), "https://pandemicdatalake.blob.core.windows.net/public/curated/covid-19/bing_covid-19_data/latest/bing_covid-19_data.parquet",
	)
	if err != nil {
		fmt.Println("failed to create HTTP reader:", err.Error())
		os.Exit(1)
	}
	defer func() { _ = httpReader.Close() }()
	parquetReader, err := reader.NewParquetReader(context.Background(), httpReader, httpReader.Size(), nil, reader.WithNP(4))
	if err != nil {
		fmt.Println("failed to create Parquet reader:", err.Error())
		os.Exit(1)
	}
	fmt.Println("Row count:", parquetReader.GetNumRows())
}
