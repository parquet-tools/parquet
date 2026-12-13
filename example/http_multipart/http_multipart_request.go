//go:build example

package main

import (
	"bytes"
	"context"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"

	"github.com/parquet-tools/parquet/reader"

	source "github.com/parquet-tools/parquet/source/http"
)

type Student struct {
	Name   string  `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	Age    int32   `parquet:"name=age, type=INT32"`
	Id     int64   `parquet:"name=id, type=INT64"`
	Weight float32 `parquet:"name=weight, type=FLOAT"`
	Sex    bool    `parquet:"name=sex, type=INT32, convertedtype=BOOLEAN"`
}

func main() {
	path := "flat.parquet.keep"
	file, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		_ = file.Close()
	}()

	// create sample request
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	part, err := writer.CreateFormFile("parquet_file", filepath.Base(path))
	if err != nil {
		log.Fatal(err)
	}
	_, _ = io.Copy(part, file)
	err = writer.Close()
	if err != nil {
		log.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/upload", body)
	req.Header.Set("Content-Type", writer.FormDataContentType())

	// parse request body
	reqFile, fileHeader, err := req.FormFile("parquet_file")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		_ = reqFile.Close()
	}()

	// create readers
	fr := source.NewMultipartFileWrapper(fileHeader, reqFile)
	pr, err := reader.NewParquetReader(context.Background(), fr, new(Student), reader.WithNP(4))
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// read contents
	num := int(pr.GetNumRows())
	for range num {
		stus := make([]Student, 1)
		if err = pr.Read(context.Background(), &stus); err != nil {
			log.Println("Read error", err)
		}
		log.Println(stus)
	}
}
