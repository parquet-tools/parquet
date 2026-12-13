module github.com/parquet-tools/parquet/source/mem

go 1.25.0

require (
	github.com/apache/thrift v0.24.0 // indirect
	github.com/spf13/afero v1.15.0
	github.com/stretchr/testify v1.12.1
)

require (
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/text v0.41.0 // indirect
)

require github.com/parquet-tools/parquet v0.0.0

replace github.com/parquet-tools/parquet => ../..
