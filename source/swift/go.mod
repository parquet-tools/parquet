module github.com/parquet-tools/parquet/source/swift

go 1.25.0

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/apache/thrift v0.24.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-json-experiment/json v0.0.0-20260213210345-44df1a37e875 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/ncw/swift v1.0.53
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/stretchr/testify v1.12.1
	go.mongodb.org/mongo-driver/v2 v2.10.1 // indirect
	golang.org/x/sync v0.22.0 // indirect
)

require go.yaml.in/yaml/v3 v3.0.5 // indirect

require github.com/parquet-tools/parquet v0.0.0

replace github.com/parquet-tools/parquet => ../..
