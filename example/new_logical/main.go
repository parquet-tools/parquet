//go:build example

package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"log"

	"github.com/parquet-tools/parquet/format"

	"github.com/parquet-tools/parquet"
)

// Row showcases newly added logical types
type Row struct {
	// FLOAT16 stored as FIXED[2]
	F16 []byte `parquet:"name=F16, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16"`

	// INTEGER logical type examples
	I8  int32 `parquet:"name=I8, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=8, logicaltype.issigned=true"`
	U16 int32 `parquet:"name=U16, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=16, logicaltype.issigned=false"`

	// UUID (not new, but a useful reference)
	UUID []byte `parquet:"name=UUID, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"`
}

func main() {
	// write
	pw, err := parquet.CreateFile[Row](
		context.Background(), "/tmp/new-logical.parquet",
		parquet.WithNP(1),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Fatal(err)
	}

	// 3 sample rows
	rows := []Row{
		{F16: parquet.Float32ToFloat16(0.5), I8: -10, U16: 1000, UUID: hexToFixed16("0123456789abcdef0123456789abcdef")},
		{F16: parquet.Float32ToFloat16(1.0), I8: 0, U16: 65535 - 100, UUID: hexToFixed16("89abcdef012345670123456789abcdef")},
		{F16: parquet.Float32ToFloat16(-2.0), I8: 120, U16: 42, UUID: hexToFixed16("00112233445566778899aabbccddeeff")},
	}
	for _, r := range rows {
		if err := pw.Write(context.Background(), r); err != nil {
			log.Fatal(err)
		}
	}
	if err := pw.Close(); err != nil {
		log.Fatal(err)
	}

	// read + convert to JSON-friendly (applies logical-type conversions)
	pr, err := parquet.OpenFile[any](context.Background(), "/tmp/new-logical.parquet", parquet.WithNP(1))
	if err != nil {
		log.Fatal(err)
	}
	n := int(pr.NumRows())
	data := make([]any, n)
	_, err = pr.Read(context.Background(), data)
	if err != nil {
		log.Fatal(err)
	}
	converted, err := parquet.ConvertToJSONFriendly(data, pr.Schema())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%v\n", converted)
	_ = pr.CloseContext(context.Background())
}

// hexToFixed16 decodes a UUID into its physical representation.
func hexToFixed16(h string) []byte {
	bs, err := hex.DecodeString(h)
	if err != nil || len(bs) != 16 {
		return make([]byte, 16)
	}
	return bs
}
