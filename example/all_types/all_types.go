//go:build example

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/parquet-tools/parquet/format"

	"github.com/parquet-tools/parquet"
)

type InnerMap struct {
	Map  map[string]int32 `parquet:"name=Map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	List [][]byte         `parquet:"name=List, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=DECIMAL, valuescale=2, valueprecision=10"`
}

// there is no TIME_NANOS or TIMESTAMP_NANOS
// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#deprecated-time-convertedtype
// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#deprecated-timestamp-convertedtype
type AllTypes struct {
	Bool              bool                `parquet:"name=Bool, type=BOOLEAN, encoding=BIT_PACKED, compression=UNCOMPRESSED"`
	Int32             int32               `parquet:"name=Int32, type=INT32, encoding=DELTA_BINARY_PACKED, compression=SNAPPY"`
	Int64             int64               `parquet:"name=Int64, type=INT64, encoding=DELTA_BINARY_PACKED, compression=GZIP"`
	Int96             []byte              `parquet:"name=Int96, type=INT96, compression=LZ4_RAW"`
	Float             float32             `parquet:"name=Float, type=FLOAT, encoding=BYTE_STREAM_SPLIT, compression=ZSTD"`
	Float16Val        []byte              `parquet:"name=Float16Val, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16, encoding=PLAIN, compression=BROTLI"`
	Double            float64             `parquet:"name=Double, type=DOUBLE, encoding=BYTE_STREAM_SPLIT, compression=UNCOMPRESSED"`
	ByteArray         []byte              `parquet:"name=ByteArray, type=BYTE_ARRAY, encoding=DELTA_LENGTH_BYTE_ARRAY, compression=SNAPPY"`
	Enum              string              `parquet:"name=Enum, type=BYTE_ARRAY, convertedtype=ENUM, encoding=RLE_DICTIONARY, compression=GZIP"`
	Uuid              []byte              `parquet:"name=Uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, encoding=PLAIN, compression=LZ4_RAW"`
	Json              string              `parquet:"name=Json, type=BYTE_ARRAY, convertedtype=JSON, encoding=DELTA_BYTE_ARRAY, compression=ZSTD"`
	Bson              []byte              `parquet:"name=Bson, type=BYTE_ARRAY, convertedtype=BSON, compression=BROTLI"`
	Json2             string              `parquet:"name=Json2, type=BYTE_ARRAY, logicaltype=JSON, encoding=PLAIN, compression=UNCOMPRESSED"`
	Bson2             []byte              `parquet:"name=Bson2, type=BYTE_ARRAY, logicaltype=BSON, encoding=DELTA_BYTE_ARRAY, compression=SNAPPY"`
	FixedLenByteArray []byte              `parquet:"name=FixedLenByteArray, type=FIXED_LEN_BYTE_ARRAY, length=10, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	String            string              `parquet:"name=String, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY, compression=ZSTD"`
	String2           string              `parquet:"name=String_2, type=BYTE_ARRAY, logicaltype=STRING, encoding=PLAIN, compression=BROTLI"`
	ConvertedInt8     int32               `parquet:"name=Int_8, type=INT32, convertedtype=INT32, convertedtype=INT_8, encoding=PLAIN, compression=UNCOMPRESSED"`
	ConvertedInt16    int32               `parquet:"name=Int_16, type=INT32, convertedtype=INT_16, encoding=PLAIN, compression=SNAPPY"`
	ConvertedInt32    int32               `parquet:"name=Int_32, type=INT32, convertedtype=INT_32, encoding=RLE_DICTIONARY, compression=GZIP"`
	ConvertedInt64    int64               `parquet:"name=Int_64, type=INT64, convertedtype=INT_64, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	ConvertedUint8    int32               `parquet:"name=Uint_8, type=INT32, convertedtype=UINT_8, encoding=PLAIN, compression=ZSTD"`
	ConvertedUint16   int32               `parquet:"name=Uint_16, type=INT32, convertedtype=UINT_16, encoding=DELTA_BINARY_PACKED, compression=BROTLI"`
	ConvertedUint32   int32               `parquet:"name=Uint_32, type=INT32, convertedtype=UINT_32, compression=UNCOMPRESSED"`
	ConvertedUint64   int64               `parquet:"name=Uint_64, type=INT64, convertedtype=UINT_64, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Int8Logical       int32               `parquet:"name=Int8Logical, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=8, logicaltype.issigned=true"`
	Uint16Logical     int32               `parquet:"name=Uint16Logical, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=16, logicaltype.issigned=false"`
	Date              int32               `parquet:"name=Date, type=INT32, convertedtype=DATE, encoding=DELTA_BINARY_PACKED, compression=GZIP"`
	Date2             int32               `parquet:"name=Date2, type=INT32, logicaltype=DATE, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	TimeMillis        int32               `parquet:"name=TimeMillis, type=INT32, convertedtype=TIME_MILLIS, encoding=DELTA_BINARY_PACKED, compression=ZSTD"`
	TimeMillis2       int32               `parquet:"name=TimeMillis2, type=INT32, logicaltype=TIME, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=BROTLI"`
	TimeMicros        int64               `parquet:"name=TimeMicros, type=INT64, convertedtype=TIME_MICROS, encoding=DELTA_BINARY_PACKED, compression=UNCOMPRESSED"`
	TimeMicros2       int64               `parquet:"name=TimeMicros2, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	TimeNanos2        int64               `parquet:"name=TimeNanos2, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS, encoding=DELTA_BINARY_PACKED, compression=GZIP"`
	TimestampMillis   int64               `parquet:"name=TimestampMillis, type=INT64, convertedtype=TIMESTAMP_MILLIS, encoding=DELTA_BINARY_PACKED, compression=LZ4_RAW"`
	TimestampMillis2  int64               `parquet:"name=TimestampMillis2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=ZSTD"`
	TimestampMicros   int64               `parquet:"name=TimestampMicros, type=INT64, convertedtype=TIMESTAMP_MICROS, encoding=DELTA_BINARY_PACKED, compression=BROTLI"`
	TimestampMicros2  int64               `parquet:"name=TimestampMicros2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=UNCOMPRESSED"`
	TimestampNanos2   int64               `parquet:"name=TimestampNanos2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Interval          []byte              `parquet:"name=Interval, type=FIXED_LEN_BYTE_ARRAY, convertedtype=INTERVAL, length=12, encoding=PLAIN, compression=GZIP"`
	Decimal1          int32               `parquet:"name=Decimal1, type=INT32, convertedtype=DECIMAL, scale=2, precision=9, encoding=DELTA_BINARY_PACKED, compression=LZ4_RAW"`
	Decimal2          int64               `parquet:"name=Decimal2, type=INT64, convertedtype=DECIMAL, scale=2, precision=18, encoding=DELTA_BINARY_PACKED, compression=ZSTD"`
	Decimal3          []byte              `parquet:"name=Decimal3, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, encoding=PLAIN, compression=BROTLI"`
	Decimal4          []byte              `parquet:"name=Decimal4, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=20, encoding=DELTA_LENGTH_BYTE_ARRAY, compression=UNCOMPRESSED"`
	Decimal5          int32               `parquet:"name=decimal5, type=INT32, scale=2, precision=9, logicaltype=DECIMAL, logicaltype.precision=9, logicaltype.scale=2, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	DecimalPointer    *[]byte             `parquet:"name=DecimalPointer, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, repetitiontype=OPTIONAL, encoding=RLE_DICTIONARY, compression=GZIP"`
	Map               map[string]int32    `parquet:"name=Map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, keyencoding=RLE_DICTIONARY, valueencoding=PLAIN, keycompression=LZ4_RAW, valuecompression=ZSTD"`
	List              []string            `parquet:"name=List, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, valuecompression=ZSTD"`
	Repeated          []int32             `parquet:"name=Repeated, type=INT32, repetitiontype=REPEATED, encoding=DELTA_BINARY_PACKED, compression=BROTLI"`
	NestedMap         map[string]InnerMap `parquet:"name=NestedMap, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, keycompression=UNCOMPRESSED, valuetype=STRUCT"`
	NestedList        []InnerMap          `parquet:"name=NestedList, type=LIST, valuetype=STRUCT"`

	// New geospatial logical types
	Geometry  []byte `parquet:"name=Geometry, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	Geography []byte `parquet:"name=Geography, type=BYTE_ARRAY, logicaltype=GEOGRAPHY, logicaltype.crs=OGC:CRS84, logicaltype.algorithm=SPHERICAL"`

	// RFC 7946 geometry type fields (GEOMETRY)
	GeometryPoint              []byte `parquet:"name=GeometryPoint, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryMultiPoint         []byte `parquet:"name=GeometryMultiPoint, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryLineString         []byte `parquet:"name=GeometryLineString, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryMultiLineString    []byte `parquet:"name=GeometryMultiLineString, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryPolygon            []byte `parquet:"name=GeometryPolygon, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryMultiPolygon       []byte `parquet:"name=GeometryMultiPolygon, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryGeometryCollection []byte `parquet:"name=GeometryGeometryCollection, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`

	// Note: VARIANT is a GROUP type with metadata and value binary fields per Parquet spec
	Variant any `parquet:"name=Variant, type=VARIANT, logicaltype=VARIANT, logicaltype.specification_version=1"`
}

func binaryInteger(num, order string, length int32, signed bool) []byte {
	b, err := parquet.StrIntToBinary(num, order, length, signed)
	if err != nil {
		log.Fatal(err)
	}
	return b
}

func main() {
	// Geospatial JSON rendering is configured per-instance via parquet.GeospatialConfig.
	// Example: parquet.NewGeospatialConfig(
	//   parquet.WithGeometryJSONMode(parquet.GeospatialModeHybrid),
	//   parquet.WithGeographyJSONMode(parquet.GeospatialModeHybrid),
	//   parquet.WithGeospatialHybridRawBase64(true),
	//   parquet.WithGeospatialCoordinatePrecision(6),
	// )
	pw, err := parquet.CreateFile[AllTypes](
		context.Background(), "/tmp/all-types.parquet",
		parquet.WithRowGroupSize(128*1024*1024),
		parquet.WithPageSize(8*1024),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
		parquet.WithDataPageVersion(2),
	)
	if err != nil {
		fmt.Println("Can't create parquet writer", err)
		return
	}
	closeOnError := func() {
		if err := pw.Close(); err != nil {
			log.Println("Close error", err)
		}
	}
	decimals := []int32{0, 1, 22, 333, 4444, 0, -1, -22, -333, -4444}
	for i := range 10 {
		ts := time.Date(2022, time.January, 1, i, i, i, i*1_001_000, time.UTC)
		millis, err := parquet.TimeToTIMESTAMP_MILLIS(ts, true)
		if err != nil {
			log.Println("Convert UTC timestamp to milliseconds", err)
			closeOnError()
			return
		}
		micros, err := parquet.TimeToTIMESTAMP_MICROS(ts, true)
		if err != nil {
			log.Println("Convert UTC timestamp to microseconds", err)
			closeOnError()
			return
		}
		localMicros, err := parquet.TimeToTIMESTAMP_MICROS(ts, false)
		if err != nil {
			log.Println("Convert local timestamp to microseconds", err)
			closeOnError()
			return
		}
		nanos, err := parquet.TimeToTIMESTAMP_NANOS(ts, false)
		if err != nil {
			log.Println("Convert local timestamp to nanoseconds", err)
			closeOnError()
			return
		}
		strI := fmt.Sprintf("%d", i)
		interval := make([]byte, 4)
		binary.LittleEndian.PutUint32(interval, uint32(i))
		jsonObj := map[string]int{
			strI: i,
		}
		jsonStr, _ := json.Marshal(jsonObj)
		// try to avoid unnecessary entries in go.mod
		// "go.mongodb.org/mongo-driver/bson"
		// bsonStr, _ := bson.Marshal(jsonObj)
		bsonStr := []byte{0x0c, 0x00, 0x00, 0x00, 0x10, 0x30, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
		value := AllTypes{
			Bool:              i%2 == 0,
			Int32:             int32(i),
			Int64:             int64(i),
			Int96:             parquet.TimeToINT96(ts),
			Float:             float32(i) * 0.5,
			Double:            float64(i) * 0.5,
			ByteArray:         fmt.Appendf(nil, "ByteArray-%d", i),
			Enum:              fmt.Sprintf("Enum-%d", i),
			Uuid:              bytes.Repeat([]byte{byte(i)}, 16),
			Float16Val:        parquet.Float32ToFloat16(float32(i) + 0.5),
			Json:              string(jsonStr),
			Bson:              bsonStr,
			Json2:             string(jsonStr),
			Bson2:             bsonStr,
			FixedLenByteArray: fmt.Appendf(nil, "Fixed-%04d", i),
			String:            fmt.Sprintf("UTF8-%d", i),
			String2:           fmt.Sprintf("String2-%d", i),
			ConvertedInt8:     int32(i),
			ConvertedInt16:    int32(i),
			ConvertedInt32:    int32(i),
			ConvertedInt64:    int64(i),
			ConvertedUint8:    int32(i),
			ConvertedUint16:   int32(i),
			ConvertedUint32:   int32(i),
			ConvertedUint64:   int64(i),
			Date:              int32(i * -1000),
			Date2:             int32(i * 1000),
			TimeMillis:        int32(i) * 1_001,
			TimeMillis2:       int32(i) * 1_001,
			TimeMicros:        int64(i) * 1_000_001,
			TimeMicros2:       int64(i) * 1_000_001,
			TimeNanos2:        int64(i) * 1_000_000_001,
			TimestampMillis:   millis,
			TimestampMillis2:  millis,
			TimestampMicros:   micros,
			TimestampMicros2:  localMicros,
			TimestampNanos2:   nanos,
			Interval:          bytes.Repeat(interval, 3),
			Int8Logical:       int32(i%128 - 64),
			Uint16Logical:     int32(i * 1000),
			Decimal1:          decimals[i],
			Decimal2:          int64(decimals[i]),
			Decimal3:          binaryInteger(fmt.Sprint(decimals[i]), "BigEndian", 12, true),
			Decimal4:          binaryInteger(fmt.Sprint(decimals[i]), "BigEndian", 0, true),
			Decimal5:          decimals[i],
			DecimalPointer:    nil,
			Map:               map[string]int32{},
			List:              []string{},
			Repeated:          []int32{},
			NestedMap:         map[string]InnerMap{},
			NestedList:        []InnerMap{},
			Geometry:          sampleGeometry(i),
			Geography:         sampleGeography(i),
			// Populate all RFC 7946 geometry type fields
			GeometryPoint:           wkbPoint(float64(i), float64(i)+0.5),
			GeometryMultiPoint:      wkbMultiPoint([][2]float64{{float64(i), float64(i) + 0.1}, {float64(i) + 1, float64(i) + 1}}),
			GeometryLineString:      wkbLineString([][2]float64{{0, 0}, {float64(i), float64(i)}}),
			GeometryMultiLineString: wkbMultiLineString([][][2]float64{{{0, 0}, {1, 1}}, {{2, 2}, {3, 3}}}),
			GeometryPolygon:         wkbPolygon([][][2]float64{{{0, 0}, {float64(i), 0}, {float64(i), float64(i)}, {0, float64(i)}, {0, 0}}}),
			GeometryMultiPolygon: wkbMultiPolygon([][][][2]float64{
				{{{0, 0}, {2, 0}, {2, 2}, {0, 2}, {0, 0}}},
				{{{3, 3}, {4, 3}, {4, 4}, {3, 4}, {3, 3}}},
			}),
			GeometryGeometryCollection: wkbGeometryCollection([][]byte{
				wkbPoint(float64(i), float64(i)+0.25),
				wkbLineString([][2]float64{{0, 0}, {1, 1}}),
			}),
			Variant: map[string]any{
				"kind":   "Example",
				"number": int32(i),
			},
		}
		if i%2 == 0 {
			value.DecimalPointer = nil
		} else {
			value.DecimalPointer = &value.Decimal3
		}
		for j := range i {
			key := fmt.Sprintf("Composite-%d", j)
			value.Map[key] = int32(j)
			value.List = append(value.List, key)
			value.Repeated = append(value.Repeated, int32(j))
			nested := InnerMap{
				Map:  map[string]int32{},
				List: [][]byte{},
			}
			for k := range j {
				key := fmt.Sprintf("Embedded-%d", k)
				nested.Map[key] = int32(k)
				nested.List = append(nested.List, binaryInteger(fmt.Sprint(decimals[k]), "BigEndian", 12, true))
			}
			value.NestedMap[key] = nested
			value.NestedList = append(value.NestedList, nested)
		}

		if err = pw.Write(context.Background(), value); err != nil {
			fmt.Println("Write error", err)
		}
	}
	if err = pw.Close(); err != nil {
		fmt.Println("Close error", err)
		return
	}

	///read
	pr, err := parquet.OpenFile[any](context.Background(), "/tmp/all-types.parquet", parquet.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}

	num := int(pr.NumRows())
	res := make([]any, num)
	_, err = pr.Read(context.Background(), res)
	if err != nil {
		log.Println("Can't read", err)
		return
	}

	jsonFriendly, err := parquet.ConvertToJSONFriendly(res, pr.Schema())
	if err != nil {
		log.Println("Can't to json", err)
		return
	}

	jsonBs, _ := json.Marshal(jsonFriendly)
	log.Println(string(jsonBs))

	_ = pr.CloseContext(context.Background())
}
