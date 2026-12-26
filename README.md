# parquet

[![](https://img.shields.io/badge/license-Apache%202.0-blue)](https://github.com/parquet-tools/parquet/blob/main/LICENSE)
[![](https://img.shields.io/github/v/tag/parquet-tools/parquet.svg?color=brightgreen&label=version&sort=semver)](https://github.com/parquet-tools/parquet/releases)
[![[parquet]](https://github.com/parquet-tools/parquet/actions/workflows/build.yml/badge.svg)](https://github.com/parquet-tools/parquet/actions/workflows/build.yml)
[![](https://parquet-tools.github.io/parquet/coverage.svg)](https://parquet-tools.github.io/parquet/coverage-history.html)

parquet is a pure-Go library for reading and writing Apache Parquet files. It grew out of Xitong Zhang's [xitongsys/parquet-go](https://github.com/xitongsys/parquet-go); see [Acknowledgements](#acknowledgements).

## Fixed-width API migration

Use `int32` for row-group, column and schema indexes, batch size, compression level, truncation length, coordinate precision, decimal precision and scale, binary lengths and adapter stream limits. Check the range before converting runtime values. `Reader.Read` returns an `int64` row count and `PageHeaderInfo.Index` is `int64`. VARIANT object field IDs are `uint32`, including the map returned by `EncodeVariantMetadataSorted`. Mode and encryption enums use `int32`. Standard Go I/O byte counts and their context counterparts remain `int`.

## Highlights

- Read and write flat and nested Parquet data.
- Use Go struct tags, JSON schema, or CSV metadata.
- Work with local files, memory buffers, cloud object stores, HDFS, OpenStack Swift, GoCloud CDK blobs, and read-only HTTP.
- Configure readers and writers with per-instance functional options.
- Use modern Parquet features including Data Page V2, CRC page checksums, modular encryption, bloom filters, and newer logical types.
- Convert geospatial logical types with configurable GeoJSON, hex, base64, or hybrid JSON output.
- Choose how the JSON and CSV writers read logical values, as canonical text or as the raw physical value.

## Contents

- [Installation](#installation)
- [Package Layout](#package-layout)
- [Quick Start](#quick-start)
  - [Write a File](#write-a-file)
  - [Read a File](#read-a-file)
- [Configuration](#configuration)
- [Schema Definition](#schema-definition)
- [Type System](#type-system)
  - [Reading Values](#reading-values)
  - [Value Modes](#value-modes)
  - [BSON Values](#bson-values)
  - [Geospatial Values](#geospatial-values)
  - [TIMESTAMP Values](#timestamp-values)
- [Encoding Support](#encoding-support)
- [Compression Support](#compression-support)
- [Readers and Writers](#readers-and-writers)
  - [Reading a Subset of Columns](#reading-a-subset-of-columns)
- [File Sources](#file-sources)
  - [Swift Stream Limits](#swift-stream-limits)
- [Advanced Features](#advanced-features)
  - [CRC Page Checksums](#crc-page-checksums)
  - [Bloom Filters](#bloom-filters)
  - [Encryption](#encryption)
  - [Non-finite Floating Point JSON Representation](#non-finite-floating-point-json-representation)
  - [GeoParquet](#geoparquet)
  - [Concurrency](#concurrency)
- [Examples](#examples)
- [Local Development](#local-development)
- [Documentation](#documentation)
- [Contributing](#contributing)
- [Acknowledgements](#acknowledgements)
- [License](#license)

## Installation

```sh
go get github.com/parquet-tools/parquet
```

parquet builds with the latest Go toolchain and is guaranteed to stay compatible two releases back, so `go.mod` never requires anything newer than the current Go release minus two. CI enforces that floor and runs the test suite against it and the two releases above it. See [go.mod](go.mod) for the exact minimum, currently Go 1.25.

## Package Layout

The core API lives in a single root package, `github.com/parquet-tools/parquet`, exposing `Reader[T]`, `ColumnReader`, `Writer[T]`, `CSVWriter`, `JSONWriter`, functional options, schema helpers, and logical type helpers. Generated Apache Parquet Thrift definitions live in `github.com/parquet-tools/parquet/format`, and storage adapters live in separate Go sub-modules under `source/{azblob,gcs,gocloud,hdfs,http,s3,swift}`. `source/http` used to ship in the root module; its import path is unchanged, so add it with `go get github.com/parquet-tools/parquet/source/http`, which also moves the root module to v0.8.0 or later.

## Quick Start

### Write a File

```go
package main

import (
    "context"
    "log"

    "github.com/parquet-tools/parquet"
)

type Student struct {
    Name   string  `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING, encoding=PLAIN_DICTIONARY"`
    Age    int32   `parquet:"name=age, type=INT32"`
    ID     int64   `parquet:"name=id, type=INT64"`
    Weight float32 `parquet:"name=weight, type=FLOAT"`
    Sex    bool    `parquet:"name=sex, type=BOOLEAN"`
}

func main() {
    ctx := context.Background()
    pw, err := parquet.CreateFile[Student](ctx, "output.parquet")
    if err != nil {
        log.Fatal("can't create parquet writer: ", err)
    }

    for i := range 10 {
        stu := Student{
            Name:   "StudentName",
            Age:    int32(20 + i%5),
            ID:     int64(i),
            Weight: float32(50.0 + float32(i)*0.1),
            Sex:    i%2 == 0,
        }
        if err = pw.Write(ctx, stu); err != nil {
            log.Fatal("write error: ", err)
        }
    }

    if err = pw.CloseContext(ctx); err != nil {
        log.Fatal("close error: ", err)
    }
}
```

`Close` and `CloseContext` write the footer, and are idempotent after successful finalization.

- `CreateFile`, `CreateCSVFile`, and `CreateJSONFile` own the file they create and close it once finalization starts. `NewWriter`, `NewCSVWriter`, and `NewJSONWriter` leave the `io.Writer` they were given for the caller to close.
- If a deferred writer has no schema yet, supply one with `SetSchemaFromJSON` and retry.
- A failure after finalization begins leaves the writer stopped, and later `Close` calls report that the file is incomplete.
- A flush or `Close` that panics, for example in the `io.Writer`, counts as a failure at that point if the caller recovers, so a later `Close` also reports that the file is incomplete.

### Read a File

```go
package main

import (
    "context"
    "log"

    "github.com/parquet-tools/parquet"
)

type Student struct {
    Name   string  `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
    Age    int32   `parquet:"name=age, type=INT32"`
    ID     int64   `parquet:"name=id, type=INT64"`
    Weight float32 `parquet:"name=weight, type=FLOAT"`
    Sex    bool    `parquet:"name=sex, type=BOOLEAN"`
}

func main() {
    ctx := context.Background()
    pr, err := parquet.OpenFile[Student](ctx, "output.parquet", parquet.WithNP(4))
    if err != nil {
        log.Fatal("can't create parquet reader: ", err)
    }
    defer func() { _ = pr.CloseContext(ctx) }()

    for stu, err := range pr.Rows(ctx) {
        if err != nil {
            log.Fatal("read error: ", err)
        }
        log.Printf("%+v\n", stu)
    }
}
```

## Configuration

Readers and writers are configured per instance by passing functional options to their constructors. This keeps independent readers and writers safe to use with different settings in the same process. Options are construction inputs, not a public API for mutating an already-created reader or writer.

Common writer options:

- `parquet.WithNP`
- `parquet.WithPageSize`
- `parquet.WithRowGroupSize`
- `parquet.WithFlushThreshold`
- `parquet.WithMaxDictionarySize`
- `parquet.WithBinaryMinMaxTruncateLength`
- `parquet.WithCompressionCodec`
- `parquet.WithCompressionLevel`
- `parquet.WithDataPageVersion`
- `parquet.WithWriteCRC`
- `parquet.WithSortingColumns`

`parquet.WithPageSize` accepts at most 2,147,483,647 bytes (`math.MaxInt32`), the largest size a page header can record; the writer constructor rejects larger values.

Common reader options:

- `parquet.WithByteSlices`
- `parquet.WithNP`
- `parquet.WithCaseInsensitive`
- `parquet.WithCRCMode`
- `parquet.WithMaxPageSize`
- `parquet.WithMaxDecompressedSize`
- `parquet.WithMaxDecodedBatchBytes`
- `parquet.WithTailPrefetchSize`
- `parquet.WithReadCoalesceGap`
- `parquet.WithMaxReadSpan`
- `parquet.WithReadMemoryLimit`

Readers read through `io.ReaderAt`, so they make few, large requests:

- **Opening a file.** The reader reads the file's last 64 KiB in one request (`WithTailPrefetchSize`), which usually covers the footer.
- **Reading a row group.** When a column starts a row group, the reader prefetches the column's chunk. It merges chunks separated by at most 64 KiB (`WithReadCoalesceGap`) into reads of at most 8 MiB (`WithMaxReadSpan`), and runs up to `WithNP` of those reads at once.
- **Which chunks.** During `Read`, the first column to reach a row group prefetches the chunks of all the columns being read. A `ColumnReader` reading one column prefetches only that column's chunks.
- **Skipping.** A skip does not always prefetch: it can pass whole row groups using the footer, seek with offset indexes, or step over pages without decoding them.

Pass -1 to `WithTailPrefetchSize` to skip the read at open, or to `WithReadCoalesceGap` to turn off column-chunk prefetch; both suit sources where every read is already cheap.

`WithReadMemoryLimit` (default 64 MiB) bounds the prefetched bytes each reader holds:

- **What it counts.** Column chunks and the gaps merged between them. The limit is per reader, and its `WithNP` goroutines share it. It does not count the 64 KiB tail, page indexes, bloom filters, or decoded pages and values, so a reader's memory use can exceed it.
- **When bytes are freed.** Merged ranges are dropped once every column whose chunk they overlap has read past them.
- **Large row groups.** When a row group's chunks do not fit in half the limit, each column prefetches a window of its chunk and moves it forward as it reads, so the row group is still read in large requests. Windows aim to share half the limit but are at least 64 KiB, so with many columns they can take up to the whole limit. A window is smaller only at the end of a chunk or when less of the limit is free.
- **Reads that skip the window.** A read longer than the window, such as a page larger than it, goes straight to the source in one request. So does a read that needs a new window while less than 64 KiB, or the rest of its chunk, is free.

Each reader limit defaults to 256 MB. Parquet allows larger pages and values. If a read exceeds a configured limit, the error names the option you can raise.

| Reader option | What it limits |
| --- | --- |
| `parquet.WithMaxPageSize` | Bytes stored per page. |
| `parquet.WithMaxDecompressedSize` | Decoded bytes per page, including level bytes. Applies to compressed and uncompressed pages. |
| `parquet.WithMaxDecodedBatchBytes` | Value bytes decoded per batch for `DELTA_BYTE_ARRAY` and `DELTA_LENGTH_BYTE_ARRAY`. |

- **Configuration.** Set a positive byte count or use `-1` to disable that limit. The reader rejects `0` and values below `-1`. Keep limits enabled for untrusted files.
- **Page headers.** If decompressed output exceeds the size declared in the header, the reader rejects the page as invalid. This check also applies when the configured limit is disabled.
- **Streaming decompression.** Gzip, Brotli, and framed LZ4 normally read one byte past the effective limit to detect excess output. With an unlimited effective size or an effective size of `math.MaxInt64`, they read directly to EOF. At `math.MaxInt64`, adding one would overflow.
- **Block decompression.** `LZ4_RAW` and `ZSTD` allocate their output once, for the declared size or the most the compressed bytes can produce, whichever is smaller. `ZSTD` checks the frame header first, so bytes that are not zstd allocate nothing.
- **Page inspection.** Methods that read page bodies, such as `ReadDictionaryPageValues`, enforce the limits. For a `FIXED_LEN_BYTE_ARRAY` dictionary with zero entries, inspection requires an empty uncompressed body. `GetAllPageHeaders` and `GetFirstDataPageHeader` skip plaintext bodies and check only encrypted page lengths.
- **Dictionary counts.** A dictionary page declaring more entries than its body can hold fails before any entry is decoded, in inspection as in normal reads.
- **Column chunks with no pages.** The reader uses the footer row count to synthesize null rows. Disabling `parquet.WithMaxPageSize` keeps the default cap on those rows.
- **Footer and page indexes.** The reader rejects a footer, column index, or offset index whose length runs past the end of the file, before reading it. No option disables this check. The reader skips it only when the source cannot report the file size, such as an S3 object whose HEAD response has no `Content-Length`.

Data pages are decoded incrementally in batches of at most 1,024 values. Encoded runs remain compressed between reads, so a small page declaring a large value count does not allocate a whole page of decoded levels or values. This also applies to pages processed during skips and preserves support for large, highly compressible pages. Requested rows, including all elements of a repeated row, still require memory proportional to the returned data. Batching does not bound total reader memory: encoded page and decompression buffers remain page-sized. BYTE_STREAM_SPLIT currently copies and retains the entire encoded section for byte-lane access (non-null value count × physical type width), after validating its size against the bytes present.

Encryption-related options are covered in [Encryption](#encryption).

A reader schema may select a subset of columns; see [Reading a Subset of Columns](#reading-a-subset-of-columns).

A row group's column chunks follow the file schema's leaves in order, as the format requires, so the reader takes each column's chunk from its leaf's position rather than from the chunk's stored `path_in_schema`. A row group whose chunk count differs from the file's leaf count fails the read. `ReadColumnIndex` also checks page bounds against the leaf at the chunk's position, for every column.

Reader footers expose schema and column paths as stored in the Parquet file.

The Parquet footer’s `created_by` field defaults to `github.com/parquet-tools/parquet`. To record your application’s name, version, and build hash, pass `parquet.WithCreatedBy` to the typed, CSV, or JSON writer constructor. The value must be a nonblank UTF-8 string.

```go
writer, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithCreatedBy("my-app version 1.2.3 (build abc123)"),
)
```

Typed, JSON and CSV writers own their schemas. The writer copies caller-supplied schemas at construction. Each call to `Schema()` or `Footer()` returns an independent snapshot. A footer snapshot includes all row groups written so far, so reuse it when inspecting several fields.

Supply the schema with `WithSchema` or call `SetSchemaFromJSON` on a typed writer before the first accepted row. Use `WithCreatedBy` for the application identifier. Readers can retrieve it with `pr.Footer().GetCreatedBy()`.

Use `SetKeyValueMetadata(entries)` for the whole file and `SetColumnKeyValueMetadata(rowGroupIndex, columnChunkIndex, entries)` for one column chunk. Both indexes are zero-based. The column chunk index counts leaf columns in schema order. The row group must already be flushed, either automatically or by calling `Flush`. Set metadata before closing the writer.

Both setters replace the selected entries with a deep copy. Passing nil or an empty slice clears those entries. A nil entry or an out-of-range index returns `ErrInvalidOption` and leaves metadata unchanged.

```go
// Set the unit on the fourth leaf column in the first row group.
if err := writer.Flush(ctx); err != nil {
    return err
}
unit := "kg"
if err := writer.SetColumnKeyValueMetadata(0, 3, []*format.KeyValue{{Key: "unit", Value: &unit}}); err != nil {
    return err
}
```

Use `parquet.WithSortingColumns` to declare that the caller supplies rows in a known order. Each `format.SortingColumn.ColumnIdx` is a zero-based leaf-column ordinal; the option applies the same declaration to every row group, and the writer records but does not enforce or produce that ordering. A writer using this option must be constructed with a schema so the column ordinals can be validated.

```go
pw, err := parquet.NewWriter[Student](ctx, fw, parquet.WithSortingColumns(
    &format.SortingColumn{ColumnIdx: 2, Descending: false, NullsFirst: false},
))
```

Readers can inspect a row group's declaration without mutating the loaded footer:

```go
sortingColumns, err := pr.RowGroupSortingColumns(0)
```

## Schema Definition

Only fields included in the schema are written. Struct fields must be exported.

### Go Struct Tags

```go
type Student struct {
    Name   string  `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING, encoding=PLAIN_DICTIONARY"`
    Age    int32   `parquet:"name=age, type=INT32, encoding=PLAIN"`
    ID     int64   `parquet:"name=id, type=INT64"`
    Weight float32 `parquet:"name=weight, type=FLOAT"`
    Sex    bool    `parquet:"name=sex, type=BOOLEAN"`
}
```

Fields without a `parquet` tag are not written. A type that contains itself through tagged fields makes the writer or reader constructor return an error naming the type, since its schema would never end. The error comes when the schema would expand the type again:

- a struct reached again through a pointer, LIST, MAP or another struct;
- a VARIANT struct with tagged fields, which become its columns;
- a named slice such as `type Tree []Tree`, written as a LIST or REPEATED field.

A type written whole as one VARIANT is not expanded, so it may contain itself. So may a struct that refers to itself only through untagged fields, such as a `Parent *Node` without a tag.

A struct field is a group, and it keeps the `convertedtype` or `logicaltype` its tag names, as a JSON group does:

- A struct can spell out a LIST or MAP level by level, such as a `convertedtype=MAP` struct holding a repeated `entries` struct. The writer gives the levels the spec's names and rejects levels that do not form the LIST or MAP, as [Logical Types](#logical-types) describes.
- Reading the file back into the same struct matches the levels by position.
- An annotation that does not fit a group, such as `convertedtype=UTF8`, fails the schema. A reader drops it.
- Struct annotations used to be dropped, so such a struct wrote a plain group.

### JSON Schema

```go
jsonSchema := `{
  "Tag": "name=parquet_go_root, repetitiontype=REQUIRED",
  "Fields": [
    {"Tag": "name=name, type=BYTE_ARRAY, logicaltype=STRING, repetitiontype=REQUIRED"},
    {"Tag": "name=age, type=INT32, repetitiontype=REQUIRED"}
  ]
}`
```

A field without a `type` is a group. It keeps the `convertedtype` or `logicaltype` its tag names:

- A LIST or MAP can be spelled out level by level, while `type=LIST` and `type=MAP` build the levels for you. Writers reject levels that do not form the LIST or MAP, as [Logical Types](#logical-types) describes.
- An annotation that does not fit a group, such as `convertedtype=UTF8`, fails the schema.
- Group annotations used to be dropped.

A spelled-out LIST or MAP takes JSON rows shaped the way it reads back:

- A LIST takes an array of elements, and a MAP with a key and a value takes an object.
- A MAP without a value takes an array of its keys, such as `{"m":[1,2]}`, as [MAPs without a value](#maps-without-a-value) describes.

A `Writer[any]` created without a schema takes one from `SetSchemaFromJSON` before its first row. A schema the writer rejects, such as a BOOLEAN column with dictionary encoding, leaves its current schema in place, and the schema cannot change once rows are written. `WithColumnEncrypted` paths are resolved against each new schema, which must contain them.

On a `Reader[any]`, `SetSchemaFromJSON` makes later rows an anonymous struct type inferred from the new schema, even when that schema matches every field of a named struct. To keep receiving a named type, read with `Reader[T]` for that struct; its rows stay `T` across schema replacements.

A `Reader[T]` given a schema also fills fields promoted from embedded structs. It allocates a nil embedded pointer when a row has a value for a field promoted through it, and otherwise leaves it nil. It cannot allocate a pointer to an unexported struct type, so a row that needs one fails the read.

### CSV Metadata

```go
md := []string{
    "name=Name, type=BYTE_ARRAY, logicaltype=STRING, encoding=PLAIN_DICTIONARY",
    "name=Age, type=INT32",
}
```

Schema notes:

Use `parquet.NewSchemaHandlerFromSchemaList` when constructing a handler from raw Parquet schema elements. It rejects empty lists, nil elements, negative child counts, missing children, and elements outside the root subtree. This constructor accepts a physical type on a group. A root with zero children is valid, and primitive leaves may omit the child count or set it to zero.

`parquet.NewSchemaHandlerFromSchemaHandler` copies schema elements and tags, including encoding, compression and statistics options, and rebuilds the indexes. It requires nonempty internal and external names and rejects duplicate sibling names. Fields in different groups may share a name.

`NewSchemaHandlerFromStruct` requires a pointer to a struct and returns an error for other inputs; typed nil struct pointers are accepted.

Readers check footer tree completeness even when a struct, JSON schema, or schema list is supplied. For compatibility, they treat nodes with children as groups even if the footer also declares a physical type. Writers reject a physical type on the root (even with zero children) or on any other node with children. Writers also reject missing or unknown physical types on non-root leaves. They validate the schema at construction and on replacement. Use `parquet.ValidateSchema` to check these rules without writing a file.

- `InName` is the Go field name. `ExName` is the Parquet field name.
- Avoid field names that differ only by first-letter case. Sibling fields must have distinct names: schema construction rejects two siblings sharing a Parquet name, or names that map to the same Go name, while the same name under different parent groups is allowed.
- `PARGO_PREFIX_` is reserved and should not be used as a field prefix.
- A column path is a `parquet.ColumnPath`: the Parquet field names below the schema root, one per component, such as `parquet.ColumnPath{"customer", "id"}`. A name may contain `.` or any other character and stays one component.
- `WithColumnKey` and `WithColumnEncrypted` take a `ColumnPath`. They match Parquet names only, never Go field names, and the path leaves out the root.
- `ReadColumn`, `SkipColumnRows`, `BloomFilterCheck`, `BloomFilterSize` and `SetDistinctCount` take a leaf column's index in `SchemaElements`. An index past the schema, or one that names a group, is an error.
- `SetSchemaFromJSON` can give an index to another column, so look indexes up again after replacing a schema.
- `ReadColumnIndex`, `ReadOffsetIndex`, `GetAllPageHeaders`, `GetFirstDataPageHeader`, `ReadDictionaryPageValues` and `SetColumnKeyValueMetadata` take a chunk's position in its row group's `Columns` instead. A leaf's position in `Leaves()` is its chunk's position only when the schema is the file's, as on a writer, a `ColumnReader`, or a `Reader[any]` opened without a schema.
- `Schema()` on a reader or writer returns its `SchemaHandler`. `Lookup(path)` turns a `ColumnPath` into an element's index, `Path(index)` turns it back, and `Children(index)` lists a group's children.
- `Columns()` lists each leaf column's path and `Leaves()` its index, both in schema order. `MaxDefinitionLevel(index)`, `MaxRepetitionLevel(index)` and `VariantSchema(index)` describe the column or group at an index.
- Column errors use external Parquet names joined by dots, quoting empty names and names containing whitespace, dots, double quotes, or backslashes. Non-printable characters and invalid UTF-8 bytes appear as Go string escapes inside quotes. For example, `customer.id` identifies the field `id` inside `customer`, while `"customer.id"` identifies a single field with a literal dot in its name.
- `UNKNOWN` columns represent always-null columns per the Parquet spec. The Go field must be `*int32` with `repetitiontype=OPTIONAL`. The writer rejects any non-nil value with an error. For a well-formed file every read returns `nil`; a malformed file that stores a non-null INT32 value in an UNKNOWN column will have that value returned as-is.

## Type System

### Primitive Types

| Primitive Type | Inferred Go type |
| --- | --- |
| `BOOLEAN` | `bool` |
| `INT32` | `int32` |
| `INT64` | `int64` |
| `INT96` ([deprecated](https://parquet.apache.org/docs/file-format/types/)) | `[]byte` |
| `FLOAT` | `float32` |
| `DOUBLE` | `float64` |
| `BYTE_ARRAY` | `[]byte` |
| `FIXED_LEN_BYTE_ARRAY` | `[]byte` |

An integer column accepts signed and unsigned Go integer fields with explicit widths of 8, 16, 32, or 64 bits, including named types with those underlying types. The writer checks that each value fits the column.

- A signed value must fit the physical type, which for `INT32` is −2³¹ to 2³¹−1.
- A value above that fits only an unsigned column of the same width, `UINT_32` or `UINT_64`, which stores it as its bit pattern. Such a column takes a negative value only from its own type, `int32` for `UINT_32` and `int64` for `UINT_64`, as that bit pattern; a negative of any other type is out of range.
- A narrow annotation such as `INT_8` or `UINT_16` on an `INT32` column limits the range further, as it does for the CSV and JSON writers. On an `INT64` column the format does not allow it, so it is not checked there, on write or on read.

Reading an integer into an integer field returns an error if the value falls outside the field’s range. For `UINT_32` and `UINT_64` columns, the destination field determines how the reader interprets the stored bits.

- An `any` field or a field of the signed physical type (`int32` or `int64`, respectively) keeps the stored bit pattern.
- Other integer fields receive the unsigned number if it fits. For example, a stored `UINT_32` of -1 reads as 4294967295 into `uint32`, `int64`, or `uint64`.
- A `float32` or `float64` field receives the unsigned number rounded to its precision. The largest `UINT_64` (2⁶⁴−1) rounds to 2⁶⁴ in both float types.

When reading into typed fields:

- A `FLOAT` or `DOUBLE` read into an integer field is truncated toward zero, as a Go conversion does: `1.9` reads as 1, `-1.9` as -1, and `-0.5` as 0 even into an unsigned field.
- The read call returns an error only when the truncated value is outside the field's range, as `256.0` is for a `uint8`, and for NaN or either infinity.
- A `DOUBLE` read into a `float32` field is rounded to its precision. The read call returns an error only when a finite value rounds to an infinity, as `1e300` does. A value slightly above the largest `float32` that rounds down to it reads without an error. NaN and infinities read as themselves.
- An integer read into a `float32` or `float64` field is rounded to its precision without an error.
- Reading an `INT32` or `INT64` column into a string field makes the read call return an error. To get `"A"` from 65, read the integer and use `string(rune(n))`. For `"65"`, format the integer as decimal.

### Logical Types

Following Apache Parquet’s [`ConvertedType` compatibility rules](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#convertedtype), readers use `LogicalType` when present and consult `ConvertedType` only when `LogicalType` is absent. Writers must emit `LogicalType` where applicable and the corresponding `ConvertedType` when one exists. If a supplied schema contains conflicting annotations, this writer derives `ConvertedType` from `LogicalType`.

Use `parquet.ValidateSchema` to check a tagged Go struct or pointer, a JSON schema string, CSV metadata (`[]string`), a `*parquet.SchemaHandler` or a raw `[]*format.SchemaElement` without opening a file. It checks the schema declaration, including column names and the effective annotation on each physical type. For example, `INTEGER` permits widths of 8, 16, or 32 on `INT32` and 64 on `INT64`. Each non-root leaf needs a known physical type. For `DECIMAL`, precision must be positive and scale must be between zero and precision, inclusive. Precision is limited to 9 digits for `INT32`, 18 for `INT64`, and the [signed capacity of the declared width](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#decimal) for `FIXED_LEN_BYTE_ARRAY`. Validation errors wrap `parquet.ErrSchemaMismatch`. This check does not inspect row values or compare the schema with a file.

```go
type Row struct {
    X int32 `parquet:"name=x,type=INT32"`
}

for _, schema := range []any{
    Row{},
    `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32"}]}`,
    []string{"name=x,type=INT32"},
} {
    if err := parquet.ValidateSchema(schema); err != nil {
        return err
    }
}
```

Writers reject incompatible annotations before emitting a header or accepting a replacement schema.

Writers and `ValidateSchema` also reject a LIST or MAP group whose levels do not form one, or an annotated root, however the schema is given:

- A LIST is OPTIONAL or REQUIRED and three-level: one REPEATED group, not named `array` or `<list>_tuple`, holding one OPTIONAL or REQUIRED element. The spec's legacy layouts are only for reading old files, and readers disagree on some of them.
- A MAP is OPTIONAL or REQUIRED and holds one REPEATED group of a REQUIRED key and an optional value that is not REPEATED. A `MAP_KEY_VALUE` group outside a MAP counts as a MAP.
- The root carries no annotation.

Such schemas used to be written as given. Readers accept all of them, in files and in read schemas.

Readers can recover data even when `ValidateSchema` reports an incompatible annotation. For [unsupported annotations](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#unsupported-logical-types) in the file or a requested schema, readers use the physical type alone. For example, a field declared `INT32` with logical type `STRING` and converted type `UINT_32` is read as `int32`. For groups with children, readers ignore an extraneous physical type and retain compatible group annotations. The original schema remains in the footer. The reader ignores column indexes and min/max bounds with unreliable ordering. A request for an actual text column with physical type `BYTE_ARRAY` still fails against `INT32`. Malformed schema trees and unreadable data can also prevent recovery.

The string parser also falls back to the physical type for a `TIMESTAMP` without a unit.

| Logical Type | Primitive Type | Inferred Go type |
| --- | --- | --- |
| `STRING` (legacy `UTF8`) | `BYTE_ARRAY` | `string` |
| `INT_8` | `INT32` | `int32` |
| `INT_16` | `INT32` | `int32` |
| `INT_32` | `INT32` | `int32` |
| `INT_64` | `INT64` | `int64` |
| `UINT_8` | `INT32` | `int32` |
| `UINT_16` | `INT32` | `int32` |
| `UINT_32` | `INT32` | `int32` |
| `UINT_64` | `INT64` | `int64` |
| `DATE` | `INT32` | `int32` |
| `TIME_MILLIS` | `INT32` | `int32` |
| `TIME_MICROS` | `INT64` | `int64` |
| `TIMESTAMP_MILLIS` | `INT64` | `int64` |
| `TIMESTAMP_MICROS` | `INT64` | `int64` |
| `INTERVAL` | `FIXED_LEN_BYTE_ARRAY` | `[]byte` |
| `DECIMAL` | `INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY`, `BYTE_ARRAY` | `int32`, `int64`, `[]byte`, `[]byte` |
| `UUID` | `FIXED_LEN_BYTE_ARRAY` | `[]byte` |
| `FLOAT16` | `FIXED_LEN_BYTE_ARRAY` | `[]byte` |
| `UNKNOWN` | `INT32` | `*int32` (always `nil`) |
| `GEOMETRY` | `BYTE_ARRAY` | `[]byte` |
| `GEOGRAPHY` | `BYTE_ARRAY` | `[]byte` |
| `ENUM` | `BYTE_ARRAY` | `string` |
| `JSON` | `BYTE_ARRAY` | `string` |
| `BSON` | `BYTE_ARRAY` | `[]byte` |
| `LIST` | - | slice |
| `MAP` | - | map |

### string versus []byte

The tables above show the types the reader infers. When you supply a Go struct, the same field types work for reading and writing.

| Go field type | Accepted Parquet columns |
| --- | --- |
| `[]byte` | All `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` (FLBA), and `INT96` columns |
| `string` | Only `BYTE_ARRAY` annotated as `STRING` (legacy `UTF8`), `JSON`, or `ENUM` |

- Named types follow the same rules. For example, `type Label string` works for text, and `type Digest []byte` works for both text and binary data.
- Use `*[]byte` for an optional byte array and `[][]byte` for repeated byte arrays or a list of byte arrays. A nil pointer represents null.
- A `[]uint8` field tagged as `LIST` holds individual integers.
- Binary fields in `MAP` keys use `string`, even in nested structs, because Go requires comparable keys. Binary fields in `MAP` values use `[]byte`.

Column reads, dictionary values, and statistics bounds follow the inferred types. Each byte slice is independently mutable. JSON text keeps its original whitespace and number formatting.

Use `parquet.WithByteSlices(true)` to get text as `[]byte` in inferred rows, columns, dictionaries, and statistics. Explicit struct fields keep their declared types.

See the [byte representation example](example/byte_representation/byte_representation.go) for typed and inferred reads of the same file.

#### Fixed widths

Each value must match the column width exactly. The writer rejects empty slices and values of the wrong length.

| Column | Width in bytes | Schema `length` |
| --- | --- | --- |
| Unannotated FLBA or FLBA with `DECIMAL` | Declared width | Required, positive |
| FLBA with `FLOAT16` | 2 | Omit or set to `2` |
| FLBA with `INTERVAL` | 12 | Omit or set to `12` |
| FLBA with `UUID` | 16 | Omit or set to `16` |
| `INT96` | 12 | Omit |

Struct tags, CSV metadata, and JSON schemas reject an explicit `length=0` for FLBA. A `parquet.Tag` built in Go treats zero as an omitted length. When calling `parquet.StrToParquetTypeWithLogical` directly, pass `2` for `FLOAT16` and `16` for `UUID`.

#### Text conversion

- `parquet.ConvertToJSONFriendly` and `parquet.ConvertValue` accept both strings and byte slices. They render text as strings and unannotated byte arrays as base64. Interpreted mode renders byte-backed `DECIMAL` values as exact `json.Number` values. Raw mode renders them as base64.
- `CSVWriter.WriteString` and `JSONWriter.Write` expect base64 for unannotated FLBA values. The decoded bytes must match the declared width. See [Value Modes](#value-modes).
- `CSVWriter.Write` accepts physical values as `string` or `[]byte` for `BYTE_ARRAY`, FLBA, and `INT96`. Only an untyped `nil` represents null. A nil byte slice represents an empty value.
- `parquet.ParseIntervalString` accepts intervals such as `2 mon 3 day 4.500 sec`. Months and days are unsigned integers. Seconds may include a fraction and are rounded to milliseconds. Unit names start with `mon`, `day`, or `sec`, ignoring case.

### Reading Values

Readers preserve whether an optional group containing a VARIANT is present. An absent group has a nil group pointer. A present group has a non-nil group pointer even when its VARIANT field is absent.

| Optional VARIANT field | Read into `*any` | Read into `*parquet.Variant` |
| --- | --- | --- |
| Absent | Nil pointer | Nil pointer |
| Present, encodes null | Pointer to a nil interface | Pointer to the encoded null |
| Present, encodes a non-null value | Pointer to the decoded value | Pointer to the encoded value |

An optional `*any` field uses the same mapping on write. A nil pointer omits the VARIANT, and a pointer to a nil interface writes a present VARIANT encoding null.

Readers and writers support directly REPEATED VARIANT fields, VARIANT fields inside repeated groups and LIST elements, LISTs of VARIANTs, and MAPs with VARIANT values. Each element or map entry holds its own VARIANT, which can itself contain an array or object. When a VARIANT element or map value stores its array in a shredded `typed_value` LIST, the reader preserves empty arrays, null elements, and nested array boundaries.

A shredded `typed_value` column reads as the VARIANT type the [shredding spec](https://github.com/apache/parquet-format/blob/master/VariantShredding.md#shredded-value-types) gives its Parquet type:

- A `DATE`, `TIME`, `TIMESTAMP`, `DECIMAL` or `UUID` column, an `INT(8)` or `INT(16)` column and an unannotated `BYTE_ARRAY` read as that VARIANT type, not as the physical value.
- A type the spec does not list, such as an unsigned integer, a `DECIMAL` of more than 38 digits, or a fixed-length byte array that is neither a `DECIMAL` nor a 16-byte `UUID`, fails with `is not a type a shredded VARIANT can use`, even when no row holds a value.
- An annotation the physical type cannot hold, such as `DECIMAL(12, 2)` on `INT32`, is dropped first, as for any column (see [Logical Types](#logical-types)), so the column is judged by its physical type alone.
- These columns used to read as their physical values, so a `DATE` came back as an integer and a binary as a string, and the unlisted types read without an error.

A `Reader[T]` reads a shredded VARIANT into a VARIANT field of `T` as well:

- A VARIANT the reader schema leaves unshredded, such as a field of `T`, asks for a REQUIRED `metadata` and `value`, so the reader takes its columns from the file, whose `value` may be OPTIONAL or absent.
- A VARIANT the reader schema shreds itself, with a `typed_value` or without a `value`, must match the file like any other column.

Each VARIANT, whether a field, a LIST element or a MAP value, reads into one of these Go types:

| Go type | Holds |
| --- | --- |
| `any` or `*any` | The decoded value: an array as `[]any`, an object as `map[string]any` |
| `parquet.Variant` or `*parquet.Variant` | The encoded metadata and value bytes |

A directly REPEATED VARIANT reads into, and writes from, a slice of one of them, such as `[]any`, which is what `Reader[any]` infers for it; writing a single value without the slice fails. Reading returns an error for:

- a slice in place of one VARIANT, such as the elements of a `[][]any` LIST of VARIANTs;
- a REPEATED VARIANT read into anything but a slice;
- an interface the decoded value does not implement, such as `error`.

Every column of a reader reads through the one `io.ReaderAt` it was given, so wide files need no file descriptor or stream per column. Swift readers bound their concurrent range requests; see [Swift stream limits](#swift-stream-limits).

`parquet.ConvertValue` renders a column value for output, taking the schema element and the same options the write path does:

```go
rendered, err := parquet.ConvertValue(v, schemaElement)
```

A value the column cannot render is reported rather than replaced, each error wrapping `parquet.ErrUnrenderable`: BSON that does not parse or is empty, bytes the requested geospatial rendering cannot be produced from, and a `UUID`, `FLOAT16`, `INTERVAL` or `INT96` whose width is not the one the format fixes. Only the geospatial renderings that read the bytes can fail that way, `GeospatialModeGeoJSON` and `GeospatialModeHybrid`, since `GeospatialModeHex` and `GeospatialModeBase64` render any bytes; a value that is not bytes at all is reported whichever of them is selected. GeoJSON has no M ordinate, so an ISO geometry carrying one is among the bytes those two cannot read. An integer outside the range its annotation declares is reported in both modes: raw mode cannot write it back, and interpreted mode renders it by wrapping it into the annotation's width, so a `UINT_8` column holding 256 reads as 0. Both modes also report a `FIXED_LEN_BYTE_ARRAY` whose width is not the schema element's `type_length`, since no column of that width can hold it; interpreted mode returns the base64 or decimal it rendered alongside the error. A column annotated as text is carried verbatim in both directions and measured in neither. A number-backed column given a value of the wrong Go type still passes it through, since only a corrupt reader produces one.

Text columns render as text. `STRING`, `ENUM` and `JSON`, under either spelling of the annotation, render a `string` whatever Go type the value reaches the converter in: `"hello"`, `[]byte("hello")`, and a named type defined from `[]byte` holding those bytes all render as `"hello"`.

Raw and interpreted conversion both normalize byte slices for text annotations.

A value whose Go type is defined from `int32` or `int64`, such as `type cents int32`, converts as the built-in integer would. This applies to `parquet.ConvertToJSONFriendly`, both modes of `parquet.ConvertValue`, and the exported converters such as `parquet.ConvertDecimalValue`.

| Column | Named value comes back as |
| --- | --- |
| `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, narrow or unsigned integer | The converted rendering, such as `json.Number("2.56")` |
| Unannotated, legacy `DATE` with no logical type, `INT_32`, `INT_64`, signed 32- or 64-bit `INTEGER` | The value itself, so its `MarshalJSON` or `MarshalText` still applies |

Raw mode returns the value itself for every integer column, and reports one outside a narrow annotation's range.

`parquet.ConvertToJSONFriendly` and `parquet.ConvertValue` also take any other Go integer, named or not, and render it as the column's physical value would render:

- An `int16` holding 256 in a `DECIMAL(9,2)` column renders `2.56`, and an `int64` in an `INT32` `DATE` column renders the date.
- A value the column cannot hold is reported with `parquet.ErrUnrenderable` in both modes, alongside the rendering of its truncation. An `int64` above 2³¹−1 in an `INT32` column is one. The range is the writer's, described under [Primitive Types](#primitive-types).
- Where the column passes the value through and stores the same number, it comes back as itself, as for `cents` above. Otherwise it comes back as the stored value, so a `uint32` above 2³¹−1 in a `UINT_32` column renders in raw mode as the negative `int32` the raw scan reads back.
- The exported converters, such as `parquet.ConvertDecimalValue`, still take only `int32`, `int64` and types defined from them.

A call the column cannot answer is reported separately: `parquet.ErrInvalidSchemaElement` for a nil schema element, or one carrying no physical type where the rendering needs one (raw mode, which is a reading of that type and nothing else, and the `DECIMAL` converter, the one interpreted converter that reads it), and `parquet.ErrUnsupportedValueMode` for a mode outside the two defined ones. A caller can tell the three apart with `errors.Is` rather than by matching on strings.

On error the returned value is a rendering rather than nil, so a caller that wants to carry on with one can: in interpreted mode a best-effort substitute, such as base64 for unparsable BSON or a `wkb_hex` map for unparsable WKB, and in raw mode the base64 of the bytes for a byte-backed column of the wrong width, the value itself otherwise. `ConvertValue` also honours `WithValueMode`, which is how a value is read back in the raw form it was written; see [Value Modes](#value-modes).

`parquet.ConvertVariantValue` follows the same two-result convention. Invalid metadata or value bytes return a map containing the base64 of both byte arrays alongside an error wrapping `parquet.ErrUnrenderable`. Invalid value bytes include:

- bytes after the value, or left over inside an array element or object field;
- invalid container offsets;
- objects and arrays nested more than 1000 levels deep. The format sets no limit; 1000 matches Spark's `parse_json`.

Writers don't check nesting, except where the encoder decodes an embedded `parquet.Variant` to check or remap its field IDs. An object's values may be stored in a different order from its field IDs, as the format permits.

A zero-length value decodes to nil without checking metadata, as it always has; the VARIANT null is the one byte `0x00`. `EncodeVariantObject` and `EncodeVariantArray` write empty containers as `02 00 00` and `03 00 00`. The decoder also accepts the two-byte forms `02 00` and `03 00` from earlier parquet-go releases, but no other short headers.

`parquet.AnyToVariant` and `parquet.EncodeGoValueAsVariantWithMetadata` encode map keys and exported struct fields in field-name order, including nested Go maps and structs. The decoder accepts object fields in any order.

When a `parquet.Variant` or `*parquet.Variant` supplies its own dictionary, the encoder uses it to resolve field IDs to names, then looks up those names in the enclosing dictionary.

- `AnyToVariant` builds a dictionary from all keys in the value. Embedded containers need metadata only if they contain object field IDs. Arrays of scalars and empty objects can omit it, even inside nested arrays.
- `EncodeGoValueAsVariantWithMetadata` and `MergeVariantWithTypedValue` use the caller-supplied dictionary. An embedded value with absent or empty metadata inherits that dictionary.

VARIANT local timestamps (`TimestampNTZMicro` and `TimestampNTZNano`) render with six and nine fractional digits respectively, independent of the host time zone. They render without a suffix, for example `2023-07-01T00:00:00.123456`. UTC-adjusted VARIANT timestamps retain the `Z`.

VARIANT metadata carries `offset_size_minus_one` in bits 6-7 of its header byte, and object headers carry `field_id_size_minus_one` in bits 2-3 and `field_offset_size_minus_one` in bits 0-1, as the encoding specifies. Files written by parquet-go v3.8.3 and earlier put the metadata field in bits 5-6 and swapped the two object fields. Objects using one width throughout, which is most of them, read the same either way.

Those files are still read. No header bit tells the two layouts apart, and bit 5 of a metadata header is reserved and ignored here as the format requires, so they are told apart by where they end: metadata must end at the end of its dictionary, and an object at the end of the value handed to it, and a reading with the wrong widths stops somewhere else. The older widths are tried only once the conforming ones have failed that test. Metadata carrying bytes after its dictionary is reported for the same reason, as a value carrying bytes after it already was.

UTF-8 validation is opt-in. Pass `parquet.WithEnforceUTF8(true)` to a row or column reader, a writer, or a conversion helper to reject malformed text in `BYTE_ARRAY` columns annotated as `STRING`/`UTF8`, `JSON`, or `ENUM`. Errors wrap `parquet.ErrUnrenderable` and identify the first invalid byte. A rejected write leaves the row out of the file. A failed read consumes the requested batch. Readers use the file annotations even when a projection requests text as `[]byte`. They also validate dictionary entries, footer statistics and column index bounds. Binary columns preserve arbitrary bytes.

With enforcement enabled, `JSONWriter` deliberately validates the complete input document before schema projection, including object names and fields the schema does not select; it rejects invalid UTF-8 and unpaired Unicode escapes. Both JSON decoding paths reject a leading UTF-8 BOM. JSON numbers retain their exact text. Go 1.27 uses standard-library jsonv2; Go 1.25 and 1.26 use a pinned, verified upstream commit compatible with Go 1.25 without requiring `GOEXPERIMENT`. Validation cannot recover bytes already replaced by an upstream JSON encoder. With enforcement off, existing conversion behavior is unchanged: malformed text bytes can survive conversion but are replaced by U+FFFD when `json.Marshal` encodes the string. Raw mode also keeps text columns as text and does not prevent that loss; neither mode silently switches malformed text to base64.

### Value Modes

`JSONWriter` and `CSVWriter` take values as text, so every logical column has two readings: the canonical text of the logical type, and the physical value the column actually stores. `parquet.WithValueMode` chooses which one the writer reads:

```go
jw, err := parquet.NewJSONWriter(ctx, jsonSchema, fw,
    parquet.WithValueMode(parquet.ValueModeRaw),
)
```

| Mode | Input grammar |
| --- | --- |
| `parquet.ValueModeInterpreted` (default) | The canonical text of the logical type: `550e8400-e29b-41d4-a716-446655440000` for `UUID`, `2023-12-25` for `DATE`, `2 mon 3 day 4.500 sec` for `INTERVAL`, Extended JSON for `BSON`. `DATE`, `TIMESTAMP`, `TIME`, `INT96` and `INTERVAL` also accept the bare number their column stores. For `INT96` that number is the whole 96-bit value, not a day: its low eight bytes are nanoseconds within the day and its high four the Julian day, so `12345` is 12,345 nanoseconds on Julian day 0. |
| `parquet.ValueModeRaw` | The physical value: base64 for every byte-backed column, the underlying number for `INT32` and `INT64` backed ones. |

Values read back render in the same two ways. `ConvertValue` and `ConvertToJSONFriendly` both take the option, and `parquet.ConvertToJSONFriendly(rows, sh, parquet.WithValueMode(parquet.ValueModeRaw))` renders every leaf, including those inside lists, maps, and nested groups, as its physical value instead of its logical reading. Both report a mode outside these two as `ErrUnsupportedValueMode`.

Three rules hold in both modes. A column annotated `UTF8`, `ENUM`, or `JSON` is text and is stored verbatim, whether the annotation is the converted type or the logical type, since there is nothing to interpret; an unannotated `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` is base64, matching what the read path renders for it; and `INT96` keeps its own timestamp form in interpreted mode and is base64 in raw mode.

`GEOMETRY` and `GEOGRAPHY` take the object their `GeospatialJSONMode` renders, described under [Geospatial Values](#geospatial-values). WKT is not a form any mode renders, so it is refused with an error naming the form the column does take.

Numbers are checked against the column rather than cast through it, in both modes. A value takes the whole field, surrounding whitespace aside, and anything else is reported:

| Column | Rule | Rejected, for example |
| --- | --- | --- |
| `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE` | The physical type's range | `2023-12-25` into `INT32` |
| `FLOAT16` | Go's floating-point grammar, with surrounding whitespace allowed and the whole field consumed; the exact value rounds to the nearest `FLOAT16`, ties to even, and from 65520 in magnitude to an infinity | `9.5abc` |
| `INT_8`…`INT_64`, `UINT_8`…`UINT_64` | The annotation's width and signedness | `256` or `-1` into `UINT_8`, `"123abc"` |
| `INTEGER` logical type | The annotation's width and signedness | the number `1000` into `INTEGER(8)` |
| `DATE`, `TIMESTAMP`, under either spelling | The physical type's range, for the bare day or tick count these also accept | `"19723abc"` for a day, `"123abc"` for a logical `TIMESTAMP` |

The rule holds however the value arrives. CSV and JSON writers use the same scanner for integer columns.

`JSONWriter` takes the JSON form the column is written in, and reports the ones it is not. A column holding a number takes a JSON number: `{"n": "7"}` for an `INT64` is refused rather than parsed as text, as are the unsigned and signed integer annotations. `BOOLEAN` takes `true` or `false`. `FLOAT` and `DOUBLE` additionally take the non-finite values in quotes, since JSON has no number for them: the reader emits `"NaN"`, `"Infinity"` and `"-Infinity"`, and any other spelling `strconv.ParseFloat` reads as non-finite, such as `"Inf"`, is taken as well. The annotations whose JSON form genuinely is a string are unaffected, because a string is what the reader produces for them and so what has to write back: `TIME`, `TIMESTAMP`, `INTERVAL`, `UUID`, `FLOAT16`, `DECIMAL`, the text and byte-backed columns, and `DATE` under its logical annotation. A column carrying only the legacy converted `DATE` reads back as its day count, a number, and takes either form. Errors name the column's physical type and the form supplied. Raw mode keeps its own grammar, described under [Value Modes](#value-modes).

`JSONWriter` matches each property to the field whose file name it spells exactly, including inside a struct MAP key:

- For a field named `aB`, only `aB` matches. `AB`, `ab` and the Go field name are unknown properties, which the writer ignores.
- A property repeated in one object keeps its last value, so `{"x":1,"x":2}` writes `2`.

A JSON `null` writes a null wherever the column is `OPTIONAL`, whether a field, a LIST element or a MAP value, and in an `UNKNOWN` column. A null for a whole `REPEATED` field writes it with no elements. A `VARIANT` takes a null in every position: an `OPTIONAL` one becomes a column null, while a `REQUIRED` one or an element of a `REPEATED` one stores the VARIANT null value. Anywhere else the column cannot hold a null, so the write fails instead of storing an empty value: a null `REQUIRED` field, element or value, including a LIST, MAP or group, fails with `REQUIRED and cannot take a JSON null`, and a null element of any other `REPEATED` field fails with `REPEATED and cannot take a JSON null element`. A `null` row fails with `cannot write a null JSON row`, just as a nil row fails with `cannot write nil row`. A missing property follows the same rule: an `OPTIONAL` field becomes a null and a `REPEATED` one has no elements, while a missing `REQUIRED` field, including a LIST, MAP or group, fails with `REQUIRED and missing from the JSON object` instead of being written empty. To store an empty LIST or MAP, or a group whose fields are all null, write `[]` or `{}`.

A `REPEATED` field takes a JSON array of its elements, as a Go row takes a slice:

- A bare value fails with `REPEATED and takes a JSON array of its elements`, and so does an object for a `REPEATED` group.
- An array inside that array fails with `not an array inside its array`, except in a `VARIANT`, whose elements are whole VARIANTs and can be arrays.
- A bare value used to be written as an empty field, losing it, or in a `VARIANT` as the field's one element.
- An array inside the array used to crash the writer at `Close`.

Both spellings of an integer annotation behave identically, which matters because a schema built from a tag carries both while a schema built from raw `format.SchemaElement` values may carry only the converted type. An annotation the physical type cannot hold, such as `INT_8` on an `INT64` column, is not applied at all: the column's own range decides, since that is what the read path renders. When a schema element carries a logical type, that alone decides, as it does on read: a converted `INT_8` under a logical `DATE` is not applied either.

An 8- or 16-bit annotation is checked in raw mode as well, since every value it can hold fits the physical `INT32` and the two ranges therefore cannot disagree. `UINT_32` and `UINT_64` are the exception: raw mode carries the upper half of their range as a negative physical value, so the physical number is the whole story and there is nothing further to check.

A column whose value travels as text taken at face value — base64 for a byte-backed column with nothing to interpret, the string itself for one annotated as text — requires an actual JSON string. A number or boolean is rejected rather than rendered to text and read as if it had been one, even though `true` is valid base64 and a number under `UseNumber` is a `json.Number`, which is a string to Go. So `{"zip": 94110}` into a `UTF8` column fails. Quote such a value, or declare the column as the type it holds. `INT96` is not in that set: it reads its timestamp form and falls back to the bare 96-bit integer the column stores, so a number is a value it holds.

The mode reaches the conversion helpers as `parquet.ValueOption`, which `parquet.StrToParquetTypeWithLogical` accepts as a trailing argument. `Writer[T]` over structs and maps is unaffected: its values are already typed, so there is no text to read either way.

`parquet.ConvertValue` takes the mode too, so a value reads back in the form it was written: raw rendering emits base64 for a byte-backed column and the underlying number otherwise, which is exactly what the raw write path takes.

### BSON Values

A `BSON` column is a `BYTE_ARRAY` holding a BSON document, and its Go representation is a `[]byte` containing the raw document. Its interpreted form on both sides is [canonical MongoDB Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/): `parquet.ConvertValue` renders a document as Extended JSON text, and `JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetType` helpers read that text back. Canonical rather than relaxed, because the `{"$numberInt": "1"}` wrappers are what distinguish an `int32` from an `int64` and an `ObjectID` from a string; relaxed and hand-written JSON such as `{"i": 1}` is accepted on input as well.

The text is a JSON string in JSON output, not a nested object, so the document's own field order survives: a Go map would have reordered the fields and written back a different document. A JSON object for a `BSON` column is therefore an error rather than an alternative spelling. Text that is not exactly one JSON document fails the write with a `parse BSON` error, trailing text included.

Extended JSON is MongoDB's format and this library renders it as specified, including where the specification cannot express what BSON holds. A caller that needs the bytes themselves reads the column in raw mode, which is base64 of the document and lossless for everything below; a caller working in Extended JSON decides for itself what these mean:

| Document | What Extended JSON does with it |
| --- | --- |
| A nested document whose keys spell a wrapper, such as `{"x": {"$numberInt": "1"}}` where `$numberInt` is an ordinary field | Indistinguishable from the `int32` 1; the specification requires it to be read as the type it names, and offers no escape |
| A `double` holding a NaN whose sign or payload is not the driver's own | Every NaN is spelled `"NaN"`, so both are gone |
| A key or string that is not valid UTF-8, which BSON requires both to be | Rendered as U+FFFD, as in any JSON |
| A regular expression whose option letters are not in alphabetical order, which BSON also requires | Comes back sorted: the same expression, different bytes |
| A malformed binary of the deprecated `0x02` subtype, missing the length prefix its payload carries | Gains that prefix on every pass through the rendering, rather than settling after one |
| A document nested more than 200 levels deep | The driver's Extended JSON parser stops there, though its BSON decoder does not, so the text it renders will not parse again |

Two of these fail louder than the rest, and a pipeline that reads a column and writes it back should expect it: where a wrapper-shaped document's value does not fit the type its key names — `{"$numberInt": "A"}`, or an `$oid` that is not hex — and where a document is nested past 200 levels, the rendering does not parse at all. Feeding such a rendering to a writer, or `parquet.ConvertToJSONFriendly` output straight into one, fails with a `parse BSON` error rather than storing a changed document.

The write path has the same shape: the Extended JSON parser accepts a raw byte in a key that the rendering then spells U+FFFD, so text written and text read back can disagree. So a read-modify-write of one of these documents through the interpreted path changes it, without an error. That is a property of Extended JSON rather than of this library, and raw mode is the way around it. Rendering costs about 1.25 to 1.4 times a `map[string]any` conversion, and raw mode roughly 30 to 40 times less than either; `BenchmarkBSON` measures all three.

### Geospatial Values

A `GEOMETRY` or `GEOGRAPHY` column is a `BYTE_ARRAY` holding WKB. Unlike every other logical type, its interpreted form is not one shape but four, chosen by `parquet.GeospatialJSONMode`, and the write path takes whichever one the same config renders. Symmetry is by mode rather than by shape: no sniffing, and nothing to guess.

| Mode | Form, read and written | Round trips exactly |
| --- | --- | --- |
| `GeospatialModeHex` (the `GEOMETRY` default) | `{"wkb_hex": "0101…", "crs": "OGC:CRS84"}` | yes |
| `GeospatialModeBase64` | `{"wkb_b64": "AQEA…", "crs": "OGC:CRS84"}` | yes |
| `GeospatialModeHybrid` | both, plus `geojson`; the write path reads the WKB half | yes |
| `GeospatialModeGeoJSON` (the `GEOGRAPHY` default) | a GeoJSON geometry, wrapped in a Feature unless `WithGeospatialGeoJSONAsFeature(false)` | no, see below |

`JSONWriter` is handed the object itself, which is the one case where a primitive column takes a JSON object rather than a scalar. `CSVWriter` has no way to carry an object, so a geospatial cell is the JSON text of that same object.

GeoJSON mode cannot always carry the bytes back:

| Limit | Consequence |
| --- | --- |
| `CoordPrecision` defaults to 6, so coordinates are rounded before they are rendered | `WithGeospatialCoordinatePrecision(-1)` turns rounding off, so coordinates round trip exactly |
| The GeoJSON write path always encodes little-endian WKB | a big-endian value writes back as the same geometry in different bytes |
| GeoJSON has no M ordinate | a geometry carrying one is refused on read in GeoJSON and hybrid mode, so it never reaches the write path; hex and base64 carry it untouched in both directions |
| `GeospatialReprojector` transforms to CRS84 one way, with no inverse | a reprojected rendering cannot be written back to its original CRS |

So a read-modify-write in GeoJSON mode can move a coordinate, quietly, at the default precision. The three WKB-carrying modes have no such gap, and raw mode — base64 of the WKB, unchanged in both directions — costs a third to a fifth of what the others do, `BenchmarkGeospatial` measuring all five.

Two edits the write path silently ignores, in any mode. The `crs` and `algorithm` fields a rendering carries are decoration on the way in: the column's own annotation decides them, so changing either and writing the value back does nothing and reports nothing. And in hybrid mode the WKB half is what is stored, so an edited `geojson` beside an unedited `wkb_hex` writes the original geometry — edit one or the other, not both.

For geometries containing only the seven basic types, every mode checks that the bytes it ends up with are one whole WKB geometry and nothing more. That measurement reads structure rather than coordinates, so it covers Z, M and ZM as well as 2D: a `POINT Z` is carried through untouched, and a truncated one is refused. It also holds a container to the ISO rule that its members share its own dimension — a `MultiPointZ` holds `PointZ`, a plain `MultiPoint` holds plain `Point` — and to the OGC rule that a `MultiPoint` holds points and nothing else, which a `GeometryCollection` alone is exempt from. A standardized code above `GeometryCollection`, such as `CircularString` or `TIN`, has no body reader here. When encountered at the root or inside a nested collection, its header is checked and its bytes are preserved; validation stops there because the remaining members and trailing bytes cannot be located.

The check is also the one way the reader can hand you a value it will not take back. Hex and base64 render bytes without parsing them, so a column holding something the check refuses reads back cleanly as `{"wkb_hex": …}` and then fails on the way in: a corrupt value, one written with EWKB's SRID flag, or a geometry whose members disagree with their container on dimension or type — well formed by every other measure, and malformed by the one above. Raw mode moves any of those without inspecting them in either direction.

### UUID Values

A `UUID` column is a `FIXED_LEN_BYTE_ARRAY(16)`. Pass the 16 raw bytes in a `[]byte` field when writing typed rows.

Writers that take string input parse the value instead. `JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetTypeWithLogical` helper accept these textual forms:

| Form | Example |
| --- | --- |
| Canonical dashed | `550e8400-e29b-41d4-a716-446655440000` |
| Undashed hex | `550e8400e29b41d4a716446655440000` |
| Braced | `{550e8400-e29b-41d4-a716-446655440000}` |
| URN | `urn:uuid:550e8400-e29b-41d4-a716-446655440000` |

The writers pass the column's declared width to those helpers themselves; a direct caller has to pass `16`, as noted under [Fixed widths](#fixed-widths).

Any other input fails the write with a `parse UUID` error, including a 38-byte string in some wrapper other than braces such as `[550e8400-e29b-41d4-a716-446655440000]`. A 16-byte binary string is not one of these forms; convert such a value first, for example with `uuid.FromBytes([]byte(v))` and `String()`.

JSON output renders UUID columns as canonical dashed strings, so values read that way can be written back without conversion.

### DECIMAL Values

A `DECIMAL` column stores an unscaled integer and a fixed `scale`. Every conversion here carries that integer as a `big.Int`, so a `DECIMAL(38, 2)` stays exact end to end.

`JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetType` helpers parse decimal text at arbitrary precision. Plain (`123.45`) and exponent (`1.2345e2`) forms are both accepted. Digits below the column's scale are rounded half away from zero, the rule SQL engines use when casting to a narrower `DECIMAL`. Bad input fails the write rather than being stored as a different number:

| Input | Error |
| --- | --- |
| More digits than the declared `precision` | `exceeds precision` |
| Too large for the physical type or the column width | `does not fit` |
| Not decimal text, such as `1/2`, `0x10`, or `NaN` | `parse DECIMAL` |

The precision check needs the `DECIMAL` logical type. Every schema built from a struct tag, JSON schema, or CSV metadata entry carries one, so it is skipped only for a caller that passes a bare `convertedtype=DECIMAL` to the helpers. `Writer[T]` over structs and maps stores the unscaled integer as given, checking neither precision nor width, the same way it handles `UUID`.

JSON output is the exact decimal text, trailing zeros included, carried in a `json.Number`. `encoding/json` writes that as a bare number, so a `DECIMAL(38, 2)` reads back as `123456789012345678901234.56` and can be written back unchanged. Decoding into a Go `float64` still yields one, with the rounding that implies.

### TIME Values

A `TIME` column holds elapsed time since midnight, so the only legal values are `[0, 24h)`: for `TIME_MILLIS` that is `0` through `86399999`, and `86400000` is already out of range.

`JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetType` helpers accept either a clock string (`23:59:59.999`, `12:34:56.789012345`, or `12:34:56` with no fraction) or a bare count of the column's unit since midnight. A value past the end of the day, or a negative one, fails the write with an `outside [0, 24h)` error, and input that is neither form, `12abc` included, fails with a `parse TIME_MILLIS` error rather than being stored as the digits it happens to start with. `Writer[T]` over structs and maps stores the integer as given, checking nothing, the same way it handles `UUID` and `DECIMAL`.

JSON writers accept numeric TIME values and reject fractional tick counts.

JSON output renders a `TIME` as `HH:MM:SS` with the column's fractional width. An out-of-range value can only come from another writer; the sign applies to the whole value and the hour field grows past 24, so `-1000` reads as `-00:00:01.000` and 25 hours as `25:00:00.000`, neither of which can be written back as a different value.

### TIMESTAMP Values

A `TIMESTAMP` column stores a count of milliseconds, microseconds, or nanoseconds since the Unix epoch, and `JSONWriter`, `CSVWriter`, and `parquet.StrToParquetTypeWithLogical` accept either an RFC 3339 timestamp or that bare count. Bare counts must occupy the whole field, so `"123abc"` fails for both logical and legacy converted annotations.

Local timestamps (`isAdjustedToUTC=false`) preserve the input's wall-clock fields. For a local millisecond column, `2023-07-01T00:00:00-07:00`, `2023-07-01T00:00:00Z`, and `2023-07-01T00:00:00` all render as `2023-07-01T00:00:00.000`. For a UTC-adjusted column, the same offset-bearing input renders as `2023-07-01T07:00:00.000Z`, and input without an offset is taken as UTC.

Legacy converted timestamp and time types stand for UTC-adjusted values, as the Parquet specification defines them:

- A field tagged `convertedtype=TIMESTAMP_MILLIS`, `TIMESTAMP_MICROS`, `TIME_MILLIS`, or `TIME_MICROS` is written with a UTC-adjusted logical type. Add `isadjustedtoutc=false` for a local one.
- A local millisecond or microsecond timestamp or time still carries the legacy converted type alongside its local logical type, as the specification requires for older readers. Its logical type decides how it is read. Nanosecond units have no converted type.

`parquet.TIMESTAMP_MILLISToTime`, `parquet.TIMESTAMP_MICROSToTime`, and `parquet.TIMESTAMP_NANOSToTime` return local timestamp fields in `time.UTC`. To interpret those fields in a particular location, construct a `time.Date` with the returned calendar and clock fields and the intended location.

Millisecond and microsecond conversions use the column's own unit rather than scaling through nanoseconds, so `253402300799999` milliseconds reads as `9999-12-31T23:59:59.999Z`, and `1969-12-31T23:59:59.9995Z` is stored as `-1` millisecond. For `TIMESTAMP_NANOS` columns, the string writers reject dates outside the nanosecond range (roughly 1678 through 2262).

`parquet.TimeToTIMESTAMP_MILLIS`, `parquet.TimeToTIMESTAMP_MICROS`, and `parquet.TimeToTIMESTAMP_NANOS` return `(int64, error)`. If the count in the requested unit overflows, the helper returns zero and an error matching `errors.Is(err, strconv.ErrRange)`. Milliseconds and microseconds round down to the start of the tick, including before the epoch. The [all types example](example/all_types/all_types.go) shows how to handle conversion errors for all three units.

With `adjustedToUTC=true`, the range check applies to the instant. With `false`, it applies to the wall-clock fields interpreted in UTC. The nanosecond range runs from `1677-09-21T00:12:43.145224192Z` through `2262-04-11T23:47:16.854775807Z`. For example, `2262-04-12T00:00:00+01:00` fits as an instant but overflows as a local timestamp.

For `TIMESTAMP` columns, the CSV and JSON writers accept calendar years `0000` through `9999` in timestamp text. MILLIS and MICROS can render years outside that range, but the writers reject the resulting timestamp strings. To write those values back, supply the signed decimal tick count in the column's unit. For example, `10000-01-01T00:00:00.000Z` is `253402300800000` milliseconds or `253402300800000000` microseconds. In JSON, a quoted count preserves every digit even when an intermediate tool uses floating-point numbers.

A `TIMESTAMP` annotation that names no unit, including one whose unit field is set to a member this release does not know, describes nothing about the value, so the column's own `INT64` scan reads it.

### INT96 Values

An `INT96` column stores a nanosecond within the day followed by a Julian day, spanning 4713 BC to year 5874898. Both halves are carried whole: JSON output renders the value as an ISO 8601 timestamp with all nine fractional digits, and `JSONWriter`, `CSVWriter`, and `parquet.ParseINT96String` read that form back, including years that are negative or wider than four digits. A year has at least four digits after an optional minus sign, so `0999`, `-0123`, and `10000` are accepted while `999` and `-123` are not.

A timestamp the column cannot hold fails the write rather than being stored as a different one: a day past either end of the range gives an `outside the range an INT96 can hold` error, and a day that does not exist in the year supplied, such as `10001-02-29`, gives an `out of range for February` error. Input that is neither a timestamp nor a bare integer fails with a `parse INT96 timestamp` error. The legacy bare-integer form writes the value as a little-endian 96-bit two's-complement integer, so it must lie in [-2^95, 2^95-1]; anything outside fails with an `outside the signed 96-bit range` error, including the values from 2^95 to 2^96-1 that earlier releases accepted and stored as negative numbers.

### Repetition Types

| Repetition Type | Go Declaration | Description |
| --- | --- | --- |
| `REQUIRED` | `V1 int32` with tag `parquet:"name=v1, type=INT32"` | Standard required field |
| `OPTIONAL` | `V1 *int32` with tag `parquet:"name=v1, type=INT32"` | Use a pointer for optional fields |
| `REPEATED` | `V1 []int32` with tag `parquet:"name=v1, type=INT32, repetitiontype=REPEATED"` | Use a slice with `repetitiontype=REPEATED` |

An `OPTIONAL` field must be a pointer, including `[]byte`, LIST, MAP, and struct fields; that is the only way the writer can tell a present value from a null. The one exception is a `VARIANT` column, which may also be an interface such as `any`. A writer created from a Go struct rejects any other `OPTIONAL` field. A writer created from a JSON schema, a `*parquet.SchemaHandler`, or a `[]*format.SchemaElement` has no Go type to check, so it writes a non-pointer field as present, never as a null. Readers still accept non-pointer `OPTIONAL` fields and read a null as the zero value.

A `REPEATED` field is a slice holding one level of elements, and neither the field nor an element can be null:

- The field must be a slice, not a single value or a pointer to one; an empty or nil slice writes no elements.
- An element may be a pointer, such as `[]*int32` or `[]*Struct`, but a nil element fails the write.
- `[]byte` is one value, so a repeated byte array is `[][]byte`.
- A slice of slices such as `[][]int32` needs a LIST.

LIST and REPEATED are different in the Parquet format. Prefer LIST for list data.

The reader uses the logical type when present and falls back to the converted type only when the logical type is absent. The writer emits both annotations when a mapping exists. Nanosecond timestamps have only a logical type, and `INTERVAL` has only a converted type.

The reader recognizes LIST and MAP groups by their annotation and structure.

- For example, a group with logical type `LIST` and converted type `MAP` is read as a LIST.
- A three-level LIST can use any names for its repeated group and element. For example, Athena writes `bag` and `array_element` instead of `list` and `element`. Such a file reads into a Go slice declared with `type=LIST`. Without a schema, it infers as a slice.
- Some repeated groups are the list element itself, not a wrapper, whatever they are named. This applies when the group's only field is itself repeated, or when the group is named `array` or `<list>_tuple`. This is the Parquet spec's legacy rule, and a typed read never skips such a group as a wrapper. It matches the file's repeated field by position when its own schema has one too, so a field read as `l_tuple` can read a file's `array`. The same goes for a repeated field directly under the LIST, whether a leaf or a group of several fields. Without a schema these infer as a struct holding the repeated field, and `parquet.ConvertToJSONFriendly` renders them as a list of that element, so `[{"element":[1,2]},{"element":[3]}]` for a `list` group around a repeated `element`.
- Such an element can itself be a LIST, legacy or three-level, or a MAP. parquet-avro's default layout for nested arrays has a legacy one: `l (LIST) { repeated group array (LIST) { repeated int32 array } }`. Every value, empty inner list and empty map reads, whatever the levels are named, and `parquet.ConvertToJSONFriendly` renders a list of lists, such as `[[1,2],[],[3]]`, or a list of maps.
- Without a schema, a three-level LIST element infers as a slice and a MAP element with a value as a map. A legacy LIST element infers as a struct, as above.
- A MAP's repeated group and its two fields can have any names. The first field is the key and the second the value, whatever they are called. For example, Impala names the repeated group `map`, and some writers use `entries`. Such a file reads into a Go map declared with `type=MAP`. Without a schema it infers as a map, where it used to infer as a struct holding the repeated group.
- A group annotated `MAP_KEY_VALUE` that is not inside a MAP reads as a MAP. Some old writers used that annotation in place of `MAP`, and the spec's backward-compatibility rules accept it.
- A MAP may omit its value, as [MAPs without a value](#maps-without-a-value) describes.

Writers always use the spec's LIST and MAP level names, whatever schema they are given:

- A three-level LIST's repeated group and element are named `list` and `element`.
- A MAP's repeated group and its fields are named `key_value`, `key` and `value`, or just `key_value` and `key` in a MAP without a value.
- A legacy LIST, such as a two-level one or one whose repeated group is named `array` or `<list>_tuple`, is rejected, as [Logical Types](#logical-types) describes. Such LISTs used to be written as given.
- A JSON schema, `*parquet.SchemaHandler` or `[]*format.SchemaElement` with other names used to keep them. Examples are a schema copied from an Athena or Impala file, and a JSON `type=LIST` field whose element has another name.
- A MAP annotated `MAP_KEY_VALUE` is written as `MAP`.
- `WithColumnEncrypted` paths use these names too, so a MAP key column is `parquet.ColumnPath{"m", "key_value", "key"}` and a LIST element column is `parquet.ColumnPath{"l", "list", "element"}`.

#### MAPs without a value

The spec lets a MAP leave out its value. Go has no map type for keys alone, so:

- Such a MAP reads as a struct holding its repeated group of keys. A struct that spells out the levels, tagged `convertedtype=MAP`, reads and writes one, matching a file's levels by position whatever their names.
- `parquet.ConvertToJSONFriendly` renders it as an array of its keys, such as `{"tags":["a","b"]}`, as PyArrow and Polars read it. `JSONWriter` takes the same array, so its rows round-trip whatever names the schema gives the levels.
- DuckDB and Spark reject such files, and hyparquet reads them as a group of `key_value` structs.
- It used to render as, and `JSONWriter` used to take, an object holding the repeated group.

This struct reads and writes a MAP of string keys named `tags`:

```go
type Row struct {
    Tags struct {
        KeyValue []struct {
            Key string `parquet:"name=key, type=BYTE_ARRAY, logicaltype=STRING"`
        } `parquet:"name=key_value, repetitiontype=REPEATED"`
    } `parquet:"name=tags, convertedtype=MAP"`
}
```

## Encoding Support

| Encoding | Types | Read | Write |
| --- | --- | --- | --- |
| `PLAIN` | All types | Y | Y |
| `PLAIN_DICTIONARY` | All types | Y | Y |
| `RLE_DICTIONARY` | All types | Y | Y |
| `RLE` | `BOOLEAN`; reads also `INT32`, `INT64` | Y | Y |
| `DELTA_BINARY_PACKED` | Integer types | Y | Y |
| `DELTA_BYTE_ARRAY` | `BYTE_ARRAY`, `UTF8`, `FIXED_LEN_BYTE_ARRAY` | Y | Y |
| `DELTA_LENGTH_BYTE_ARRAY` | `BYTE_ARRAY`, `UTF8` | Y | Y |
| `BYTE_STREAM_SPLIT` | `FLOAT`, `DOUBLE`, `INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY` | Y | Y |
| `BIT_PACKED` | `BOOLEAN`, `INT32`, `INT64` | Y | N |

Encoding notes:

- For maximum compatibility, use `PLAIN` and `PLAIN_DICTIONARY`.
- Dictionary indices use the minimum bit width required by the completed row-group dictionary. Encoded dictionary value bytes are capped at 1 MiB by default, after which the writer uses `PLAIN` encoding for subsequent pages; tune the cap with `parquet.WithMaxDictionarySize`.
- `parquet.WithDataPageVersion(2)` applies to both dictionary-encoded and plain data pages.
- The writer still limits `DELTA_BINARY_PACKED` and `DELTA_LENGTH_BYTE_ARRAY` to data page v2, though the spec allows them on v1. `DELTA_BYTE_ARRAY` works with either version.
- The writer rejects `PLAIN_DICTIONARY` and `RLE_DICTIONARY` on `BOOLEAN` columns, since Apache Arrow and other readers cannot decode a BOOLEAN dictionary. Readers still accept the encoding in struct tags and JSON schemas, so files that already use one remain readable.
- The writer rejects `BIT_PACKED`, which the spec allows only for V1 repetition and definition levels and DuckDB rejects on BOOLEAN pages; remove `encoding=BIT_PACKED` from the tag to write `PLAIN`, or change it to `encoding=RLE`. Readers still accept it in struct tags and JSON schemas and decode the BOOLEAN pages that older parquet-go releases wrote with it, and V1 data pages honor `BIT_PACKED` and `RLE` repetition and definition level headers while rejecting other level encodings when the corresponding level stream is present.
- Readers cap the decoded `DELTA_BYTE_ARRAY` and `DELTA_LENGTH_BYTE_ARRAY` values they return per batch of 1,024 values at 256 MB by default, and fail the read with a `batch budget` error beyond it; change the cap with `parquet.WithMaxDecodedBatchBytes`. Only `DELTA_BYTE_ARRAY` can exceed its page, since prefix reuse lets a small page expand to many times its size; `DELTA_LENGTH_BYTE_ARRAY` stores every value's bytes, so the decoded page size limit already bounds it. Skipped values do not count toward the cap, and neither does a value that repeats the previous one or a prefix at least half its length, since it shares that value's bytes instead of copying them; shorter prefixes are copied so they never keep a much larger value alive. It bounds decoded output, not peak memory: the page buffer and the decoder's working copy of the previous value are held alongside the returned values.
- A dictionary-encoded data page whose index falls outside its dictionary fails the read or skip with a `dictionary index ... out of range` error, and one whose column chunk has no dictionary page fails with `dictionary-encoded page has no dictionary`.
- A data page whose encoding does not apply to its column's physical type, such as an `RLE` page in a `FLOAT` column, fails the read with an error naming both, even when every value on it is null.
- Use `omitstats=true` in a field tag to skip statistics for large array fields. The column chunk then carries no `Statistics`, no `SizeStatistics`, and no column index, even when all its pages are null, and the writer skips the walk over every `BYTE_ARRAY` value that `unencoded_byte_array_data_bytes` needs, which is the cost the tag is reached for. Row counts and level histograms are still computed, since the offset index counts rows and null-page detection reads the definition-level histogram whether statistics are written or not.
- Whenever min/max statistics are available, the current `min_value`/`max_value` fields are written. The deprecated `min`/`max` fields (PARQUET-251) are limited to signed sort orders; for unsigned-ordered columns (e.g. `BYTE_ARRAY`/UTF8 and unsigned integer logical types) they are omitted so legacy readers do not misinterpret them.
- `SizeStatistics.unencoded_byte_array_data_bytes` counts the bytes of each `BYTE_ARRAY` value present at the column's maximum definition level, excluding the four-byte length prefixes and counting a repeated value once per occurrence, on dictionary-encoded and plain pages alike.
- `OffsetIndex.unencoded_byte_array_data_bytes` carries that same measurement per page, so a reader pruning at page level sizes a buffer for the page it is about to read. The list covers every page of a chunk or is absent: an all-null page counts zero and keeps its slot, while a column of another type, or one tagged `omitstats`, carries no list at all.
- For a fully dictionary-encoded column chunk, `distinct_count` gives the exact number of distinct non-null values in that column for that row group alone. The writer omits the statistic for columns tagged `omitstats=true` and for chunks that fall back to `PLAIN` because adding a dictionary entry would exceed the limit set by `parquet.WithMaxDictionarySize`. It also omits the count for `BYTE_ARRAY` decimals (one number can have several byte widths), `FLOAT16` (two zero encodings), and `GEOMETRY`/`GEOGRAPHY` (two WKB byte orders). Fixed-width decimals retain the count.
- `FLOAT` and `DOUBLE` dictionaries preserve both signs of zero. The two signs compare equal and contribute one value to `distinct_count`.
- `FLOAT` and `DOUBLE` NaNs with identical bits share a dictionary entry. Different NaN bit patterns retain separate entries. The writer omits `distinct_count` when a chunk contains a NaN because NaN never compares equal to itself.
- A column with no sort order under the declared `TYPE_ORDER` carries no `min`/`max` statistics: `INT96`, whose bounds the specification tells readers to ignore under that order, the `INTERVAL` converted type, whose ordering the specification leaves undefined, and `GEOMETRY`/`GEOGRAPHY`, whose bounds belong in `GeospatialStatistics`. Its null counts are still written. A chunk with no min/max carries no `ColumnIndex`, since the index requires bounds for every page that holds a value, so its per-page null counts and level histograms go with them. A chunk whose pages are all null keeps its `ColumnIndex`, which marks each page null in place of bounds.
- For `FLOAT`, `DOUBLE`, and `FLOAT16`, the writer stores a zero minimum as `-0.0` and a zero maximum as `+0.0` in page statistics, column indexes, and chunk statistics, even when the column contains only one sign of zero. Both signs compare equal under Parquet's type-defined order, so the bounds remain marked exact.
- Column indexes advertise `ASCENDING` or `DESCENDING` boundary order when both page-level minimum and maximum bounds are monotonic under the column's Parquet sort order. Null-only pages are ignored when determining the order; non-monotonic bound sequences are marked `UNORDERED`. NaN never appears as a bound, so it cannot make a sequence non-monotonic.

### Binary statistics bound truncation

Binary footer statistics and column-index bounds are not truncated by default. Enable truncation and set its target byte length with `parquet.WithBinaryMinMaxTruncateLength`.

The maximum length applies only to these column types:

- Unannotated `BYTE_ARRAY` and unannotated `FIXED_LEN_BYTE_ARRAY`: bounds are truncated as raw bytes. The configured length is a target rather than a hard cap; if an all-`0xFF` maximum prefix cannot be incremented, the original exact maximum is retained.
- `BYTE_ARRAY` annotated with logical type `STRING` or converted type `UTF8`: minimum bounds are shortened at a UTF-8 character boundary and maximum bounds are rounded up to a valid UTF-8 upper bound. The configured length is a target rather than a hard cap for these columns; for example, with a target of 64 bytes, a stored bound may exceed 64 bytes when retaining the original value is necessary to keep a valid UTF-8 bound.

The maximum length does not apply to any other logical or converted type, including annotated `FIXED_LEN_BYTE_ARRAY`, `ENUM`, `JSON`, `BSON`, `UUID`, `DECIMAL`, `FLOAT16`, `INTERVAL`, `GEOMETRY`, and `GEOGRAPHY`. Compact Parquet bounds must remain valid values of their logical type, which arbitrary prefix truncation cannot guarantee for those annotations.

With `WithEnforceUTF8(true)`, both `DecodeStatisticsMinMax` and `ReadColumnIndex` report malformed text bounds as `ErrUnrenderable`. Null pages have no bounds to validate. Otherwise, invalid footer minimum and maximum bounds are independently treated as absent. A column index containing an invalid bound is ignored in full so malformed metadata cannot be used for page pruning. Bounds with unsupported logical ordering or validation, including `GEOMETRY` and `GEOGRAPHY`, are also treated as absent. Compact bounds for unannotated `BYTE_ARRAY` and `FIXED_LEN_BYTE_ARRAY` columns remain valid raw byte bounds.

## Compression Support

| Compression | Supported | Default Level | Library |
| --- | --- | --- | --- |
| `UNCOMPRESSED` | Y | N/A | N/A |
| `SNAPPY` | Y | N/A | `klauspost/compress/snappy` |
| `GZIP` | Y | 6 | `klauspost/compress/gzip` |
| `LZO` | N | N/A | N/A |
| `BROTLI` | Y | 6 | `andybalholm/brotli` |
| `LZ4` | Y | Fast (0) | `pierrec/lz4/v4` |
| `LZ4_RAW` | Y | Fast (0) | `pierrec/lz4/v4` |
| `ZSTD` | Y | 3 | `klauspost/compress/zstd` |

Compression notes:

- Writers default to `SNAPPY`.
- Set a file-level codec with `parquet.WithCompressionCodec`.
- Set a per-column codec with a struct tag such as `parquet:"name=col, compression=GZIP"`.
- Set codec-level compression levels with `parquet.WithCompressionLevel(codec, level)`. To override that level for one column, use a tag such as `compression=GZIP:9` in a Go struct, JSON schema, or CSV metadata.
- `LZ4` and `LZ4_RAW` write with the fast compressor by default and at level 0, so a column tag such as `compression=LZ4_RAW:0` can return to it. Levels 1 to 9 select the high-compression compressor at `lz4.Level1` through `lz4.Level9`, and other levels are rejected. An `LZ4_RAW` level used to be a raw search depth, where 0 meant no limit, so pick a level from this range instead.
- `LZ4` is deprecated and ambiguous: files in the wild carry either the Hadoop block framing that parquet-mr writes or the framed LZ4 format. Reads accept both, detected from the payload. Writes emit the Hadoop block framing, so a file written with `LZ4` is readable by parquet-mr and Arrow. Use `LZ4_RAW`, which uses raw LZ4 blocks and is the preferred LZ4 variant in the Parquet specification.
- Readers enforce a decoded page size limit, defaulting to 256 MB, set with `parquet.WithMaxDecompressedSize`.

## Readers and Writers

Writer types:

| Writer | Use |
| --- | --- |
| `Writer[T]` | Write Go structs, or rows matching a runtime schema |
| `JSONWriter` | Convert JSON rows to Parquet |
| `CSVWriter` | Write flat CSV-like data |

Reader types:

| Reader | Use |
| --- | --- |
| `Reader[T]` | Read rows into Go structs or inferred schemas |
| `ColumnReader` | Read raw column values with repetition and definition levels |

`Reader[T]` and `Writer[T]` take a struct, a pointer to a struct, or `any` as `T`; their constructors reject any other type:

- A struct `T` supplies the schema through its tags unless `WithSchema` replaces it with a JSON schema string, a `*SchemaHandler`, a `[]*format.SchemaElement`, or a pointer to another tagged struct.
- `Writer[any]` takes its schema from `WithSchema` or a later `SetSchemaFromJSON` and writes any row that schema can marshal: a struct, a pointer to one, or a `map[string]any`.
- `Reader[any]` without `WithSchema` returns rows of a struct type inferred from the file; `ConvertToJSONFriendly` turns them into `map[string]any` values.
- `map[string]any` is not a valid `T`: write maps through `Writer[any]` and read them through `ConvertToJSONFriendly`.

A `map[string]any` row, and a map for a group inside one, is keyed by the schema's Go field names (`inname`), not its column names:

- A key that names no field fails the write, and the error reports that key even when it leaves a REQUIRED field missing. When the key is one field's column name, or differs from one field's Go name only in case, the error names that Go field.
- Such a key used to be ignored, leaving its field null or failing it as missing.
- `JSONWriter` takes column names and still ignores properties that name no field.

When a reader infers its schema or a writer takes `[]*format.SchemaElement`, each sibling column gets a distinct Go field name. If multiple file names map to the same Go name, a unique exact spelling keeps it. Otherwise, the first sibling in schema order keeps it. The others get the first available numeric suffix starting at `_1`. For example, `foo` and `Foo` become `Foo_1` and `Foo`, while `a-b` and `a45b` in that order become `A45b` and `A45b_1`.

If siblings have identical file names, an inferred reader keeps both fields:

- If the repeated file name is also a Go field name, every occurrence gets a suffix. For example, two `Foo` columns become `Foo_1` and `Foo_2` when those names are available.
- A column path is ambiguous only when several columns share all of it. Under two groups named `g`, `ColumnPath{"g", "a"}` and `ColumnPath{"g", "b"}` still name one column each.
- `Lookup` returns `ErrSchemaMismatch` for an ambiguous path, and so do column keys and typed projections that select it. A projection can still read other columns.
- Read the columns an ambiguous path names through their indexes from `Leaves()`. Each column has its own cursor.

Inferred structs keep the file names as JSON tags, and `parquet.ConvertToJSONFriendly` uses them as object keys:

- When siblings share a file name, the first keeps it. Each later one gets the first numeric suffix from `_1` that no sibling's file name uses. For example, `Foo`, `Foo` and `Foo_1` get the keys `Foo`, `Foo_2` and `Foo_1`.
- Suffixes are counted within each group, so a group's keys do not depend on names in other groups.
- A `json` tag cannot spell a key that is empty, is just `-`, or has a comma. Such a field also gets a `jsonkey` tag with the exact key, which `parquet.ConvertToJSONFriendly` renders as it is.
- A field without a `jsonkey` tag, such as one in a struct you define, keeps the usual reading of its `json` tag: the name before the first comma, or the Go field name when there is no tag.
- `encoding/json` reads only the `json` tag, by its own rules. It reads `a,b` as `a` and skips a field named `-`. For a key with a quote, a backslash or an apostrophe, it uses the Go field name or cuts the key at that character, depending on the Go version.
- The generated Go names serve as field names for a schema-element writer.
- Column paths take file names only, so neither a generated Go name nor a suffixed key reaches a column.

For large files, read in chunks rather than loading all rows at once. `Reader.Rows` yields rows one at a time, fetching `WithBatchSize` rows (default 256) per batch; breaking out of the loop or cancelling its context stops it, and rows already fetched stay buffered for the next `Read`, `Rows`, or `SkipRows`. `Reader.Read` fills a slice the caller sizes:

```go
rows := make([]MyStruct, 1000)
for {
    n, err := pr.Read(ctx, rows)
    process(rows[:n])
    if errors.Is(err, io.EOF) {
        break
    }
    if err != nil {
        return err
    }
}
```

Writers buffer rows and encode them into pages in batches: a batch is encoded once its rows' estimated size reaches `WithNP` × `WithPageSize` × the number of leaf columns. After each batch, the writer ends the row group if its encoded pages, which are compressed, have reached `WithRowGroupSize`, so a group can run up to one batch past that size; `Flush` ends one early. `WithFlushThreshold` lowers each of those sizes that is larger than it: a batch is encoded once its rows' estimated size reaches the threshold, and the row group ends once its encoded pages reach it. It sets when the writer flushes, not how much memory it uses. The writer holds buffered rows and the group's encoded pages at the same time, neither size counts dictionaries or each `WithNP` goroutine's encoding and compression buffers, and row sizes are estimates, so memory use can be well above the threshold, especially for wide or dictionary-encoded schemas.

```go
pw, err := parquet.NewWriter[MyStruct](ctx, fw,
    parquet.WithRowGroupSize(parquet.DefaultRowGroupSize), // default 128M
    parquet.WithPageSize(parquet.DefaultPageSize),         // default 8K
)
```

**Distinct counts for caller-defined row groups.** `SetDistinctCount(index, count)` applies to the currently open row group. If `Write` automatically finishes a group partway through a batch, a count set beforehand can exceed that group's non-null value count and fail validation. A count set afterward applies only to the group then open. The writer clears the supplied counts after each group is written.

To make each bounded batch one row group, use `WithRowGroupSize(math.MaxInt64)`, omit `WithFlushThreshold`, and call `Flush(ctx)` after every batch. This keeps size-based flushing from ending a practical batch early. Choose batches that fit in memory, since the writer buffers the group until you flush it. With encryption, keep each encrypted column below 32,768 data pages per batch. Reaching that limit forces a row-group boundary regardless of the byte settings.

```go
type idBatch struct {
    IDs           []int64
    DistinctCount int64 // Known number of distinct IDs in this batch.
}

func writeIDBatches(ctx context.Context, dst io.Writer, batches []idBatch) error {
    type row struct {
        ID int64 `parquet:"name=id, type=INT64"`
    }
    w, err := parquet.NewWriter[row](ctx, dst, parquet.WithRowGroupSize(math.MaxInt64))
    if err != nil {
        return err
    }
    idColumn, err := w.Schema().Lookup(parquet.ColumnPath{"id"})
    if err != nil {
        return err
    }
    for _, batch := range batches {
        if len(batch.IDs) == 0 {
            continue
        }
        for _, id := range batch.IDs {
            if err := w.Write(ctx, row{ID: id}); err != nil {
                return err
            }
        }
        if err := w.SetDistinctCount(idColumn, batch.DistinctCount); err != nil {
            return err
        }
        if err := w.Flush(ctx); err != nil {
            return err
        }
    }
    return w.Close()
}
```

`Writer.Write` returns an error for a nil row or nil row pointer. `Reader.Read` reads up to `len(dst)` rows into `dst` and returns how many it read; when fewer remain, it returns them with `io.EOF`. If the requested rows cannot be unmarshaled into the destination, `Read` returns the error with the count of rows delivered before it, and still consumes the failed rows, so the next read continues after them. To read them again, call `Reset` and skip back to them. `CSVWriter.Write` and `CSVWriter.WriteString` require exactly one field per schema column and return a field-count error before buffering the row.

When a read or skip encounters missing page data, it returns an error matching `io.ErrUnexpectedEOF`. The `Rows` iterator yields that error. For compatibility, the reader accepts a page-less chunk with a positive value count when the footer declares both compressed and uncompressed sizes as zero. It supplies one null per row in that row group. A file that incorrectly sets both sizes to zero is indistinguishable from this supported case.

A closed reader rejects reads, skips, `Reset`, and `SetSchemaFromJSON` with a `reader closed` error, and a `Reader` drops the rows it had buffered. Metadata, index, Bloom filter, and page inspection methods keep working through the caller's file handle, and closing a closed reader returns nil.

Use `errors.Is` to identify `parquet.ErrInvalidFile`, `ErrUnsupported`, `ErrSchemaMismatch`, `ErrInvalidOption`, `ErrDecryption`, `ErrMissingKey`, `ErrWriterClosed`, and `ErrIncompleteFile`. Errors preserve their diagnostic messages and underlying causes.

If a read, skip, or reset fails, check `errors.Is(err, parquet.ErrResetRequired)` first. When it matches, the failing call also reports the underlying cause. Later calls that the failure blocks return `ErrResetRequired`:

- On a `Reader`, a failed `Read`, `Rows`, `SkipRows`, or `Reset` blocks every read and skip.
- On a `ColumnReader`, a failed `ReadColumn` or `SkipColumnRows` call blocks that column. Other columns keep their cursors and can still be read and skipped.

To recover, call `Reset`, or `SetSchemaFromJSON` on a `Reader`. Either clears every block once it succeeds and restarts every column at row zero.

A reset requested with an already-cancelled context preserves the current position, including rows `Rows` has fetched but not yet yielded. A reset that fails after it starts drops those rows, and reads report `ErrResetRequired` until a reset succeeds. To resume at a known row, track the number of rows successfully consumed and call `SkipRows` with that count after resetting. If the error only indicates cancellation or deadline expiry, retry the operation with a fresh context.

Writers convert each row into column buffers during `Write`. Callers can reuse mutable input immediately.

Typed, CSV, and JSON writers accept a row before attempting an automatic flush. Recovery depends on where the error occurred.

- A `*parquet.RowError` means the writer rejected the row. Correct and retry it, or skip it and continue. The next accepted row takes the rejected row's zero-based position.
- A recoverable automatic-flush error means the writer already accepted the row. Correct the cause and call `Flush(ctx)`. Repeating `Write` would submit the row twice. For example, if the supplied distinct count exceeds the group's non-null value count, correct it with `SetDistinctCount` before retrying the flush.
- If `errors.Is(err, parquet.ErrIncompleteFile)` is true, the writer is unusable. Discard the incomplete output.

Errors from checks before conversion, such as a context already canceled on entry, occur before the writer accepts the row.

`Reader.SkipRows` jumps ahead using the file's own positional metadata: it skips whole row groups by their declared row counts and, when a column offset index is present, seeks straight to the target data page instead of decoding every page along the way. Both are taken on trust, the same way the reader already trusts row group row counts everywhere else, so a corrupted file could in theory point a skip at the wrong row. That is really a broken file rather than a reader bug, and the reader does its best with what the file declares: if an offset index is missing or structurally unusable it quietly falls back to a plain sequential skip, which reads the real page boundaries.

A file whose schema has no columns, such as one PyArrow writes for `pa.table({})`, keeps its rows only in the footer's `num_rows`. `Reader` reads and skips that many empty rows, as Arrow does. The writers produce the same shape from a struct with no fields or a JSON schema with no `Fields`: each row written counts toward `num_rows` and its row group. Such rows take no bytes in the file, so `WithRowGroupSize` splits them by their estimated in-memory size instead.

### Reading a Subset of Columns

To read only some columns, list them in the struct `T` for `Reader[T]` or pass a JSON schema string or CSV metadata slice to `WithSchema`. The reader opens and decodes only the listed columns, and each row comes back as that type:

```go
type studentScores struct {
    Scores map[string]int32 `parquet:"name=scores, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
}

pr, err := parquet.NewReader[studentScores](ctx, fr, size)
if err != nil {
    log.Fatal(err) // names the column that does not match the file
}
rows := make([]studentScores, 100)
n, err := pr.Read(ctx, rows)
if err != nil && !errors.Is(err, io.EOF) {
    log.Fatal(err)
}
rows = rows[:n]
```

Each selected column must exist in the file. Its physical type, fixed byte-array length (for `FIXED_LEN_BYTE_ARRAY`), and repetition type (`REQUIRED`, `OPTIONAL`, or `REPEATED`) at each level of its path must match. Reader initialization names the column when any of these checks fails. A file without row groups has no data to misread, so readers skip these checks for it and read no rows.

Each selected field reads the file column whose path matches the names in its Parquet tags. A tag that omits `name` uses the Go field name. For example, a field named `Value` tagged `name=amount` requires a column named `amount`. With `parquet.WithCaseInsensitive(true)`, a path that differs only in case also matches, as long as the match is unique. A column that fits several fields that way is read by none of them. When several columns fit one field that way, or as LISTs or MAPs whose levels have other names, reader initialization fails and names those columns.

## File Sources

Readers take any `io.ReaderAt` together with the file's size in bytes, and writers take any `io.Writer`. An `*os.File`, a `*bytes.Reader` or `*bytes.Buffer`, and a `mime/multipart.File` work directly, and `OpenFile`, `OpenColumnFile`, `CreateFile`, `CreateCSVFile`, and `CreateJSONFile` open local files for you. The caller owns any handle it passes to a constructor and closes it after closing the reader or writer.

A handle may also implement `parquet.ReaderAtContext`, `parquet.WriterContext`, or `parquet.CloserContext`, and readers and writers then pass their context to it so a remote backend can cancel in-flight requests. Each storage adapter under `source/` provides a `NewReader` that returns an `io.ReaderAt` with a `Size` method, and every adapter except HTTP also provides a `NewWriter` that returns an `io.Writer`. Both implement those interfaces:

- [HTTP](source/README.md#http) (`source/http`, read-only)
- S3 (`source/s3`, AWS SDK v2). `WithReadClient` accepts any client implementing the SDK’s `HeadObject` and `GetObject` methods.
- [Google Cloud Storage](source/README.md#google-cloud-storage) (`source/gcs`)
- Azure Blob Storage (`source/azblob`)
- GoCloud CDK generic blob storage (`source/gocloud`)
- HDFS (`source/hdfs`), with retryable writer close while replication is pending. See the [HDFS adapter documentation](source/README.md#hdfs).
- OpenStack Swift (`source/swift`)

All [storage adapters](source/README.md) support `CloseContext` on readers. S3 configuration lookup uses the constructor context, and canceling a blocked S3 or Azure pipe write ends the upload.

### Swift Stream Limits

Swift readers bound their concurrent range requests. `swiftsource.NewReader(ctx, conn, container, path)` allows 256 at a time; pass `swiftsource.WithStreamLimit(limit)` to choose another positive limit. Size it from the HTTP transport and backend connection limits, leaving headroom for other files and connections, rather than from the number of columns, since coalescing merges neighbouring column chunks into shared range requests.

See [Swift source details](source/README.md#swift) for stream limits, object-version checks, and range-request validation.

## Advanced Features

### CRC Page Checksums

The Parquet format defines an optional CRC32 field in `PageHeader`. The checksum covers the compressed page data, not the page header itself.

Reader validation is controlled with `parquet.WithCRCMode`.

| Scenario | Strict | Auto | Ignore (default) |
| --- | --- | --- | --- |
| CRC absent in header | Fail | Pass | Pass |
| CRC present and valid | Pass | Pass | Pass |
| CRC present and invalid | Fail | Fail | Pass |

Mode behavior:

- `parquet.CRCIgnore` skips validation and preserves backward-compatible behavior.
- `parquet.CRCAuto` validates CRC when present and passes when absent.
- `parquet.CRCStrict` requires CRC on every page and validates it.

Writer CRC computation is controlled with `parquet.WithWriteCRC`.

```go
pw, err := parquet.NewWriter[Student](ctx, fw, parquet.WithWriteCRC(true))
```

CRC is computed for data pages, dictionary pages, and dictionary-encoded data pages.

### Bloom Filters

Write a bloom filter for a column with the `bloomfilter=true` struct tag, optionally sized with `bloomfiltersize` (bytes, rounded up to a power of two). Every row group of that column gets a filter of the configured size. When a schema is built programmatically rather than from struct tags, `parquet.Tag.SetBloomFilter(enabled, numBytes)` configures the same thing and `parquet.Tag.BloomFilterConfig()` reports it back. The same pair sits on `Tag.Key` and `Tag.Value`, covering the key and value columns of a map or list the way the `keybloomfilter` and `valuebloomfilter` tags do.

Reads are per row group. `BloomFilterCheck(ctx, rowGroupIndex, index, value)`, on a `Reader` or `ColumnReader`, probes membership and returns true when the column has no filter, so it answers "might contain" rather than "has a filter". A byte-backed column takes the value as a `string` or a `[]byte`. A value whose width a `FIXED_LEN_BYTE_ARRAY` or `INT96` column cannot hold is an error, whether or not the column has a filter; the width is the file's, which a destination struct declaring another one does not change. `BloomFilterSize(ctx, rowGroupIndex, index)` returns the bitset size in bytes for that row group's filter, or 0 when the column chunk has no filter; it reads the filter header only, never the bitset, which matters because a bitset may be up to 128MB.

Both check the filter header before reading on. A bitset over 128MB, or an algorithm, hash or compression other than the split-block, XXHASH and uncompressed ones the format defines, is an error, as in Arrow and parquet-java. `BloomFilterCheck` also rejects a bitset that runs past the end of the file.

Presence and on-disk size are also readable straight from the footer, without touching the file body: `ColumnMetaData.IsSetBloomFilterOffset` reports presence, and `ColumnMetaData.GetBloomFilterLength`, when the writer sets the optional field, gives the stored length of the Thrift header plus the bitset. Prefer these for whole-file inventories.

Bloom filter state is never reported through the schema, because a filter belongs to a column chunk in one row group rather than to the column. Opening a file therefore reads no bloom filter data at all.

### Encryption

The reader and writer support Apache Parquet modular encryption for encrypted footers (`PARE`) and plaintext footers signed with AES-GCM (`PAR1`). Page headers, data pages, dictionary pages, column metadata, column indexes, offset indexes, and bloom filter headers/bitsets are encrypted and decrypted when encryption metadata and the required keys are available.

When encryption is enabled, this writer supports up to 32,768 leaf columns and 32,768 row groups per file. As soon as an encrypted column chunk reaches 32,768 data pages, the writer closes the row group, even if it is smaller than the configured row group size. An optional dictionary page does not count toward the limit. As the limit approaches, the writer converts fewer rows per batch so even one data page per row will fit. This can produce smaller pages in every column and fewer rows per row group. The writer returns an error if the schema or file exceeds the column or row group limit.

Footer mode and column classification interact as follows:

| Footer mode | Plaintext column | Footer-key column | Column-key column |
| --- | --- | --- | --- |
| Encrypted footer (`PARE`) | Page/index/bloom modules are plaintext. The footer key is required to open the encrypted file metadata, regardless of column classification. | Page/index/bloom modules use the footer key; column metadata stays in the encrypted footer. | Page/index/bloom modules use the column key; column metadata is stored only in encrypted column metadata, so readers without the column key see none. |
| Signed plaintext footer (`PAR1`) | Page/index/bloom modules and column statistics are plaintext; readers without keys can read projected plaintext columns. | Page/index/bloom modules use the footer key; plaintext footer metadata is present but statistics are stripped. | Page/index/bloom modules use the column key; plaintext footer metadata is present but statistics are stripped. |

Writer column classification is selected with `parquet.WithColumnEncrypted(path, opts...)`, where `path` is the leaf's `parquet.ColumnPath`:

- It matches Parquet names, the `name=` value in a struct tag, and never Go field names, the same as `parquet.WithColumnKey`.
- It leaves out the schema root, so `parquet.ColumnPath{"parquet_go_root", "ssn"}` matches only a nested column whose first component is named `parquet_go_root`.

```go
// Omitted path: column is plaintext. Only the footer is encrypted.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
)
```

```go
// Footer-key column; sibling unkeyed columns remain plaintext.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnFooterKey()),
)
```

```go
// Literal column key.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey)),
)
```

```go
// Literal column key plus stored key metadata for downstream KMS readers.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey, []byte("kms://prod/ssn"))),
)
```

```go
// Writer resolves the column key from metadata through its KeyRetriever.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKeyByMetadata([]byte("ssn-key"))),
    parquet.WithKeyRetriever(keyRetriever),
)
```

For callers that build `EncryptionConfig` literally, `ColumnKeys` lists each encrypted column once; an empty or repeated path is a construction error. `parquet.EncryptionColumnKey{Path: p}` is equivalent to `WithColumnEncrypted(p)` and produces `ENCRYPTION_WITH_FOOTER_KEY`. To retrieve by metadata, set non-empty `KeyMetadata` and configure `KeyRetriever`; to use the footer key, leave `Key` and `KeyMetadata` empty or use `ColumnFooterKey()`.

| `ColumnKeys` entry for `p` | How to produce | Resolved behavior |
| --- | --- | --- |
| none | omit `WithColumnEncrypted(p, ...)` | plaintext |
| `{Path: p}` | `WithColumnEncrypted(p)` or `WithColumnEncrypted(p, ColumnFooterKey())` | footer-key, no `KeyMetadata` stored |
| `{Path: p, Key: bytes}` | `WithColumnEncrypted(p, ColumnKey(key))` | column-key, no `KeyMetadata` stored |
| `{Path: p, Key: bytes, KeyMetadata: md}` | `WithColumnEncrypted(p, ColumnKey(key, md))` | column-key plus `KeyMetadata` stored in file |
| `{Path: p, KeyMetadata: md}` plus writer `KeyRetriever` | `WithColumnEncrypted(p, ColumnKeyByMetadata(md))` | retriever called at construction; empty result is an error |
| `{Path: p, KeyMetadata: md}` with no writer `KeyRetriever` | same call without retriever | construction error |

- `ColumnKey` rejects a nil or empty key, so a missing key never falls back to the footer key or the retriever.
- Encryption options copy their byte slices when called, so changing or zeroing a key afterwards reaches no reader or writer.
- `WithEncryption` copies its config the same way. Later options change neither the caller's config nor another writer built from the same option.
- `WithEncryption` replaces everything earlier encryption options set, so pass it before the options that adjust it.

Repeated column options for one path keep the last call, and no conflict detection runs. Applications that compose options dynamically should keep a single owner for each column path.

```go
parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(oldKey))
parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnFooterKey()) // final state
```

Both `Reader[T]` and `ColumnReader` expose `FileCryptoMetaData()` for inspecting the encryption algorithm and footer key metadata. It returns `nil` for a plaintext footer, including when individual columns are encrypted.

Reader key options, including `parquet.WithColumnKey`, supply key bytes directly. The writer API uses the structured `WithColumnEncrypted` to express column treatment — key metadata, the `ColumnKeyByMetadata` retriever path, and explicit `ColumnFooterKey` selection — none of which have a reader-side analogue.

Encrypted footer with one column-key column and the rest plaintext:

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey)),
)
```

Signed plaintext footer with one column-key column and the rest plaintext:

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithPlaintextFooter(true),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey)),
)
```

Encrypted footer with a footer-key column and plaintext siblings:

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}),
)
```

`WithColumnEncrypted(p, ColumnFooterKey())` is the explicit selector that keeps `p` encrypted with the footer key while sibling columns omitted from `ColumnKeys` are plaintext.

Three-way mix in one file:

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey)),
)
```

All columns plaintext with an encrypted footer:

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
)
```

KMS pattern where the writer already has the key:

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey, []byte("ssn-key-id"))),
)
```

Writers pass the constructor context to `KeyRetriever`. Readers pass the context of the operation that needs the key. Forward that context to your key service. Return or wrap `ctx.Err()` on cancellation so callers can use `errors.Is`. Readers cache results by metadata. If the retriever hits its own timeout during an optional column lookup, plaintext columns remain readable and reading the encrypted column returns the cached error. If the operation itself is canceled or times out, a later operation can retry the lookup.

```go
keyRetriever := func(ctx context.Context, keyMetadata []byte) ([]byte, error) {
    return lookupKey(ctx, keyMetadata)
}

pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKeyMetadata([]byte("footer-key-id")),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKeyByMetadata([]byte("ssn-key-id"))),
    parquet.WithKeyRetriever(keyRetriever),
)
```

`WithAADPrefix` sets the file AAD prefix. How a reader treats `parquet.WithAADPrefix` depends on how the file was written:

| File | Reader passes no prefix | Reader passes a prefix |
|------|-------------------------|------------------------|
| Encrypted with `WithSupplyAADPrefix(true)` (prefix not stored) | Fails with "AAD prefix is required" | Used to decrypt; must equal the writer's prefix |
| Encrypted, prefix stored | Stored prefix is used | Must match the stored prefix, or opening fails |
| Encrypted, no prefix | Reads normally | Opening fails |
| Unencrypted | Reads normally | Ignored; add `parquet.WithRequireEncryption(true)` to reject the file at open |

An empty prefix is treated as not supplied.

Encryption algorithms:

- `EncryptionAESGCMV1`: AES-GCM for all modules.
- `EncryptionAESGCMCTRV1`: AES-CTR for page bodies, AES-GCM for metadata modules.

Security guidance:

- Plaintext columns expose values, statistics, indexes, and bloom filters in the clear. Use `ColumnKey(...)` or `ColumnFooterKey()` for sensitive fields.
- Encrypted columns under plaintext-footer mode have `Statistics`, `SizeStatistics`, and `GeospatialStatistics` stripped from the plaintext `ColumnMetaData` and stored only in authenticated `EncryptedColumnMetadata`.
- Under an encrypted footer, a column-key column's `ColumnMetaData` is stored only in `EncryptedColumnMetadata`, as in Arrow and parquet-java. A reader with only the footer key still opens the file and reads the other columns:
  - the column's `MetaData` is nil in the reader's `Footer()`, and in the writer's after closing;
  - reading or inspecting the column fails with `ErrColumnKeyRequired`, or with the error a failing `KeyRetriever` returned while opening.
- Plaintext-footer encrypted columns still expose page counts, encodings, value counts, offsets, compressed sizes, key metadata, and column names through the plaintext footer. Use encrypted footer mode when those metadata are sensitive.
- Each file should use a unique `(AADPrefix, AADFileUnique)` pair. Reusing the same pair with the same key weakens module-swap protection.
- When a plaintext-footer file is read without the footer key, the footer is not authenticated: `parquet.WithAADPrefix` is compared with the stored prefix as a consistency check only, and the file's identity is proven only when an encrypted column is decrypted.
- By default a reader configured with keys or an AAD prefix still reads an unencrypted file, so an encrypted file swapped for a plaintext one goes unnoticed. `parquet.WithRequireEncryption(true)` rejects unencrypted files at open. Because anyone can write a plaintext footer that claims encryption, the option also requires the footer key for plaintext-footer files and fails at open if the footer signature cannot be verified; readers holding only column keys cannot use it on such files.
- `AES_GCM_CTR_V1` does not authenticate page bodies; use `AES_GCM_V1` when page-data tamper detection is required.

Reader behavior is driven by the file's per-column `CryptoMetadata`: nil means plaintext, `ENCRYPTION_WITH_FOOTER_KEY` means footer-key column, and `ENCRYPTION_WITH_COLUMN_KEY` means column-key column. `parquet.WithColumnKey(path, key)` supplies a direct key for the leaf at `path`, matched against the file's Parquet names; `WithCaseInsensitive(true)` accepts case-only differences, but Go struct field names with different spelling are not accepted. `parquet.WithKeyRetriever` resolves keys from stored `key_metadata`. The reader checks these paths against the file's own schema when it opens, so a reader schema that projects columns or names its root differently does not change which column a key belongs to. Like writer column options, reader column-key paths must omit the schema root; a root name in the option value is treated as an ordinary path component. If a writer intentionally stores `ENCRYPTION_WITH_COLUMN_KEY` while using bytes equal to the footer key, downstream readers can decrypt it either with `parquet.WithColumnKey(path, footerKey)` or with a retriever that returns `footerKey` for that column metadata.

Writer metadata-based keys are strict: `ColumnKeyByMetadata(md)` requires the writer's `KeyRetriever` to return a non-empty AES key at construction time. The reader API still treats missing column-key material as a read-time decryption failure because `parquet.WithColumnKey` carries only key bytes, not expected key metadata.

Compatibility: `apache/parquet-testing` includes mixed plaintext/encrypted plaintext-footer fixtures generated through Parquet C++/parquet-mr test paths, and this repository reads them in interop tests. It does not currently include parquet-cpp 1.x mixed writer fixtures, so compatibility with older readers on writer-produced mixed files is based on Parquet spec compliance rather than direct fixture coverage. Files produced by this library should interoperate with spec-compliant readers when the same keys and AAD configuration are used.

Spec references:

- Modular encryption: https://parquet.apache.org/docs/file-format/data-pages/encryption/
- Bloom filter encryption: https://parquet.apache.org/docs/file-format/bloomfilter/

### Non-finite Floating Point JSON Representation

`NaN` and infinite `FLOAT`, `DOUBLE`, and `FLOAT16` values have no JSON number form, so `parquet.ConvertToJSONFriendly` renders them as the quoted strings `"NaN"`, `"Infinity"`, and `"-Infinity"`, in struct fields, list elements, map values, and legacy `REPEATED` columns alike. `JSONWriter` accepts those strings on input, along with `Inf`, `+Inf`, and `-Inf`, case-insensitive. Finite values are unchanged. See [example/json_nan](example/json_nan) for a round trip.

Quoted strings are used rather than the bare `NaN` and `Infinity` literals that Python and DuckDB emit, because those are not valid JSON and Go's `encoding/json` refuses to produce them; a quoted string is ordinary JSON that every parser accepts.

The infinity spelling is `"Infinity"` rather than Go's native `"+Inf"` because the output has to survive being read somewhere else. Both round trip through this library, and `"NaN"` is recovered as a float everywhere, but `"+Inf"` and `"-Inf"` are not consistently accepted across ecosystems. Go, Python, and DuckDB parse them as infinities, while Java's `Double.parseDouble` and Jackson reject them and JavaScript's `Number()` silently returns `NaN`, turning an infinity into a different value with no error; Spark's JSON reader is documented as handling quoted non-numeric tokens inconsistently (SPARK-38060). `"Infinity"` and `"-Infinity"` are recovered correctly by all of them. This differs from Apache Arrow's Go implementation, which emits `"+Inf"`.

`parquet.ConvertToJSONFriendly` reports any value its column cannot render, wrapping `parquet.ErrUnrenderable`, rather than returning a substitute. That covers every case listed under [Reading Values](#reading-values): BSON that does not parse or is empty, bytes a geospatial rendering cannot be produced from, a `UUID`, `FLOAT16`, `INTERVAL` or `INT96` whose width is not the one the format fixes, an integer outside the range its annotation declares, a value that is not bytes where bytes are required, and malformed VARIANT metadata or value bytes. The conversion stops at the first and returns no output, so one such value is reported for the whole batch rather than hidden in it. Direct callers of `parquet.ConvertValue` or `parquet.ConvertVariantValue` still receive the substitute alongside the error if they explicitly want to carry on with it.

For a MAP with a struct key, `parquet.ConvertToJSONFriendly` uses the compact JSON object as the property name. A point with fields `x=1` and `y=2` has the key string `{"x":1,"y":2}`. `parquet-tools cat` uses `parquet.FormatJSONMapKey` to produce the same property names in raw mode. `JSONWriter` decodes that property name using the MAP key schema and preserves literal property names for string keys. It rejects a MAP whose property names write the same key, such as `{"x":1,"y":2}` and `{"y":2,"x":1}`, because a reader would keep only one of the entries. Keys are compared by the Parquet values they write, so `1` and `1.0` match for a DOUBLE key or field, and positive and negative floating-point zero count as the same value anywhere in a key, as do any two NaN values. A MAP inside a key writes its entries in a fixed order, so two such MAPs match however their entries are listed. Numeric MAP keys use JSON number syntax, with `NaN`, `Infinity`, and `-Infinity` also accepted for FLOAT and DOUBLE.

Logical type conversion in `parquet.ConvertToJSONFriendly` follows the column's own schema path, so it covers legacy `REPEATED` columns, which repeat a value in place rather than wrapping it in a three-level `LIST` group. Those columns get the same treatment as `LIST` elements: `DATE`, `TIMESTAMP`, `DECIMAL`, and non-finite floats all render in their JSON form.

### Non-finite Floating Point Statistics

The Parquet specification treats the two kinds of non-finite value differently in `min`/`max` statistics. Infinities are ordinary values under the column's sort order and are stored as bounds like any other. `NaN` has no position in that ordering, so it is excluded: bounds are computed from non-NaN values only, and a column chunk or page whose non-null values are all `NaN` gets no bounds written at all. A page with no bounds also suppresses the `ColumnIndex` for its column chunk, since `min_values` and `max_values` are required there. This applies to `FLOAT`, `DOUBLE`, and `FLOAT16` columns.

### GeoParquet

This library supports Apache Parquet geospatial logical types and configurable JSON output through `parquet.ConvertToJSONFriendly`.

Overview:

- `GEOMETRY` stores planar coordinates with optional CRS.
- `GEOGRAPHY` stores spherical coordinates with optional CRS and edge interpolation algorithm.
- Physical storage is WKB in `BYTE_ARRAY` fields.
- CRS defaults to `OGC:CRS84` when not provided.
- GEOGRAPHY algorithms include `SPHERICAL`, `VINCENTY`, `THOMAS`, `ANDOYER`, and `KARNEY`.

Z and M ordinates: the readers take the dimension the type code declares, rather than assuming 2D.

| Value | GeoJSON and hybrid | Bounding box and size walk |
| --- | --- | --- |
| 2D | coordinates | measured |
| Z | coordinates with elevation, `[1, 2, 99]` | measured |
| M, ZM | `wkb_hex` substitute | measured |

RFC 7946 gives a position a third element for elevation and no place for a measure, so a Z geometry has a faithful GeoJSON form and M and ZM do not; rendering them as a position would drop the measure and read as an ordinary point. They are still measured, since the `GeospatialStatistics` bounding box is x and y at every dimension, and a `GeometryCollection` holding a Z or M member is read like any other. One dimension covers a geometry and every part of it, so a `Multi*` or `GeometryCollection` whose member declares another is refused by every reader here, as it already was by the write path. The GeoJSON write path takes the third ordinate back, so a Z geometry rendered as GeoJSON writes back with its elevation, though not always as the same bytes: coordinates are rounded to `CoordPrecision` (6 decimal places by default), and the encoder always writes little-endian WKB; a position of any other length, or one that disagrees with the rest of its geometry, is reported. One Z value keeps the `wkb_hex` substitute all the same: one carrying no position at all, such as an empty `LINESTRING Z`, whose GeoJSON is indistinguishable from an empty 2D geometry and would write back as one. Two malformed shapes stay refused by the header check: a byte order byte other than 0 or 1, and a dimension above ZM, which is what an EWKB flag word such as PostGIS's `0x20000001` sets. The hex, base64 and raw modes carry any bytes and are unaffected.

Geometry types with no reader here: the standardized WKB/SQL-MM type-code space extends through `Triangle` (17), and this library reads the seven basic geometries, `Point` through `GeometryCollection`. A value carrying another recognized code, such as `CircularString`, `PolyhedralSurface` or `TIN`, renders as the `wkb_hex` substitute and contributes no bounding box, while its declared type is retained, so a column chunk holding one still reports it in `geospatial_types`. Such a code is valid, but `geospatial_types` is borrowed from GeoParquet's `geometry_types`, which covers only the seven basic geometries, so a reader may have no branch for it. The write path preserves these bytes unchanged, including when the unsupported type occurs inside nested `GeometryCollection` members. It validates structure up to the unsupported body, then skips the remaining body and trailing-byte checks because their boundaries cannot be measured, so these geometries still round trip through the hex and base64 modes.

Mixed byte orders: each member of a `MultiPoint`, `MultiLineString` or `MultiPolygon` carries its own byte order byte, and the reader honours it, so a legal value mixing the two renders as GeoJSON and contributes to the bounding box.

Member headers: one structure walk measures a value for every reader here, so a member's own header is checked wherever a `GeometryCollection` is rendered as GeoJSON or added to a bounding box. A member whose type does not belong in its container, such as a `LineString` inside a `MultiPoint`, is refused, as is a member carrying a byte order byte other than 0 or 1. Only malformed values reach this: the format requires a `MultiPoint` to hold Points.

Nesting depth: every walk over a `GeometryCollection` recurses once per level, and a level costs nine bytes, so a crafted value could ask for as many stack frames as its length allows. All four walks — the GeoJSON rendering, the bounding box, the structure measure the write path validates with, and the GeoJSON-to-WKB encoder — refuse a value nesting collections more than 32 deep. Data does not nest anywhere near that far.

Empty and non-finite points in GeoJSON:

- `POINT EMPTY`, which WKB spells with NaN ordinates, renders as `{"type":"Point","coordinates":[]}`, as GEOS does, and writes back as `POINT EMPTY`.
- Any other NaN or infinite ordinate has no GeoJSON form, since a JSON number cannot be either, and nor does an empty point inside a `MultiPoint`. Like an M geometry, such a value is reported with `parquet.ErrUnrenderable`: `parquet.ConvertValue` returns the `wkb_hex` substitute with the error, and `parquet.ConvertToJSONFriendly` returns the error alone.

`parquet.BoundingBoxCalculator` follows the same rules as the statistics below:

- `GetBounds` reports no bounds once a value has been added whose coordinates could not be read, and `BoundsUnknown` tells that apart from having been given nothing to measure.
- A NaN ordinate is skipped on its own axis, and `GetBounds` reports no bounds until X and Y each have one.
- `Merge` adds another calculator's bounds one axis at a time, so the bounds of several batches merged equal those of all their values; the writer merges its pages' bounds this way.

Column chunk statistics: the writer reads each value's WKB to build the `GeospatialStatistics` bounding box and geometry type list, on dictionary-encoded and plain pages alike, so a column's statistics do not depend on its encoding. A value the reader cannot read leaves both halves incomplete, and an incomplete statistic is worse than none: a bounding box smaller than the data makes a reader pushing a spatial filter down to it skip rows that match, and a short type list tells a reader the chunk holds only the types it could read.

What each unreadable value costs the chunk:

| Value | Bounding box | Type list |
| --- | --- | --- |
| A truncated body whose header reads, such as a short point | withheld | kept, from its header |
| Bytes with no readable WKB header | withheld | withheld |
| An empty value | withheld | withheld |
| A value that is not bytes at all | withheld | withheld |
| A null, or a page holding no geometries | unaffected | unaffected |

The type list is written in ascending order, so it is identical on every run.

The bounding box leaves out:

- NaN ordinates, one axis at a time as the spec requires, so `POINT EMPTY` adds nothing. A chunk with no X or no Y ordinate has no box.
- `GEOGRAPHY` columns entirely. Their edges are not straight lines, so a box over the vertices can be smaller than the data, and their chunks carry the type list alone. Arrow C++ and parquet-java write no `GeospatialStatistics` for `GEOGRAPHY` at all.

An empty value is not an absent one: parquet spells absence with a null, which is skipped, while WKB has no zero-byte form, so an empty value is one the column holds that neither half can read.

JSON output modes:

| Mode | Output |
| --- | --- |
| Hex | WKB data as hexadecimal strings |
| Base64 | WKB data as base64 strings |
| GeoJSON | RFC 7946 compliant GeoJSON output |
| Hybrid | GeoJSON plus raw WKB |

Defaults are GeoJSON for `GEOGRAPHY` and hex for `GEOMETRY`.

Use `JSONWriter.Write` to write decoded values after marshaling them as JSON.

```go
cfg := parquet.NewGeospatialConfig(
    parquet.WithGeographyJSONMode(parquet.GeospatialModeGeoJSON),
    parquet.WithGeometryJSONMode(parquet.GeospatialModeHex),
    parquet.WithGeospatialHybridRawBase64(true),
    parquet.WithGeospatialGeoJSONAsFeature(false),
    parquet.WithGeospatialCoordinatePrecision(6),
    parquet.WithGeospatialReprojector(func(crs string, gj map[string]any) (map[string]any, bool) {
        return nil, false
    }),
)

result, err := parquet.ConvertGeographyLogicalValue(wkbBytes, geogType, cfg)
if err != nil {
    return err
}
```

The built-in converter reads and writes the seven basic geometries — `Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString`, `MultiPolygon` and `GeometryCollection`, the last nesting up to 32 levels deep — in 2D and with a Z ordinate. A geometry carrying an M ordinate, or a type outside those seven, is not converted: it falls back to raw WKB, with CRS or algorithm metadata where applicable, as does any value whose WKB does not parse. The hex and base64 modes never parse at all, so they carry every one of those untouched. See [Geospatial Values](#geospatial-values) for the write side.

### Concurrency

Use `WithNP(n)` to set the number of parallel goroutines. The default is 4.

`WithNP` controls parallel work performed inside a single operation. It does not make concurrent method calls on one reader or writer safe. Callers must serialize all operations on each `Reader`, `ColumnReader`, `Writer`, `CSVWriter`, or `JSONWriter` instance. In particular, writes must not overlap other writes, flushes, or finalization, and reads must not overlap other reads, skips, inspection operations, resets, or closing.

Separate reader or writer instances do not share mutable library state and may be used concurrently. `io.ReaderAt` is stateless and its implementations must allow concurrent calls, so several readers can share one, such as an `*os.File` or an adapter's reader. To read the same file concurrently, construct a separate `Reader` for each goroutine over the same `io.ReaderAt`:

```go
reader1, err := parquet.NewReader[Row](ctx, r, size)
if err != nil {
    return err
}
reader2, err := parquet.NewReader[Row](ctx, r, size)
if err != nil {
    _ = reader1.Close()
    return err
}

// reader1 and reader2 may now be used by separate goroutines.
```

Schema replacement uses context values from the latest reader operation and detaches its cancellation. Constructors honor their supplied context throughout schema initialization.

Each `Reader` has its own logical position; reads through one do not advance the other. `Close` releases the reader's buffers and closes a file only if `OpenFile` or `OpenColumnFile` opened it. A `SetSchemaFromJSON` call that fails keeps the reader's previous schema and buffers.

```go
func NewReader[T any](ctx context.Context, r io.ReaderAt, size int64, opts ...ReaderOption) (*Reader[T], error)
func NewColumnReader(ctx context.Context, r io.ReaderAt, size int64, opts ...ReaderOption) (*ColumnReader, error)
func OpenFile[T any](ctx context.Context, path string, opts ...ReaderOption) (*Reader[T], error)
func OpenColumnFile(ctx context.Context, path string, opts ...ReaderOption) (*ColumnReader, error)
func NewWriter[T any](ctx context.Context, w io.Writer, opts ...WriterOption) (*Writer[T], error)
func NewJSONWriter(ctx context.Context, jsonSchema string, w io.Writer, opts ...WriterOption) (*JSONWriter, error)
func NewCSVWriter(ctx context.Context, md []string, w io.Writer, opts ...WriterOption) (*CSVWriter, error)
func CreateFile[T any](ctx context.Context, path string, opts ...WriterOption) (*Writer[T], error)
func CreateJSONFile(ctx context.Context, path, jsonSchema string, opts ...WriterOption) (*JSONWriter, error)
func CreateCSVFile(ctx context.Context, path string, md []string, opts ...WriterOption) (*CSVWriter, error)
```

### Cancellation

Constructors, row and column reads, page and index inspection, Bloom filter queries, skips, resets, writes, and flushes take a `context.Context` first. A read, skip, write, or flush checks it before it starts (`Reader.Rows` checks it before every row) and passes it to handles that implement `parquet.ReaderAtContext`, `parquet.WriterContext`, or `parquet.CloserContext`, so those handles can cancel in-flight I/O; other handles run each call to completion. Readers and writers keep `Close()` for `io.Closer` compatibility. It calls `CloseContext(context.Background())`. Use `CloseContext(ctx)` to supply your own context. Finalization and cleanup still release resources and produce a valid footer after cancellation, then report the cancellation error.

> **Note:** `CloseContext` and `Reset` always detach cancellation from the underlying close operations. This ensures resources are released and the file is never left in a corrupt or partially-written state, but it also means an application-level timeout or deadline that expires during cleanup will not abort it. If your backend I/O can hang indefinitely on close, consider adding a separate transport-level timeout on the handle rather than relying on the context given to these methods.

## Examples

Examples live in their own module, `example/`, which requires the latest released root and adapter modules. Run `make example` to build them all against the current checkout, or build one from the `example/` directory with the `example` build tag:

```bash
cd example
go build -tags example ./local_flat
go build -tags example ./all_types
```

| Example | Description |
| --- | --- |
| [local_flat](example/local_flat) | Write/read flat parquet file |
| [local_nested](example/local_nested) | Write/read nested structures |
| [read_without_schema_predefined](example/read_without_schema_predefined) | Read without predefined schema |
| [json_schema](example/json_schema) | Define schema with JSON |
| [json_write](example/json_write) | Convert JSON to Parquet |
| [convert_to_json](example/convert_to_json) | Convert Parquet to JSON |
| [json_nan](example/json_nan) | Round trip NaN and infinite values through JSON and inspect their bounds |
| [csv_write](example/csv_write) | CSV writer |
| [csv_to_parquet](example/csv_to_parquet) | CSV file to Parquet |
| [column_read](example/column_read) | Read raw column data |
| [compression_level](example/compression_level) | Per-column codecs and compression levels |
| [type](example/type) | Type examples |
| [type_alias](example/type_alias) | Type alias examples |
| [named_types](example/named_types) | Every column type written, read and rendered through types defined from built-ins |
| [byte_representation](example/byte_representation) | `string` versus `[]byte` on byte-backed columns |
| [new_logical](example/new_logical) | New logical types including FLOAT16 and INTEGER |
| [unknown_type](example/unknown_type) | UNKNOWN logical type (always-null columns) |
| [geospatial](example/geospatial) | GEOMETRY and GEOGRAPHY examples |
| [bloom_filter](example/bloom_filter) | Bloom filter |
| [encrypt_write](example/encrypt_write) | Write and read back encrypted Parquet files |
| [encrypt_read](example/encrypt_read) | Read encrypted Parquet file |
| [encrypt_read_aad](example/encrypt_read_aad) | Read encrypted Parquet file with external AAD prefix |
| [encrypt_read_no_key](example/encrypt_read_no_key) | Read the plaintext columns of an encrypted file without keys |
| [encrypt_read_plaintext_footer](example/encrypt_read_plaintext_footer) | Read encrypted Parquet file with plaintext footer |
| [encrypt_read_uniform](example/encrypt_read_uniform) | Read uniformly encrypted Parquet file |
| [datapagev2](example/datapagev2) | Data Page V2 |
| [date](example/date) | Date type |
| [all_types](example/all_types) | Comprehensive type support |
| [variant-fine-control](example/variant-fine-control) | VARIANT type fine control |
| [dot_in_name](example/dot_in_name) | Dot in field name |
| [keyvalue_metadata](example/keyvalue_metadata) | Key-value metadata |
| [writer](example/writer) | `Writer[T]` over an `io.Writer` |
| [buffer](example/buffer) | In-memory buffer round trip |
| [s3](example/s3) | S3 round trip |
| [gcs](example/gcs) | Google Cloud Storage round trip |
| [azblob](example/azblob) | Azure Blob Storage round trip |
| [gocloud](example/gocloud) | Go CDK blob bucket round trip |
| [hdfs](example/hdfs) | Write to and read from HDFS |
| [swift](example/swift) | Write to and read from OpenStack Swift |
| [http_reader](example/http_reader) | Read over HTTP |
| [http_multipart](example/http_multipart) | Read from a multipart HTTP upload |

## Local Development

Run `make work` to generate a local, gitignored `go.work` that connects the root module, storage adapters, and examples. Targets such as `make all` and `make test` do this automatically. Run `make example` to build examples against the current checkout, including unreleased API changes. Run `make standalone-test` to test the library and storage adapters with `GOWORK=off` against the versions in their respective `go.mod` files.

Tests read their data files from `build/testdata`. `make test` and `make all` download them first. On a fresh checkout, run `make testdata` once before running `go test` directly.

The direct large-string size regression is opt-in because it allocates a 2 GiB string. On a 64-bit system with at least 3 GiB of available memory, run `PARQUET_GO_TEST_LARGE_ALLOC=1 go test ./internal/common -run '^TestStringFuncTable_MinMaxSizeLargeValue$' -count=1`. The test skips during ordinary runs and when `-short` is set.

### Generating GitHub Pages

`make pages` generates the project's GitHub Pages content locally to `build/pages/`; it currently runs the single `make pages-coverage` target.

`make pages-coverage` collects coverage data and generates the chart. It checks out each day's latest commit, runs that commit's `make testdata` and `go test`, and appends results to `build/coverage.csv` (sorted chronologically). Days with no commits carry forward the previous day's coverage, and days before the first commit with non-zero coverage are skipped. It also writes the per-package HTML coverage report to `build/pages/coverage.html` and the README coverage badge to `build/pages/coverage.svg`.

```bash
make pages-coverage                                                     # last 7 completed UTC days (default)
make pages-coverage COLLECT_ARGS="--start 2021-05-01"                   # full history from a date
make pages-coverage COLLECT_ARGS="--start 2024-01-01 --end 2024-06-01"  # explicit range
```

The HTML chart needs no third-party modules. The companion PNG additionally requires Python's `matplotlib`, which is **not** installed automatically; without it that one file is skipped with a warning and the rest of the run still succeeds. Install it with whichever tool fits your environment:

```bash
# apt (Debian/Ubuntu)
sudo apt install python3-matplotlib

# Homebrew (macOS)
brew install python3 && pip3 install matplotlib

# virtualenv, any platform
python3 -m venv .venv && .venv/bin/pip install matplotlib && export PYTHON=$PWD/.venv/bin/python
```

The `github-pages` workflow runs the same target weekly and publishes the result to <https://parquet-tools.github.io/parquet/>. It seeds `build/coverage.csv` from the previously published copy so history accumulates across runs rather than living in the repository, falling back to [`coverage.csv` in the wiki](https://raw.githubusercontent.com/wiki/parquet-tools/parquet/coverage.csv) when nothing has been published yet. That wiki copy holds the history collected before the first deploy; once Pages has a copy it always wins, leaving the wiki file as a static backup.

## Documentation

- [source/README.md](source/README.md): file source implementations.

## Contributing

Contributions are welcome. Please submit issues or pull requests.

## Acknowledgements

This project began as [xitongsys/parquet-go](https://github.com/xitongsys/parquet-go) and its storage adapters, [xitongsys/parquet-go-source](https://github.com/xitongsys/parquet-go-source), both created by Xitong Zhang. It continued from August 2024 as the [hangxie/parquet-go](https://github.com/hangxie/parquet-go) fork, which merged the adapters in during 2025, before moving here. Thanks to Xitong Zhang and everyone who contributed to those projects.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
