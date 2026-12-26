package reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/encoding"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/writer"
)

func tinyRunParquet(t *testing.T, count int32) []byte {
	t.Helper()
	run := append(encoding.WriteUnsignedVarInt(uint64(count)<<1), byte(1))
	body := append([]byte{byte(len(run)), 0, 0, 0}, run...)
	header := &format.PageHeader{Type: format.PageType_DATA_PAGE, CompressedPageSize: int32(len(body)), UncompressedPageSize: int32(len(body)), DataPageHeader: &format.DataPageHeader{NumValues: count, Encoding: format.Encoding_RLE}}
	mem := thrift.NewTMemoryBuffer()
	require.NoError(t, header.Write(context.Background(), thrift.NewTCompactProtocolConf(mem, nil)))
	page := append(bytes.Clone(mem.Bytes()), body...)
	footer := &format.FileMetaData{Version: 1, NumRows: int64(count), Schema: []*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(1)), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
		{Name: "value", Type: common.ToPtr(format.Type_BOOLEAN), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
	}, RowGroups: []*format.RowGroup{{NumRows: int64(count), TotalByteSize: int64(len(page)), Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
		Type: format.Type_BOOLEAN, Encodings: []format.Encoding{format.Encoding_RLE}, PathInSchema: []string{"value"}, Codec: format.CompressionCodec_UNCOMPRESSED, NumValues: int64(count), DataPageOffset: 4, TotalCompressedSize: int64(len(page)), TotalUncompressedSize: int64(len(page)),
	}}}}}}
	footerMem := thrift.NewTMemoryBuffer()
	require.NoError(t, footer.Write(context.Background(), thrift.NewTCompactProtocolConf(footerMem, nil)))
	data := append([]byte("PAR1"), page...)
	data = append(data, footerMem.Bytes()...)
	data = binary.LittleEndian.AppendUint32(data, uint32(footerMem.Len()))
	return append(data, []byte("PAR1")...)
}

func TestColumnBufferHugeRunResumesAndSkips(t *testing.T) {
	type row struct {
		Value bool `parquet:"name=value, type=BOOLEAN"`
	}
	for _, count := range []int32{1<<20 - 1, 1<<20 + 1, 1<<31 - 1} {
		for _, column := range []bool{false, true} {
			t.Run(fmt.Sprintf("count=%d/column=%t", count, column), func(t *testing.T) {
				file := bytes.NewReader(tinyRunParquet(t, count))
				var pr *ParquetReader
				var err error
				if column {
					pr, err = NewParquetColumnReader(context.Background(), file, file.Size(), WithNP(1))
				} else {
					pr, err = NewParquetReader(context.Background(), file, file.Size(), new(row), WithNP(1))
				}
				require.NoError(t, err)
				defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
				readOne := func() {
					if column {
						values, _, _, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), 1)
						require.NoError(t, err)
						require.Equal(t, []any{true}, values)
					} else {
						rows := make([]row, 1)
						require.NoError(t, pr.Read(context.Background(), &rows))
						require.Equal(t, []row{{Value: true}}, rows)
					}
				}
				readOne()
				require.NoError(t, pr.SkipRows(context.Background(), int64(count)-3))
				readOne()
				readOne()
				values, _, _, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), 1)
				require.NoError(t, err)
				require.Empty(t, values)
				for _, cb := range pr.ColumnBuffers {
					require.Nil(t, cb.pendingPage)
					require.LessOrEqual(t, len(cb.DataTable.Values), layout.PageBatchSize)
				}
			})
		}
	}
}

func TestColumnBufferBatchesPreserveRepeatedRows(t *testing.T) {
	type row struct {
		Values []int64 `parquet:"name=values, type=INT64, repetitiontype=REPEATED, encoding=PLAIN"`
		Name   *string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	}
	for _, version := range []int32{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			rows := make([]row, 19)
			for i := range rows {
				rows[i].Values = make([]int64, 1300+i)
				for j := range rows[i].Values {
					rows[i].Values[j] = int64(i*10000 + j)
				}
				if i%3 != 0 {
					rows[i].Name = common.ToPtr(fmt.Sprint(i))
				}
			}
			var data bytes.Buffer
			pw, err := writer.NewParquetWriter(context.Background(), &data, new(row), writer.WithNP(1), writer.WithPageSize(1<<20), writer.WithDataPageVersion(version))
			require.NoError(t, err)
			for _, r := range rows {
				require.NoError(t, pw.Write(context.Background(), r))
			}
			require.NoError(t, pw.WriteStop(context.Background()))
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(data.Bytes()), int64(len(data.Bytes())), new(row), WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
			for i := 0; i < len(rows); i++ {
				if i%3 == 1 {
					require.NoError(t, pr.SkipRows(context.Background(), 1))
					continue
				}
				got := make([]row, 1)
				require.NoError(t, pr.Read(context.Background(), &got))
				require.Equal(t, rows[i:i+1], got)
			}
		})
	}
}

func TestColumnBufferSkipDropsRepeatedRowContinuation(t *testing.T) {
	type row struct {
		Values []int64 `parquet:"name=values, type=INT64, repetitiontype=REPEATED"`
	}
	var data bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &data, new(row), writer.WithNP(1), writer.WithPageSize(1<<20))
	require.NoError(t, err)
	for i := int64(0); i < 4; i++ {
		values := make([]int64, 1301)
		for j := range values {
			values[j] = i
		}
		require.NoError(t, pw.Write(context.Background(), row{Values: values}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	pr, err := NewParquetColumnReader(context.Background(), bytes.NewReader(data.Bytes()), int64(len(data.Bytes())), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
	values, _, _, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), 1)
	require.NoError(t, err)
	require.Len(t, values, 1301)
	require.NoError(t, pr.SkipColumnRows(context.Background(), leafAt(pr.SchemaHandler, 0), 1))
	values, _, _, err = pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), 1)
	require.NoError(t, err)
	require.Len(t, values, 1301)
	for _, v := range values {
		require.Equal(t, int64(2), v)
	}
}

func TestColumnBufferCancellationBetweenBatches(t *testing.T) {
	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprint(skip), func(t *testing.T) {
			pr, err := NewParquetColumnReader(context.Background(), bytes.NewReader(tinyRunParquet(t, 4096)), int64(len(tinyRunParquet(t, 4096))), WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
			_, _, _, err = pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), 1)
			require.NoError(t, err)
			for _, cb := range pr.ColumnBuffers {
				require.NotNil(t, cb.pendingPage)
				before := cb.ChunkReadValues
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				cb.PageReadOptions.Context = ctx
				if skip {
					_, err = cb.ReadPageForSkip()
				} else {
					err = cb.ReadPage()
				}
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, before, cb.ChunkReadValues)
			}
			values, _, _, err := pr.ReadColumn(context.Background(), leafAt(pr.SchemaHandler, 0), 1)
			require.NoError(t, err)
			require.Equal(t, []any{true}, values)
		})
	}
}

func v1LevelParquet(t *testing.T, repetition format.FieldRepetitionType, numRows, numValues int32, repEnc, defEnc format.Encoding, body []byte) []byte {
	t.Helper()
	header := &format.PageHeader{
		Type:                 format.PageType_DATA_PAGE,
		CompressedPageSize:   int32(len(body)),
		UncompressedPageSize: int32(len(body)),
		DataPageHeader: &format.DataPageHeader{
			NumValues:               numValues,
			Encoding:                format.Encoding_PLAIN,
			RepetitionLevelEncoding: repEnc,
			DefinitionLevelEncoding: defEnc,
		},
	}
	mem := thrift.NewTMemoryBuffer()
	require.NoError(t, header.Write(context.Background(), thrift.NewTCompactProtocolConf(mem, nil)))
	page := append(bytes.Clone(mem.Bytes()), body...)
	footer := &format.FileMetaData{
		Version: 1,
		NumRows: int64(numRows),
		Schema: []*format.SchemaElement{
			{Name: "root", NumChildren: common.ToPtr(int32(1)), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
			{Name: "value", Type: common.ToPtr(format.Type_INT32), RepetitionType: common.ToPtr(repetition)},
		},
		RowGroups: []*format.RowGroup{{
			NumRows:       int64(numRows),
			TotalByteSize: int64(len(page)),
			Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{
				Type:                  format.Type_INT32,
				Encodings:             []format.Encoding{format.Encoding_PLAIN, repEnc, defEnc},
				PathInSchema:          []string{"value"},
				Codec:                 format.CompressionCodec_UNCOMPRESSED,
				NumValues:             int64(numValues),
				DataPageOffset:        4,
				TotalCompressedSize:   int64(len(page)),
				TotalUncompressedSize: int64(len(page)),
			}}},
		}},
	}
	footerMem := thrift.NewTMemoryBuffer()
	require.NoError(t, footer.Write(context.Background(), thrift.NewTCompactProtocolConf(footerMem, nil)))
	data := append([]byte("PAR1"), page...)
	data = append(data, footerMem.Bytes()...)
	data = binary.LittleEndian.AppendUint32(data, uint32(footerMem.Len()))
	return append(data, []byte("PAR1")...)
}

func TestReadV1BitPackedLevels(t *testing.T) {
	ctx := context.Background()

	t.Run("optional_bit_packed", func(t *testing.T) {
		type row struct {
			Value *int32 `parquet:"name=value, type=INT32, repetitiontype=OPTIONAL"`
		}
		// Definition levels [1, 0, 1, 1, 0] packed MSB-first: 0b10110000 = 0xB0.
		vals, err := encoding.WritePlainINT32([]any{int32(10), int32(20), int32(30)})
		require.NoError(t, err)
		data := v1LevelParquet(t, format.FieldRepetitionType_OPTIONAL, 5, 5, format.Encoding_RLE, format.Encoding_BIT_PACKED, append([]byte{0xB0}, vals...))

		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(row), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()

		got := make([]row, 5)
		require.NoError(t, pr.Read(ctx, &got))
		require.Equal(t, []row{
			{Value: common.ToPtr(int32(10))},
			{Value: nil},
			{Value: common.ToPtr(int32(20))},
			{Value: common.ToPtr(int32(30))},
			{Value: nil},
		}, got)

		require.NoError(t, pr.Reset(ctx))
		require.NoError(t, pr.SkipRows(ctx, 2))
		rest := make([]row, 3)
		require.NoError(t, pr.Read(ctx, &rest))
		require.Equal(t, []row{
			{Value: common.ToPtr(int32(20))},
			{Value: common.ToPtr(int32(30))},
			{Value: nil},
		}, rest)
	})

	t.Run("repeated_bit_packed", func(t *testing.T) {
		type row struct {
			Value []int32 `parquet:"name=value, type=INT32, repetitiontype=REPEATED"`
		}
		// Rows: [1, 2], [], [3] => rep=[0, 1, 0, 0] (0x40), def=[1, 1, 0, 1] (0xD0).
		vals, err := encoding.WritePlainINT32([]any{int32(1), int32(2), int32(3)})
		require.NoError(t, err)
		body := append([]byte{0x40, 0xD0}, vals...)
		data := v1LevelParquet(t, format.FieldRepetitionType_REPEATED, 3, 4, format.Encoding_BIT_PACKED, format.Encoding_BIT_PACKED, body)

		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(row), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()

		got := make([]row, 3)
		require.NoError(t, pr.Read(ctx, &got))
		require.Len(t, got, 3)
		require.Equal(t, []int32{1, 2}, got[0].Value)
		require.Empty(t, got[1].Value)
		require.Equal(t, []int32{3}, got[2].Value)

		require.NoError(t, pr.Reset(ctx))
		require.NoError(t, pr.SkipRows(ctx, 1))
		rest := make([]row, 2)
		require.NoError(t, pr.Read(ctx, &rest))
		require.Len(t, rest, 2)
		require.Empty(t, rest[0].Value)
		require.Equal(t, []int32{3}, rest[1].Value)
	})

	t.Run("unsupported_level_encoding", func(t *testing.T) {
		type row struct {
			Value *int32 `parquet:"name=value, type=INT32, repetitiontype=OPTIONAL"`
		}
		data := v1LevelParquet(t, format.FieldRepetitionType_OPTIONAL, 1, 1, format.Encoding_RLE, format.Encoding_PLAIN, []byte{0x01, 0x00, 0x00, 0x00})
		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(row), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()

		got := make([]row, 1)
		require.ErrorContains(t, pr.Read(ctx, &got), "unsupported level encoding: PLAIN")
	})
}
