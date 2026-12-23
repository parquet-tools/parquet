package writer

import (
	"context"
	"encoding/binary"
	"math"
	"math/bits"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/reader"
)

func TestDictionaryEncodingBitWidthAndFallback(t *testing.T) {
	type Entry struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	}

	t.Run("uses_completed_dictionary_width", func(t *testing.T) {
		pw, buf, err := createTestParquetWriter(
			new(Entry),
			WithNP(4),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		values := []string{"alpha", "beta", "gamma", "delta", "epsilon", "alpha"}
		for _, value := range values {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		column := pw.Footer.RowGroups[0].Columns[0]
		header, headerLen := rawPageHeaderAt(t, buf.Bytes(), column.MetaData.DataPageOffset)
		require.Equal(t, format.Encoding_RLE_DICTIONARY, header.DataPageHeader.Encoding)
		bodyOffset := column.MetaData.DataPageOffset + int64(headerLen)
		require.Equal(t, byte(bits.Len(uint(5-1))), buf.Bytes()[bodyOffset])
	})

	t.Run("falls_back_to_plain", func(t *testing.T) {
		pw, buf, err := createTestParquetWriter(
			new(Entry),
			WithNP(4),
			WithPageSize(5),
			WithMaxDictionarySize(10),
			WithDataPageVersion(2),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		values := []string{"alpha", "bravo", "charlie", "delta"}
		for _, value := range values {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		column := pw.Footer.RowGroups[0].Columns[0]
		require.Contains(t, column.MetaData.Encodings, format.Encoding_RLE_DICTIONARY)
		require.Contains(t, column.MetaData.Encodings, format.Encoding_PLAIN)

		dictHeader, _ := rawPageHeaderAt(t, buf.Bytes(), *column.MetaData.DictionaryPageOffset)
		require.Equal(t, int32(1), dictHeader.DictionaryPageHeader.NumValues)

		offset := column.MetaData.DataPageOffset
		chunkEnd := *column.MetaData.DictionaryPageOffset + column.MetaData.TotalCompressedSize
		for offset < chunkEnd {
			header, headerLen := rawPageHeaderAt(t, buf.Bytes(), offset)
			require.Equal(t, format.PageType_DATA_PAGE_V2, header.Type)
			offset += int64(headerLen) + int64(header.CompressedPageSize)
		}

		pr, _, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

		got := make([]Entry, len(values))
		require.NoError(t, pr.Read(context.Background(), &got))
		for i := range values {
			require.Equal(t, values[i], got[i].Value)
		}
	})
}

func TestDictionaryDistinctCountStatistics(t *testing.T) {
	type Entry struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	}
	type PlainEntry struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	type OmitStatsEntry struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY, omitstats=true"`
	}

	t.Run("dictionary_chunk_reports_exact_ndv", func(t *testing.T) {
		pw, buf, err := createTestParquetWriter(
			new(Entry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		values := []string{"alpha", "beta", "gamma", "alpha", "beta", "alpha"}
		for _, value := range values {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		pr, _, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

		stats := pr.Footer.RowGroups[0].Columns[0].MetaData.Statistics
		require.NotNil(t, stats.DistinctCount)
		require.Equal(t, int64(3), *stats.DistinctCount)
	})

	t.Run("nulls_are_not_distinct_values", func(t *testing.T) {
		type OptionalEntry struct {
			Value *string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY, repetitiontype=OPTIONAL"`
		}
		pw, _, err := createTestParquetWriter(
			new(OptionalEntry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		alpha, beta := "alpha", "beta"
		for _, value := range []*string{&alpha, nil, &beta, nil, &alpha} {
			require.NoError(t, pw.Write(context.Background(), OptionalEntry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		stats := pw.Footer.RowGroups[0].Columns[0].MetaData.Statistics
		require.NotNil(t, stats.DistinctCount)
		require.Equal(t, int64(2), *stats.DistinctCount)
		require.Equal(t, int64(2), stats.GetNullCount())
	})

	t.Run("plain_fallback_omits_distinct_count", func(t *testing.T) {
		pw, _, err := createTestParquetWriter(
			new(Entry),
			WithNP(1),
			WithPageSize(5),
			WithMaxDictionarySize(10),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		for _, value := range []string{"alpha", "bravo", "charlie", "delta"} {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		column := pw.Footer.RowGroups[0].Columns[0]
		require.Contains(t, column.MetaData.Encodings, format.Encoding_PLAIN)
		require.Nil(t, column.MetaData.Statistics.DistinctCount)
	})

	t.Run("plain_column_omits_distinct_count", func(t *testing.T) {
		pw, _, err := createTestParquetWriter(
			new(PlainEntry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		for _, value := range []string{"alpha", "beta", "alpha"} {
			require.NoError(t, pw.Write(context.Background(), PlainEntry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		require.Nil(t, pw.Footer.RowGroups[0].Columns[0].MetaData.Statistics.DistinctCount)
	})

	t.Run("omitstats_omits_distinct_count", func(t *testing.T) {
		pw, _, err := createTestParquetWriter(
			new(OmitStatsEntry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		for _, value := range []string{"alpha", "beta", "alpha"} {
			require.NoError(t, pw.Write(context.Background(), OmitStatsEntry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		// omitstats leaves the whole statistic off, distinct count included, and the size
		// statistics with it.
		require.Nil(t, pw.Footer.RowGroups[0].Columns[0].MetaData.Statistics)
		require.Nil(t, pw.Footer.RowGroups[0].Columns[0].MetaData.SizeStatistics)
		require.Nil(t, pw.Footer.RowGroups[0].Columns[0].ColumnIndexOffset)
	})
}

func TestDictionaryDistinctCountFloatNaN(t *testing.T) {
	type Entry struct {
		Value float64 `parquet:"name=value, type=DOUBLE, encoding=RLE_DICTIONARY"`
	}

	write := func(t *testing.T, values []float64) *format.Statistics {
		t.Helper()
		pw, _, err := createTestParquetWriter(
			new(Entry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)
		for _, value := range values {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))
		return pw.Footer.RowGroups[0].Columns[0].MetaData.Statistics
	}

	t.Run("nan_omits_distinct_count", func(t *testing.T) {
		stats := write(t, []float64{1.0, math.NaN(), 2.0, math.NaN(), math.NaN(), 1.0})
		require.Nil(t, stats.DistinctCount)
	})

	t.Run("without_nan_reports_exact_ndv", func(t *testing.T) {
		stats := write(t, []float64{1.0, 2.0, 1.0, math.Inf(1), math.Inf(-1)})
		require.NotNil(t, stats.DistinctCount)
		require.Equal(t, int64(4), *stats.DistinctCount)
	})
}

func TestDictionaryDistinctCountDecimal(t *testing.T) {
	t.Run("byte_array_decimal_omits_distinct_count", func(t *testing.T) {
		type Entry struct {
			Value []byte `parquet:"name=value, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=0, precision=10, encoding=RLE_DICTIONARY"`
		}
		pw, _, err := createTestParquetWriter(
			new(Entry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		// Sign-extended encodings of unscaled 1: three map keys, one decimal.
		for _, value := range []string{"\x01", "\x00\x01", "\x00\x00\x01"} {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: []byte(value)}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		column := pw.Footer.RowGroups[0].Columns[0]
		require.Contains(t, column.MetaData.Encodings, format.Encoding_RLE_DICTIONARY)
		require.Nil(t, column.MetaData.Statistics.DistinctCount)
	})

	t.Run("fixed_len_byte_array_decimal_reports_exact_ndv", func(t *testing.T) {
		type Entry struct {
			Value []byte `parquet:"name=value, type=FIXED_LEN_BYTE_ARRAY, length=4, convertedtype=DECIMAL, scale=0, precision=9, encoding=RLE_DICTIONARY"`
		}
		pw, _, err := createTestParquetWriter(
			new(Entry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		// A fixed width gives each value one encoding.
		for _, value := range []string{"\x00\x00\x00\x01", "\x00\x00\x00\x01", "\x00\x00\x00\x02"} {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: []byte(value)}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		stats := pw.Footer.RowGroups[0].Columns[0].MetaData.Statistics
		require.NotNil(t, stats.DistinctCount)
		require.Equal(t, int64(2), *stats.DistinctCount)
	})

	t.Run("float16_omits_distinct_count", func(t *testing.T) {
		type Entry struct {
			Value []byte `parquet:"name=value, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16, encoding=RLE_DICTIONARY"`
		}
		pw, _, err := createTestParquetWriter(
			new(Entry),
			WithNP(1),
			WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		)
		require.NoError(t, err)

		// +0.0 and -0.0 are distinct byte keys but compare equal as float16.
		for _, value := range []string{"\x00\x00", "\x00\x80"} {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: []byte(value)}))
		}
		require.NoError(t, pw.WriteStop(context.Background()))

		require.Nil(t, pw.Footer.RowGroups[0].Columns[0].MetaData.Statistics.DistinctCount)
	})
}

func TestDictionaryDistinctCountGeospatial(t *testing.T) {
	type GeometryEntry struct {
		Geom []byte `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY, encoding=RLE_DICTIONARY"`
	}
	type GeographyEntry struct {
		Geom []byte `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOGRAPHY, encoding=RLE_DICTIONARY"`
	}

	// The same POINT(1 2), in both WKB byte orders.
	wkbPoint := func(order binary.ByteOrder, flag byte, x, y float64) string {
		b := make([]byte, 21)
		b[0] = flag
		order.PutUint32(b[1:], 1)
		order.PutUint64(b[5:], math.Float64bits(x))
		order.PutUint64(b[13:], math.Float64bits(y))
		return string(b)
	}
	littleEndian := wkbPoint(binary.LittleEndian, 1, 1, 2)
	bigEndian := wkbPoint(binary.BigEndian, 0, 1, 2)

	tests := []struct {
		name    string
		obj     any
		entries []any
	}{
		{
			name:    "GEOMETRY",
			obj:     new(GeometryEntry),
			entries: []any{GeometryEntry{Geom: []byte(littleEndian)}, GeometryEntry{Geom: []byte(bigEndian)}},
		},
		{
			name:    "GEOGRAPHY",
			obj:     new(GeographyEntry),
			entries: []any{GeographyEntry{Geom: []byte(littleEndian)}, GeographyEntry{Geom: []byte(bigEndian)}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name+"_omits_distinct_count", func(t *testing.T) {
			pw, _, err := createTestParquetWriter(
				tt.obj,
				WithNP(1),
				WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
			)
			require.NoError(t, err)

			for _, entry := range tt.entries {
				require.NoError(t, pw.Write(context.Background(), entry))
			}
			require.NoError(t, pw.WriteStop(context.Background()))

			column := pw.Footer.RowGroups[0].Columns[0]
			require.Contains(t, column.MetaData.Encodings, format.Encoding_RLE_DICTIONARY)
			require.Nil(t, column.MetaData.Statistics.DistinctCount)
		})
	}
}

func TestDictionaryDistinctCountAcrossRowGroups(t *testing.T) {
	type Entry struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	}

	pw, _, err := createTestParquetWriter(
		new(Entry),
		WithNP(1),
		WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
	)
	require.NoError(t, err)

	write := func(values ...string) {
		t.Helper()
		for _, value := range values {
			require.NoError(t, pw.Write(context.Background(), Entry{Value: value}))
		}
	}

	write("alpha", "beta", "gamma", "alpha")
	require.NoError(t, pw.Flush(context.Background(), true))
	// "alpha" counts again: each row group has its own dictionary.
	write("alpha", "delta", "alpha")
	require.NoError(t, pw.WriteStop(context.Background()))

	require.Len(t, pw.Footer.RowGroups, 2)
	for i, expected := range []int64{3, 2} {
		stats := pw.Footer.RowGroups[i].Columns[0].MetaData.Statistics
		require.NotNil(t, stats.DistinctCount, "row group %d", i)
		require.Equal(t, expected, *stats.DistinctCount, "row group %d", i)
	}
}

func TestDictionarySignedZero(t *testing.T) {
	type Row struct {
		Float  float32 `parquet:"name=f, type=FLOAT, encoding=RLE_DICTIONARY"`
		Double float64 `parquet:"name=d, type=DOUBLE, encoding=RLE_DICTIONARY"`
	}
	negativeZero := math.Copysign(0, -1)
	for _, tc := range []struct {
		name   string
		values []float64
	}{
		{"positive_first", []float64{0, negativeZero, 1, 0}},
		{"negative_first", []float64{negativeZero, 0, 1, negativeZero}},
		{"negative_only", []float64{negativeZero, 1, negativeZero}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(new(Row), WithNP(1))
			require.NoError(t, err)
			for _, value := range tc.values {
				require.NoError(t, pw.Write(context.Background(), Row{Float: float32(value), Double: value}))
			}
			require.NoError(t, pw.WriteStop(context.Background()))

			pr, _, err := createTestParquetReader(buf.Bytes(), new(Row), reader.WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(t.Context())) }()
			got := make([]Row, len(tc.values))
			require.NoError(t, pr.Read(t.Context(), &got))
			for i, want := range tc.values {
				require.Equal(t, math.Float32bits(float32(want)), math.Float32bits(got[i].Float))
				require.Equal(t, math.Float64bits(want), math.Float64bits(got[i].Double))
			}
			for _, column := range pr.Footer.RowGroups[0].Columns {
				require.Equal(t, int64(2), column.MetaData.Statistics.GetDistinctCount())
			}
		})
	}
}

func TestDictionaryEmptyFixedLenByteArray(t *testing.T) {
	type Row struct {
		ID *[]byte `parquet:"name=id, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, encoding=RLE_DICTIONARY, repetitiontype=OPTIONAL"`
	}

	for _, tc := range []struct {
		name        string
		pageVersion int32
		codec       format.CompressionCodec
	}{
		{name: "v1_uncompressed", pageVersion: 1, codec: format.CompressionCodec_UNCOMPRESSED},
		{name: "v1_snappy", pageVersion: 1, codec: format.CompressionCodec_SNAPPY},
		{name: "v2_uncompressed", pageVersion: 2, codec: format.CompressionCodec_UNCOMPRESSED},
		{name: "v2_snappy", pageVersion: 2, codec: format.CompressionCodec_SNAPPY},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pw, buf, err := createTestParquetWriter(
				new(Row),
				WithNP(1),
				WithDataPageVersion(tc.pageVersion),
				WithCompressionCodec(tc.codec),
			)
			require.NoError(t, err)

			// Flushing between batches emits multiple data pages in one row group so
			// SkipRows jumps via the offset index and exercises indexed dictionary loading.
			for range 2 {
				for range 2 {
					require.NoError(t, pw.Write(ctx, Row{}))
				}
				require.NoError(t, pw.Flush(ctx, false))
			}
			require.NoError(t, pw.WriteStop(ctx))

			column := pw.Footer.RowGroups[0].Columns[0]
			require.NotNil(t, column.MetaData.DictionaryPageOffset)

			pr, _, err := createTestParquetReader(buf.Bytes(), new(Row), reader.WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()

			headers, err := pr.GetAllPageHeaders(ctx, 0, 0)
			require.NoError(t, err)
			require.NotEmpty(t, headers)
			require.Equal(t, format.PageType_DICTIONARY_PAGE, headers[0].PageType)
			require.Equal(t, int32(0), headers[0].NumValues)

			offsetIndex, err := pr.ReadOffsetIndex(ctx, 0, 0)
			require.NoError(t, err)
			require.Len(t, offsetIndex.PageLocations, 2)
			require.Equal(t, int64(2), offsetIndex.PageLocations[1].GetFirstRowIndex())

			dictValues, err := pr.ReadDictionaryPageValues(ctx, 0, 0)
			require.NoError(t, err)
			require.Empty(t, dictValues)

			got := make([]Row, 4)
			require.NoError(t, pr.Read(ctx, &got))
			require.Len(t, got, 4)
			for i, row := range got {
				require.Nil(t, row.ID, "row %d", i)
			}

			require.NoError(t, pr.Reset(ctx))
			require.NoError(t, pr.SkipRows(ctx, 2))
			col := pr.ColumnBuffers[pr.SchemaHandler.ValueColumns[0]]
			require.NotNil(t, col)
			// An offset-indexed skip to a page boundary defers dictionary decoding until Read.
			require.Nil(t, col.DictPage)

			remaining := make([]Row, 2)
			require.NoError(t, pr.Read(ctx, &remaining))
			require.Len(t, remaining, 2)
			require.NotNil(t, col.DictPage)
			require.Empty(t, col.DictPage.DataTable.Values)
			for i, row := range remaining {
				require.Nil(t, row.ID, "skipped row %d", i)
			}
		})
	}
}
