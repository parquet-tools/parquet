package reader

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/writer"
)

type fuzzReaderRow struct {
	ID   int64    `parquet:"name=id, type=INT64, bloomfilter=true"`
	Name string   `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, bloomfilter=true"`
	Val  *int32   `parquet:"name=val, type=INT32, repetitiontype=OPTIONAL"`
	Tags []string `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

// validReaderSeed builds a small, valid parquet file (with bloom filters and a
// page index) to seed the fuzzer. Coverage-guided mutation of this seed reaches
// the malformed-footer, column-buffer, page-read, bloom, and index error paths.
func validReaderSeed(tb testing.TB) []byte {
	tb.Helper()
	var buf bytes.Buffer
	fw := &buf
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(fuzzReaderRow), writer.WithNP(1))
	if err != nil {
		tb.Fatalf("new writer: %v", err)
	}
	v := int32(7)
	rows := []fuzzReaderRow{
		{ID: 1, Name: "alice", Val: &v, Tags: []string{"a", "b"}},
		{ID: 2, Name: "bob", Val: nil, Tags: []string{}},
	}
	for _, r := range rows {
		//nolint:staticcheck
		if err := pw.Write(context.Background(), r); err != nil {
			tb.Fatalf("write: %v", err)
		}
	}
	//nolint:staticcheck
	if err := pw.WriteStop(context.Background()); err != nil {
		tb.Fatalf("write stop: %v", err)
	}
	return buf.Bytes()
}

// FuzzParquetReader drives arbitrary byte streams through the reader's
// file-reading entry points (footer parse, column buffers, page reads, bloom
// filters, page index). The contract under test is that malformed input is
// rejected with an error rather than panicking. A fixed schema object is used so
// the fuzzer targets the file/footer/page readers rather than the separate
// concern of building Go reflect types from an untrusted footer schema.
func FuzzParquetReader(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte("PAR1"))
	f.Add([]byte("PAR1PAR1"))
	f.Add(validReaderSeed(f))

	f.Fuzz(func(t *testing.T, data []byte) {
		fr := bytes.NewReader(data)
		pr, err := NewParquetReader(context.Background(), fr, fr.Size(), new(fuzzReaderRow), WithNP(1))
		if err != nil {
			return // malformed footer/schema rejected cleanly
		}

		// Exercise the row-reading path (column buffers -> page reads -> unmarshal).
		_, _ = pr.ReadByNumber(context.Background(), 8)

		// Exercise per-column index and bloom-filter readers when present.
		if pr.Footer != nil {
			for rg := range pr.Footer.RowGroups {
				_, _ = pr.ReadOffsetIndex(context.Background(), rg, 0)
				_, _ = pr.ReadColumnIndex(context.Background(), rg, 0)
				_, _ = pr.GetAllPageHeaders(context.Background(), rg, 0)
				_, _ = pr.BloomFilterCheck(context.Background(), "id", rg, int64(1))
				_, _ = pr.BloomFilterCheck(context.Background(), "name", rg, "alice")
			}
		}

		// Reset and stop must also tolerate whatever state we reached.
		_ = pr.Reset(context.Background())
		_ = pr.ReadStop(context.Background())
	})
}

// prefetchSeedRow has fuzzReaderRow's columns without bloom filters, which would dominate a small seed.
type prefetchSeedRow struct {
	ID   int64    `parquet:"name=id, type=INT64"`
	Name string   `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	Val  *int32   `parquet:"name=val, type=INT32, repetitiontype=OPTIONAL"`
	Tags []string `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

// prefetchReaderSeed writes several row groups of several pages, so prefetch has chunks to cut.
func prefetchReaderSeed(tb testing.TB) []byte {
	tb.Helper()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(prefetchSeedRow), writer.WithNP(1), writer.WithPageSize(64), writer.WithRowGroupSize(512))
	if err != nil {
		tb.Fatalf("new writer: %v", err)
	}
	for i := range 40 {
		v := int32(i)
		row := prefetchSeedRow{ID: int64(i), Name: fmt.Sprintf("name-%d", i), Val: &v, Tags: []string{"x", fmt.Sprint(i)}}
		if err := pw.Write(context.Background(), row); err != nil {
			tb.Fatalf("write: %v", err)
		}
	}
	if err := pw.WriteStop(context.Background()); err != nil {
		tb.Fatalf("write stop: %v", err)
	}
	return buf.Bytes()
}

// FuzzParquetReaderPrefetch reads with prefetch limits small enough to cut every chunk, through Read, SkipRows and ColumnReader.
func FuzzParquetReaderPrefetch(f *testing.F) {
	seed := prefetchReaderSeed(f)
	f.Add(seed, uint16(64), uint8(16))
	f.Add(seed, uint16(0), uint8(0))
	f.Add(validReaderSeed(f), uint16(300), uint8(32))

	f.Fuzz(func(t *testing.T, data []byte, limit uint16, span uint8) {
		ctx := context.Background()
		maxUsed := int64(limit) + 1
		opts := []ReaderOption{
			WithNP(2),
			WithTailPrefetchSize(-1),
			WithReadCoalesceGap(int64(span)),
			WithMaxReadSpan(int64(span) + 1),
			WithReadMemoryLimit(maxUsed),
		}
		checkUsed := func(pr *ParquetReader) {
			require.LessOrEqual(t, pr.coalesced.UsedBytes(), maxUsed)
		}

		fr := bytes.NewReader(data)
		if pr, err := NewParquetReader(ctx, fr, fr.Size(), new(fuzzReaderRow), opts...); err == nil {
			_ = pr.SkipRows(ctx, 3)
			checkUsed(pr)
			_, _ = pr.ReadByNumber(ctx, 30)
			checkUsed(pr)
			_ = pr.Reset(ctx)
			require.Zero(t, pr.coalesced.UsedBytes())
			_, _ = pr.ReadByNumber(ctx, 8)
			checkUsed(pr)
			_ = pr.ReadStop(ctx)
		}

		fr = bytes.NewReader(data)
		if pr, err := NewParquetColumnReader(ctx, fr, fr.Size(), opts...); err == nil {
			for i := range int64(len(pr.SchemaHandler.ValueColumns)) {
				_, _, _, _ = pr.ReadColumnByIndex(ctx, i, 30)
				checkUsed(pr)
			}
			_ = pr.SkipRows(ctx, 15)
			checkUsed(pr)
			_ = pr.ReadStop(ctx)
		}
	})
}
