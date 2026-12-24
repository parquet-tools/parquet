package reader

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/types"
	"github.com/parquet-tools/parquet/internal/writer"
)

func TestParquetReader_SkipRows(t *testing.T) {
	testCases := map[string]struct {
		skip int64
	}{
		"10":  {10},
		"20":  {20},
		"30":  {30},
		"40":  {40},
		"max": {numRecord},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := parquetReader()
			require.NoError(t, err)
			err = pr.SkipRows(context.Background(), tc.skip)
			require.NoError(t, err)
			num, err := rowsLeft(pr)
			require.NoError(t, err)
			require.Equal(t, numRecord-tc.skip, num)
		})
	}
}

type partialTypeRecord struct {
	Small int32  `parquet:"name=small, type=INT32"`
	Big   int64  `parquet:"name=big, type=INT64"`
	Text  string `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func writePartialTypeFile(t *testing.T) []byte {
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(t.Context(), &buf, new(partialTypeRecord), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(t.Context(), partialTypeRecord{Small: 1, Big: 5000000000, Text: "a"}))
	require.NoError(t, pw.Write(t.Context(), partialTypeRecord{Small: 2, Big: -1, Text: "b"}))
	require.NoError(t, pw.WriteStop(t.Context()))
	return buf.Bytes()
}

func openPartialTypeFile(t *testing.T, data []byte) *ParquetReader {
	pr, err := NewParquetReader(t.Context(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.Background())) })
	return pr
}

func TestParquetReader_ReadByNumber_Negative(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	_, err = pr.ReadByNumber(context.Background(), -1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "negative maxReadNumber")
}

func TestParquetReader_ReadStop(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)

	// Ensure column buffers are initialized
	require.NotNil(t, pr.ColumnBuffers)
	require.NotEmpty(t, pr.ColumnBuffers)

	// Call ReadStop - should succeed
	err = pr.ReadStop(context.Background())
	require.NoError(t, err)

	// Calling again should be safe (files already closed)
	_ = pr.ReadStop(context.Background())
	// May return error because files are already closed, but shouldn't panic
	// We don't assert on error here as behavior may vary

	// Test ReadStop with nil column buffers
	pr2, err := parquetReader()
	require.NoError(t, err)
	pr2.ColumnBuffers = nil
	err = pr2.ReadStop(context.Background())
	require.NoError(t, err) // Should not error with nil buffers

	// Test ReadStop with empty column buffers
	pr3, err := parquetReader()
	require.NoError(t, err)
	pr3.ColumnBuffers = make(map[string]*ColumnBufferType)
	err = pr3.ReadStop(context.Background())
	require.NoError(t, err) // Should not error with empty buffers
}

func TestParquetReader_Reset(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// Read first 10 records
	records1 := make([]Record, 10)
	err = pr.Read(context.Background(), &records1)
	require.NoError(t, err)
	require.Len(t, records1, 10)

	// Verify first batch
	for i := range 10 {
		require.Equal(t, strconv.FormatInt(int64(i), 10), records1[i].Str1)
		require.Equal(t, int64(i), records1[i].Int1)
	}

	// Read next 10 records
	records2 := make([]Record, 10)
	err = pr.Read(context.Background(), &records2)
	require.NoError(t, err)
	require.Len(t, records2, 10)

	// Verify second batch (should be records 10-19)
	for i := range 10 {
		require.Equal(t, strconv.FormatInt(int64(i+10), 10), records2[i].Str1)
		require.Equal(t, int64(i+10), records2[i].Int1)
	}

	// Reset the reader
	err = pr.Reset(context.Background())
	require.NoError(t, err)

	// Read first 10 records again after reset
	records3 := make([]Record, 10)
	err = pr.Read(context.Background(), &records3)
	require.NoError(t, err)
	require.Len(t, records3, 10)

	// Verify we're back at the beginning
	for i := range 10 {
		require.Equal(t, strconv.FormatInt(int64(i), 10), records3[i].Str1)
		require.Equal(t, int64(i), records3[i].Int1)
	}

	// Verify records match the first batch
	require.Equal(t, records1, records3)
}

func TestParquetReader_Reset_MultipleResets(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// Read and reset multiple times
	for iteration := range 3 {
		t.Logf("Iteration %d", iteration)

		// Read first 5 records
		records := make([]Record, 5)
		err = pr.Read(context.Background(), &records)
		require.NoError(t, err)
		require.Len(t, records, 5)

		// Verify we always get the same first 5 records
		for i := range 5 {
			require.Equal(t, strconv.FormatInt(int64(i), 10), records[i].Str1)
			require.Equal(t, int64(i), records[i].Int1)
		}

		// Reset for next iteration
		if iteration < 2 { // Don't reset after last iteration
			err = pr.Reset(context.Background())
			require.NoError(t, err)
		}
	}
}

type rtInner struct {
	A int32  `parquet:"name=a, type=INT32"`
	B string `parquet:"name=b, type=BYTE_ARRAY, convertedtype=UTF8"`
}

type rtComplexRow struct {
	ID       int64            `parquet:"name=id, type=INT64, compression=SNAPPY"`
	Name     string           `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=SNAPPY"`
	Score    *float64         `parquet:"name=score, type=DOUBLE, repetitiontype=OPTIONAL, compression=SNAPPY"`
	Flag     bool             `parquet:"name=flag, type=BOOLEAN"`
	Tags     []string         `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, valuecompression=SNAPPY"`
	Scores   map[string]int32 `parquet:"name=scores, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	Repeated []int32          `parquet:"name=repeated, type=INT32, repetitiontype=REPEATED"`
	Nested   rtInner          `parquet:"name=nested, type=STRUCT"`
	Children []rtInner        `parquet:"name=children, type=LIST, valuetype=STRUCT"`
}

func roundTripComplexRows(t *testing.T, dataPageVersion int32) []rtComplexRow {
	t.Helper()
	score := 9.5
	in := []rtComplexRow{
		{
			ID: 1, Name: "alice", Score: &score, Flag: true,
			Tags:     []string{"x", "y"},
			Scores:   map[string]int32{"math": 90},
			Repeated: []int32{1, 2, 3},
			Nested:   rtInner{A: 7, B: "inner"},
			Children: []rtInner{{A: 1, B: "c1"}, {A: 2, B: "c2"}},
		},
		{
			ID: 2, Name: "bob", Score: nil, Flag: false,
			Tags:     []string{},
			Scores:   map[string]int32{"sci": 80, "art": 70},
			Repeated: []int32{},
			Nested:   rtInner{A: 0, B: ""},
			Children: []rtInner{},
		},
	}

	var buf bytes.Buffer
	fw := &buf
	opts := []writer.WriterOption{writer.WithNP(1)}
	if dataPageVersion == 2 {
		opts = append(opts, writer.WithDataPageVersion(2))
	}
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(rtComplexRow), opts...)
	require.NoError(t, err)
	for _, r := range in {
		//nolint:staticcheck
		require.NoError(t, pw.Write(context.Background(), r))
	}
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))

	fr := bytes.NewReader(buf.Bytes())
	pr, err := NewParquetReader(context.Background(), fr, fr.Size(), new(rtComplexRow), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	out := make([]rtComplexRow, len(in))
	require.NoError(t, pr.Read(context.Background(), &out))
	return out
}

func TestRoundTrip_ComplexNested_V1(t *testing.T) {
	out := roundTripComplexRows(t, 1)
	require.Len(t, out, 2)
	require.Equal(t, int64(1), out[0].ID)
	require.Equal(t, "alice", out[0].Name)
	require.NotNil(t, out[0].Score)
	require.InDelta(t, 9.5, *out[0].Score, 1e-9)
	require.Equal(t, []string{"x", "y"}, out[0].Tags)
	require.Equal(t, map[string]int32{"math": 90}, out[0].Scores)
	require.Equal(t, []int32{1, 2, 3}, out[0].Repeated)
	require.Equal(t, rtInner{A: 7, B: "inner"}, out[0].Nested)
	require.Equal(t, []rtInner{{A: 1, B: "c1"}, {A: 2, B: "c2"}}, out[0].Children)

	require.Equal(t, "bob", out[1].Name)
	require.Nil(t, out[1].Score)
	require.Equal(t, map[string]int32{"sci": 80, "art": 70}, out[1].Scores)
}

func TestRoundTrip_ComplexNested_V2(t *testing.T) {
	out := roundTripComplexRows(t, 2)
	require.Len(t, out, 2)
	require.Equal(t, "alice", out[0].Name)
	require.Equal(t, []string{"x", "y"}, out[0].Tags)
	require.Equal(t, []rtInner{{A: 1, B: "c1"}, {A: 2, B: "c2"}}, out[0].Children)
	require.Nil(t, out[1].Score)
}

func TestReadUnknownLogicalType(t *testing.T) {
	type Row struct {
		Name    string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
		NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}

	var buf bytes.Buffer
	fw := &buf
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(Row), writer.WithNP(1))
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), Row{Name: "foo", NullCol: nil}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), Row{Name: "bar", NullCol: nil}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))

	fr := bytes.NewReader(buf.Bytes())
	pr, err := NewParquetReader(context.Background(), fr, fr.Size(), new(Row), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]Row, 2)
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, "foo", rows[0].Name)
	require.Nil(t, rows[0].NullCol)
	require.Equal(t, "bar", rows[1].Name)
	require.Nil(t, rows[1].NullCol)
}

// TestReadUnknownLogicalType_LooseRead checks that a non-null INT32 in a malformed UNKNOWN column
// reads as is rather than as nil.
func TestReadUnknownLogicalType_LooseRead(t *testing.T) {
	// Write with a plain OPTIONAL INT32 (no UNKNOWN) so the writer accepts a non-nil value.
	type WriterRow struct {
		Name    string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
		NullCol *int32 `parquet:"name=null_col, type=INT32, repetitiontype=OPTIONAL"`
	}

	var buf bytes.Buffer
	fw := &buf
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(WriterRow), writer.WithNP(1))
	require.NoError(t, err)
	val := int32(42)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), WriterRow{Name: "foo", NullCol: &val}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))

	// Patch the footer: mark null_col as UNKNOWN logical type.
	patched, err := patchSchemaElementUnknown(buf.Bytes(), "null_col")
	require.NoError(t, err)

	// Read back via a struct that declares null_col as UNKNOWN — the non-nil value must survive.
	type ReaderRow struct {
		Name    string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
		NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}

	fr := bytes.NewReader(patched)
	pr, err := NewParquetReader(context.Background(), fr, fr.Size(), new(ReaderRow), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]ReaderRow, 1)
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, "foo", rows[0].Name)
	require.NotNil(t, rows[0].NullCol)
	require.Equal(t, int32(42), *rows[0].NullCol)
}

// patchSchemaElementUnknown rewrites the Thrift footer of a parquet byte slice,
// setting LogicalType.UNKNOWN on the schema element named columnName.
func patchSchemaElementUnknown(data []byte, columnName string) ([]byte, error) {
	if len(data) < 12 {
		return nil, fmt.Errorf("data too short to be a parquet file")
	}
	// Footer length sits at data[len-8:len-4]; trailing magic is data[len-4:].
	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerStart := len(data) - 8 - footerLen
	if footerStart < 4 {
		return nil, fmt.Errorf("computed footer start %d is out of range", footerStart)
	}

	// Decode footer.
	footerBytes := data[footerStart : len(data)-8]
	footer := format.NewFileMetaData()
	proto := thrift.NewTCompactProtocolConf(
		thrift.NewTBufferedTransport(thrift.NewStreamTransportR(bytes.NewReader(footerBytes)), len(footerBytes)),
		&thrift.TConfiguration{},
	)
	if err := footer.Read(context.TODO(), proto); err != nil {
		return nil, fmt.Errorf("decode footer: %w", err)
	}

	// Patch the target schema element.
	for _, se := range footer.Schema {
		if se.Name == columnName {
			se.LogicalType = &format.LogicalType{UNKNOWN: format.NewNullType()}
			break
		}
	}

	// Re-encode footer.
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	newFooter, err := ts.Write(context.TODO(), footer)
	if err != nil {
		return nil, fmt.Errorf("encode footer: %w", err)
	}

	// Reconstruct: original data up to old footer + new footer + length + magic.
	out := make([]byte, 0, footerStart+len(newFooter)+8)
	out = append(out, data[:footerStart]...)
	out = append(out, newFooter...)
	lenBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(lenBuf, uint32(len(newFooter)))
	out = append(out, lenBuf...)
	out = append(out, []byte("PAR1")...)
	return out, nil
}

func TestParquetReader_Reset_AfterReadAll(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	// Read all records
	allRecords := make([]Record, numRecord)
	err = pr.Read(context.Background(), &allRecords)
	require.NoError(t, err)
	require.Len(t, allRecords, int(numRecord))

	// Verify we read all records
	for i := range int(numRecord) {
		require.Equal(t, strconv.FormatInt(int64(i), 10), allRecords[i].Str1)
		require.Equal(t, int64(i), allRecords[i].Int1)
	}

	// Try to read more (should get nothing since we're at EOF)
	moreRecords := make([]Record, 10)
	err = pr.Read(context.Background(), &moreRecords)
	require.NoError(t, err)
	// The slice gets resized to 0 when there's no more data
	require.Len(t, moreRecords, 0)

	// Reset the reader
	err = pr.Reset(context.Background())
	require.NoError(t, err)

	// Read all records again
	allRecords2 := make([]Record, numRecord)
	err = pr.Read(context.Background(), &allRecords2)
	require.NoError(t, err)
	require.Len(t, allRecords2, int(numRecord))

	// Verify we got the same data
	require.Equal(t, allRecords, allRecords2)
}

// TestNestedListWithEmptyStrings round-trips nested lists ending in empty strings, which once
// failed with EOF.
func TestNestedListWithEmptyStrings(t *testing.T) {
	type NestedListRecord struct {
		Matrix [][]string
	}

	jsonSchema := `
{
  "Tag": "name=parquet_go_root, repetitiontype=REQUIRED",
  "Fields": [
    {
      "Tag": "name=matrix, inname=Matrix, type=LIST, repetitiontype=REQUIRED",
      "Fields": [
        {
          "Tag": "name=element, type=LIST, repetitiontype=REQUIRED",
          "Fields": [
            {"Tag": "name=element, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"}
          ]
        }
      ]
    }
  ]
}
`

	testCases := []struct {
		name    string
		records []NestedListRecord
	}{
		{
			name: "empty_string_at_end",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", "b", ""}}},
			},
		},
		{
			name: "empty_string_at_start",
			records: []NestedListRecord{
				{Matrix: [][]string{{"", "b", "c"}}},
			},
		},
		{
			name: "empty_string_in_middle",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", "", "c"}}},
			},
		},
		{
			name: "only_empty_string",
			records: []NestedListRecord{
				{Matrix: [][]string{{""}}},
			},
		},
		{
			name: "multiple_rows_with_empty_strings",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", "b", ""}}},
				{Matrix: [][]string{{"x", "y", "z"}}},
				{Matrix: [][]string{{"", "middle", ""}}},
			},
		},
		{
			name: "multiple_inner_lists_with_empty_strings",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", ""}, {"b", "c", ""}, {""}}},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Write to buffer
			var buf bytes.Buffer
			fw := &buf
			//nolint:staticcheck
			pw, err := writer.NewParquetWriter(context.Background(), fw, jsonSchema, writer.WithNP(1), writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED))
			require.NoError(t, err)

			for _, rec := range tc.records {
				//nolint:staticcheck
				err = pw.Write(context.Background(), rec)
				require.NoError(t, err)
			}
			//nolint:staticcheck
			err = pw.WriteStop(context.Background())
			require.NoError(t, err)

			// Read back from buffer
			fr := bytes.NewReader(buf.Bytes())
			pr, err := NewParquetReader(context.Background(), fr, fr.Size(), jsonSchema, WithNP(1))
			require.NoError(t, err)

			numRows := pr.GetNumRows()
			require.Equal(t, int64(len(tc.records)), numRows)

			for i, expected := range tc.records {
				result := make([]NestedListRecord, 1)
				err = pr.Read(context.Background(), &result)
				require.NoError(t, err, "Failed to read row %d", i)
				require.Equal(t, expected.Matrix, result[0].Matrix, "Matrix mismatch at row %d", i)
			}

			_ = pr.ReadStop(context.Background())
		})
	}
}

func TestGeospatialConfigRoundTrip(t *testing.T) {
	type GeoRow struct {
		Geom []byte `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"`
	}

	// WKB Point(1, 2) little-endian
	wkbPoint := string([]byte{
		0x01, 0x01, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x3f, // 1.0
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40, // 2.0
	})

	// Write
	var buf bytes.Buffer
	fw := &buf
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(context.Background(), fw, new(GeoRow), writer.WithNP(1))
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), GeoRow{Geom: []byte(wkbPoint)}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))

	// Read
	fr := bytes.NewReader(buf.Bytes())
	pr, err := NewParquetReader(context.Background(), fr, fr.Size(), nil, WithNP(1))
	require.NoError(t, err)
	data, err := pr.ReadByNumber(context.Background(), 1)
	require.NoError(t, err)
	require.NoError(t, pr.ReadStop(context.Background()))

	tests := []struct {
		name     string
		cfg      *types.GeospatialConfig
		expected map[string]any
	}{
		{
			name: "default_hex",
			cfg:  nil,
			expected: map[string]any{
				"wkb_hex": "0101000000000000000000f03f0000000000000040",
				"crs":     "OGC:CRS84",
			},
		},
		{
			name: "geojson",
			cfg:  types.NewGeospatialConfig(types.WithGeometryJSONMode(types.GeospatialModeGeoJSON)),
			expected: map[string]any{
				"type":       "Feature",
				"geometry":   map[string]any{"type": "Point", "coordinates": []float64{1, 2}},
				"properties": map[string]any{"crs": "OGC:CRS84"},
			},
		},
		{
			name: "base64",
			cfg:  types.NewGeospatialConfig(types.WithGeometryJSONMode(types.GeospatialModeBase64)),
			expected: map[string]any{
				"wkb_b64": "AQEAAAAAAAAAAADwPwAAAAAAAABA",
				"crs":     "OGC:CRS84",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var opts []JSONConvertOption
			if tt.cfg != nil {
				opts = append(opts, WithGeospatialConfig(tt.cfg))
			}
			out, err := ConvertToJSONFriendly(data, pr.SchemaHandler, opts...)
			require.NoError(t, err)
			slice, ok := out.([]any)
			require.True(t, ok)
			require.Len(t, slice, 1)
			row, ok := slice[0].(map[string]any)
			require.True(t, ok)
			require.Equal(t, tt.expected, row["geom"])
		})
	}
}

// TestNonFiniteFloatJSONRoundTrip checks that "+Inf" and "-Inf" written through JSONWriter come back
// from ConvertToJSONFriendly as "Infinity" and "-Infinity", ready for json.Marshal.
func TestNonFiniteFloatJSONRoundTrip(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=score, type=DOUBLE"},
			{"Tag": "name=score32, type=FLOAT"},
			{"Tag": "name=score16, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16"}
		]
	}`

	ctx := context.Background()
	var buf bytes.Buffer
	fw := &buf
	jw, err := writer.NewJSONWriter(ctx, jsonSchema, fw, writer.WithNP(1))
	require.NoError(t, err)

	rows := []string{
		`{"score": "NaN", "score32": "NaN", "score16": "NaN"}`,
		`{"score": "+Inf", "score32": "+Inf", "score16": "+Inf"}`,
		`{"score": "-Inf", "score32": "-Inf", "score16": "-Inf"}`,
		`{"score": 1.5, "score32": 1.5, "score16": 1.5}`,
	}
	for _, row := range rows {
		require.NoError(t, jw.Write(ctx, row))
	}
	require.NoError(t, jw.WriteStop(ctx))

	fr := bytes.NewReader(buf.Bytes())
	pr, err := NewParquetReader(context.Background(), fr, fr.Size(), nil, WithNP(1))
	require.NoError(t, err)
	data, err := pr.ReadByNumber(context.Background(), len(rows))
	require.NoError(t, err)
	require.NoError(t, pr.ReadStop(context.Background()))

	out, err := ConvertToJSONFriendly(data, pr.SchemaHandler)
	require.NoError(t, err)

	rowsOut, ok := out.([]any)
	require.True(t, ok)
	require.Len(t, rowsOut, len(rows))

	expected := []map[string]any{
		{"score": "NaN", "score32": "NaN", "score16": "NaN"},
		{"score": "Infinity", "score32": "Infinity", "score16": "Infinity"},
		{"score": "-Infinity", "score32": "-Infinity", "score16": "-Infinity"},
		{"score": 1.5, "score32": float32(1.5), "score16": float32(1.5)},
	}
	for i, exp := range expected {
		rowMap, ok := rowsOut[i].(map[string]any)
		require.True(t, ok)
		require.Equal(t, exp["score"], rowMap["score"])
		require.Equal(t, exp["score32"], rowMap["score32"])
		require.Equal(t, exp["score16"], rowMap["score16"])
	}

	marshaled, err := json.Marshal(out)
	require.NoError(t, err)
	require.Contains(t, string(marshaled), `"score":"NaN"`)
	require.Contains(t, string(marshaled), `"score":"Infinity"`)
	require.Contains(t, string(marshaled), `"score":"-Infinity"`)
}

// TestLegacyRepeatedJSONRoundTrip checks that ConvertToJSONFriendly applies logical types to
// REPEATED columns outside a three-level LIST.
func TestLegacyRepeatedJSONRoundTrip(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=scores, type=DOUBLE, repetitiontype=REPEATED"},
			{"Tag": "name=days, type=INT32, convertedtype=DATE, repetitiontype=REPEATED"},
			{"Tag": "name=groups, repetitiontype=REPEATED", "Fields": [{"Tag": "name=value, type=DOUBLE"}]}
		]
	}`

	ctx := context.Background()
	var buf bytes.Buffer
	fw := &buf
	jw, err := writer.NewJSONWriter(ctx, jsonSchema, fw, writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, jw.Write(ctx, `{"scores": ["NaN", "+Inf", 1.5], "days": [19000], "groups": [{"value": "-Inf"}]}`))
	require.NoError(t, jw.WriteStop(ctx))

	fr := bytes.NewReader(buf.Bytes())
	pr, err := NewParquetReader(context.Background(), fr, fr.Size(), nil, WithNP(1))
	require.NoError(t, err)
	data, err := pr.ReadByNumber(context.Background(), 1)
	require.NoError(t, err)
	require.NoError(t, pr.ReadStop(context.Background()))

	out, err := ConvertToJSONFriendly(data, pr.SchemaHandler)
	require.NoError(t, err)

	rowsOut, ok := out.([]any)
	require.True(t, ok)
	require.Len(t, rowsOut, 1)
	require.Equal(t, map[string]any{
		"scores": []any{"NaN", "Infinity", 1.5},
		"days":   []any{"2022-01-08"},
		"groups": []any{map[string]any{"value": "-Infinity"}},
	}, rowsOut[0])

	marshaled, err := json.Marshal(out)
	require.NoError(t, err)
	require.JSONEq(t, `[{"scores":["NaN","Infinity",1.5],"days":["2022-01-08"],"groups":[{"value":"-Infinity"}]}]`, string(marshaled))
}

func TestReadInferredRowsIgnoreRootRepetition(t *testing.T) {
	type row struct {
		V int32 `parquet:"name=v, type=INT32"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(row), writer.WithNP(1))
	require.NoError(t, err)
	for _, v := range []int32{1, 2, 3} {
		require.NoError(t, pw.Write(context.Background(), row{V: v}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))

	for _, rt := range []format.FieldRepetitionType{format.FieldRepetitionType_REPEATED, format.FieldRepetitionType_OPTIONAL} {
		t.Run(rt.String(), func(t *testing.T) {
			data := rewriteFooter(t, buf.Bytes(), func(f *format.FileMetaData) { f.Schema[0].RepetitionType = &rt })
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()

			rows, err := pr.ReadByNumber(context.Background(), 3)
			require.NoError(t, err)
			got, err := json.Marshal(rows)
			require.NoError(t, err)
			require.JSONEq(t, `[{"v":1},{"v":2},{"v":3}]`, string(got))
		})
	}
}

type nestedArrayInner struct {
	Array []int32 `parquet:"name=array, type=INT32, repetitiontype=REPEATED"`
}

type nestedArrayRow struct {
	Array []nestedArrayInner `parquet:"name=array, repetitiontype=REPEATED"`
}

// A repeated group and leaf both named array, with no LIST annotation, are plain nested lists.
func TestRoundTrip_NestedRepeatedNamedArray(t *testing.T) {
	ctx := context.Background()
	src := []nestedArrayRow{
		{Array: []nestedArrayInner{{Array: []int32{1, 2}}, {Array: []int32{3, 4}}}},
		{Array: []nestedArrayInner{{Array: []int32{5}}, {}, {Array: []int32{6, 7, 8}}}},
	}
	fw := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(ctx, fw, new(nestedArrayRow))
	require.NoError(t, err)
	for _, row := range src {
		require.NoError(t, pw.Write(ctx, row))
	}
	require.NoError(t, pw.WriteStop(ctx))

	t.Run("typed", func(t *testing.T) {
		pr, err := NewParquetReader(ctx, bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), new(nestedArrayRow))
		require.NoError(t, err)
		got := make([]nestedArrayRow, len(src))
		require.NoError(t, pr.Read(ctx, &got))
		require.Equal(t, src, got)
	})

	t.Run("schema-less", func(t *testing.T) {
		pr, err := NewParquetReader(ctx, bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), nil)
		require.NoError(t, err)
		got, err := pr.ReadByNumber(ctx, len(src))
		require.NoError(t, err)
		raw, err := json.Marshal(got)
		require.NoError(t, err)
		require.JSONEq(t, `[{"array":[{"array":[1,2]},{"array":[3,4]}]},{"array":[{"array":[5]},{"array":null},{"array":[6,7,8]}]}]`, string(raw))

		friendly, err := ConvertToJSONFriendly(got, pr.SchemaHandler)
		require.NoError(t, err)
		raw, err = json.Marshal(friendly)
		require.NoError(t, err)
		require.JSONEq(t, `[{"array":[{"array":[1,2]},{"array":[3,4]}]},{"array":[{"array":[5]},{"array":[]},{"array":[6,7,8]}]}]`, string(raw))
	})
}

// A LIST-annotated repeated group of a repeated leaf, both named array, is a parquet-mr two-level list.
func TestRoundTrip_TwoLevelList(t *testing.T) {
	ctx := context.Background()
	src := []nestedArrayRow{
		{Array: []nestedArrayInner{{Array: []int32{1, 2}}, {Array: []int32{3, 4}}}},
		{Array: []nestedArrayInner{{Array: []int32{5}}, {Array: []int32{6, 7, 8}}}},
	}

	testCases := map[string]func(*format.SchemaElement){
		"converted-type": func(e *format.SchemaElement) { e.ConvertedType = common.ToPtr(format.ConvertedType_LIST) },
		"logical-type":   func(e *format.SchemaElement) { e.LogicalType = &format.LogicalType{LIST: format.NewListType()} },
	}

	for name, annotate := range testCases {
		t.Run(name, func(t *testing.T) {
			fw := &bytes.Buffer{}
			pw, err := writer.NewParquetWriter(ctx, fw, new(nestedArrayRow))
			require.NoError(t, err)
			for _, row := range src {
				require.NoError(t, pw.Write(ctx, row))
			}
			// Two-level levels match the unannotated nesting, so only the footer needs the annotation.
			group := *pw.Footer.Schema[1]
			annotate(&group)
			pw.Footer.Schema[1] = &group
			require.NoError(t, pw.WriteStop(ctx))

			pr, err := NewParquetReader(ctx, bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), nil)
			require.NoError(t, err)
			got, err := pr.ReadByNumber(ctx, len(src))
			require.NoError(t, err)
			friendly, err := ConvertToJSONFriendly(got, pr.SchemaHandler)
			require.NoError(t, err)
			raw, err := json.Marshal(friendly)
			require.NoError(t, err)
			require.JSONEq(t, `[{"array":[[1,2],[3,4]]},{"array":[[5],[6,7,8]]}]`, string(raw))
		})
	}
}

// parquet-testing's LIST<LIST<int32>> written by parquet-mr with nested two-level lists.
func TestRead_OldListStructure(t *testing.T) {
	const oldListFile = "../../build/testdata/old_list_structure.parquet"
	data, err := os.ReadFile(oldListFile)
	require.NoError(t, err)

	ctx := context.Background()
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil)
	require.NoError(t, err)
	got, err := pr.ReadByNumber(ctx, int(pr.GetNumRows()))
	require.NoError(t, err)
	friendly, err := ConvertToJSONFriendly(got, pr.SchemaHandler)
	require.NoError(t, err)
	raw, err := json.Marshal(friendly)
	require.NoError(t, err)
	require.JSONEq(t, `[{"a":[[1,2],[3,4]]}]`, string(raw))
}

// A two-level LIST inside another LIST reads every value and empty inner list, whatever the levels are named.
func TestRead_NestedTwoLevelList(t *testing.T) {
	ctx := context.Background()
	// Each file is written plain and then annotated, as writers no longer produce legacy LISTs.
	write := func(t *testing.T, obj any, rows ...any) []byte {
		var buf bytes.Buffer
		pw, err := writer.NewParquetWriter(ctx, &buf, obj, writer.WithNP(1))
		require.NoError(t, err)
		for _, r := range rows {
			require.NoError(t, pw.Write(ctx, r))
		}
		require.NoError(t, pw.WriteStop(ctx))
		return buf.Bytes()
	}
	readJSON := func(t *testing.T, data []byte) string {
		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
		got, err := pr.ReadByNumber(ctx, int(pr.GetNumRows()))
		require.NoError(t, err)
		friendly, err := ConvertToJSONFriendly(got, pr.SchemaHandler)
		require.NoError(t, err)
		raw, err := json.Marshal(friendly)
		require.NoError(t, err)
		return string(raw)
	}
	annotate := func(footer *format.FileMetaData, indexes ...int) {
		for _, i := range indexes {
			footer.Schema[i].ConvertedType = common.ToPtr(format.ConvertedType_LIST)
		}
	}

	type inner struct {
		E []int32 `parquet:"name=e, type=INT32, repetitiontype=REPEATED"`
	}
	type outer struct {
		Inner []inner `parquet:"name=inner, repetitiontype=REPEATED"`
	}
	type row struct {
		L *outer `parquet:"name=l"`
	}
	legacy := write(t, new(row),
		row{L: &outer{Inner: []inner{{E: []int32{1}}, {E: []int32{2}}}}},
		row{L: &outer{Inner: []inner{{}, {E: []int32{4}}}}},
		row{},
		row{L: &outer{}},
		row{L: &outer{Inner: []inner{{E: []int32{1, 2}}, {E: []int32{3}}}}},
	)
	for name, levels := range map[string][2]string{
		"any_names":    {"inner", "e"},
		"parquet_avro": {"array", "array"},
		"thrift_tuple": {"l_tuple", "l_tuple_tuple"},
	} {
		t.Run(name, func(t *testing.T) {
			data := rewriteFooter(t, legacy, func(footer *format.FileMetaData) {
				renameFooterNames(footer, map[string]string{"inner": levels[0], "e": levels[1]}, true)
				annotate(footer, 1, 2)
			})
			require.JSONEq(t, `[{"l":[[1],[2]]},{"l":[[],[4]]},{"l":null},{"l":[]},{"l":[[1,2],[3]]}]`, readJSON(t, data))
		})
	}

	// A three-level LIST around a two-level one switches layouts within one column and keeps null and empty elements apart.
	t.Run("three_level_outer", func(t *testing.T) {
		type wrapper struct {
			Element *inner `parquet:"name=element"`
		}
		type list struct {
			List []wrapper `parquet:"name=list, repetitiontype=REPEATED"`
		}
		type threeRow struct {
			L *list `parquet:"name=l"`
		}
		data := write(t, new(threeRow),
			threeRow{L: &list{List: []wrapper{{&inner{E: []int32{1, 2}}}, {}, {&inner{}}, {&inner{E: []int32{3}}}}}},
			threeRow{},
			threeRow{L: &list{}},
		)
		data = rewriteFooter(t, data, func(footer *format.FileMetaData) {
			annotate(footer, 1, 3)
		})
		require.JSONEq(t, `[{"l":[[1,2],null,[],[3]]},{"l":null},{"l":[]}]`, readJSON(t, data))
	})

	// A legacy LIST's element can be a three-level LIST or a MAP, which DuckDB and Polars, or DuckDB and PyArrow, read the same.
	t.Run("three_level_inner", func(t *testing.T) {
		type element struct {
			Element *int32 `parquet:"name=element, type=INT32"`
		}
		type list struct {
			List []element `parquet:"name=list, repetitiontype=REPEATED"`
		}
		type outer struct {
			Inner []list `parquet:"name=inner, repetitiontype=REPEATED"`
		}
		type innerRow struct {
			L *outer `parquet:"name=l"`
		}
		one, two, three := int32(1), int32(2), int32(3)
		data := write(t, new(innerRow),
			innerRow{L: &outer{Inner: []list{{List: []element{{&one}, {&two}}}, {}, {List: []element{{&three}}}}}},
			innerRow{L: &outer{Inner: []list{{List: []element{{&one}, {}}}}}},
			innerRow{},
			innerRow{L: &outer{}},
		)
		data = rewriteFooter(t, data, func(footer *format.FileMetaData) {
			annotate(footer, 1, 2)
		})
		t.Run("inferred", func(t *testing.T) {
			require.JSONEq(t, `[{"l":[[1,2],[],[3]]},{"l":[[1,null]]},{"l":null},{"l":[]}]`, readJSON(t, data))
		})
		// Tags declare the same REPEATED LIST by spelling out its wrapper, so a typed read takes the repetition first too.
		t.Run("typed", func(t *testing.T) {
			type typedRow struct {
				L *struct {
					Inner []list `parquet:"name=inner, convertedtype=LIST, repetitiontype=REPEATED"`
				} `parquet:"name=l"`
			}
			pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(typedRow), WithNP(1))
			require.NoError(t, err)
			rows := make([]typedRow, pr.GetNumRows())
			require.NoError(t, pr.Read(ctx, &rows))
			require.NoError(t, pr.ReadStop(ctx))
			var got [][]any
			for _, r := range rows[:2] {
				var lists []any
				for _, l := range r.L.Inner {
					values := []any{}
					for _, e := range l.List {
						if e.Element == nil {
							values = append(values, nil)
						} else {
							values = append(values, *e.Element)
						}
					}
					lists = append(lists, values)
				}
				got = append(got, lists)
			}
			require.Equal(t, [][]any{{[]any{one, two}, []any{}, []any{three}}, {[]any{one, nil}}}, got)
			require.Nil(t, rows[2].L)
			require.Empty(t, rows[3].L.Inner)
		})
	})
	t.Run("map_inner", func(t *testing.T) {
		type keyValue struct {
			Key   string `parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`
			Value *int32 `parquet:"name=value, type=INT32"`
		}
		type mapGroup struct {
			Key_value []keyValue `parquet:"name=key_value, repetitiontype=REPEATED"`
		}
		type outer struct {
			M []mapGroup `parquet:"name=m, repetitiontype=REPEATED"`
		}
		type mapRow struct {
			L *outer `parquet:"name=l"`
		}
		one, two := int32(1), int32(2)
		data := write(t, new(mapRow),
			mapRow{L: &outer{M: []mapGroup{{Key_value: []keyValue{{"a", &one}, {"b", nil}}}, {}, {Key_value: []keyValue{{"c", &two}}}}}},
			mapRow{},
			mapRow{L: &outer{}},
		)
		data = rewriteFooter(t, data, func(footer *format.FileMetaData) {
			annotate(footer, 1)
			footer.Schema[2].ConvertedType = common.ToPtr(format.ConvertedType_MAP)
		})
		require.JSONEq(t, `[{"l":[{"a":1,"b":null},{},{"c":2}]},{"l":null},{"l":[]}]`, readJSON(t, data))
	})
}

// parquet-testing's shredded_variant cases, compared by VARIANT type as well as value.
func TestRead_ShreddedVariantCases(t *testing.T) {
	const dir = "../../build/testdata/shredded_variant"
	raw, err := os.ReadFile(filepath.Join(dir, "cases.json"))
	require.NoError(t, err)
	var cases []struct {
		Number       int       `json:"case_number"`
		Test         string    `json:"test"`
		ParquetFile  string    `json:"parquet_file"`
		VariantFile  *string   `json:"variant_file"`
		VariantFiles []*string `json:"variant_files"`
		ErrorMessage string    `json:"error_message"`
	}
	require.NoError(t, json.Unmarshal(raw, &cases))

	// Each case this reader still reads otherwise, with how. The spec lets readers assume valid
	// data, so the conflicts other readers refuse are read instead.
	differs := map[int]string{
		2:   "an empty shredded array reads as [null]",
		40:  "a value beside a shredded array element is read, not refused",
		42:  "a value beside a shredded primitive is read, not refused",
		43:  "a field shredded as a VARIANT null is dropped, and one the value repeats is kept",
		45:  "a scalar or object kept in value beside a shredded array is wrapped in an array",
		46:  "a field shredded as a VARIANT null is dropped",
		87:  "a non-object value beside shredded fields is read, not refused",
		125: "a field shredded as a VARIANT null is dropped",
		126: "a DATE in a partially shredded object's value becomes a string",
		128: "a non-object value beside an empty shredded object is read, not refused",
		130: "an empty shredded object reads as a VARIANT null",
		134: "a field shredded as a VARIANT null is dropped, and a DATE in the value becomes a string",
		135: "a null shredded array reads as [null]",
		136: "a nested shredded array is flattened, its empty inner array read as a null element",
	}
	ctx := context.Background()
	for _, c := range cases {
		if c.ParquetFile == "" {
			continue
		}
		t.Run(fmt.Sprintf("%03d_%s", c.Number, c.Test), func(t *testing.T) {
			if c.VariantFile != nil {
				c.VariantFiles = []*string{c.VariantFile}
			}
			want := expectedShreddedVariants(t, dir, c.VariantFiles)
			// A struct schema reads a case as the file's own schema does.
			for name, structSchema := range map[string]bool{"file_schema": false, "struct_schema": true} {
				t.Run(name, func(t *testing.T) {
					got, readErr := readShreddedVariants(ctx, filepath.Join(dir, c.ParquetFile), structSchema)
					// A listed case still reads, only differently, so a new error or a fix both fail here.
					if how, ok := differs[c.Number]; ok {
						require.NoError(t, readErr, "reads differently now, so update differs (%s)", how)
						if c.ErrorMessage == "" {
							require.NotEqual(t, want, got, "now reads as expected, so drop it from differs (%s)", how)
						}
						return
					}
					if c.ErrorMessage != "" {
						require.ErrorContains(t, readErr, "is not a type a shredded VARIANT can use", c.ErrorMessage)
						return
					}
					require.NoError(t, readErr)
					require.Equal(t, want, got)
				})
			}
		})
	}
}

// expectedShreddedVariants returns the shape of each expected VARIANT file, nil where a row's VARIANT is null.
func expectedShreddedVariants(t *testing.T, dir string, names []*string) []any {
	var want []any
	for _, name := range names {
		if name == nil {
			want = append(want, nil)
			continue
		}
		bin, err := os.ReadFile(filepath.Join(dir, *name))
		require.NoError(t, err)
		split := variantMetadataLen(bin)
		shape, err := variantShape(types.Variant{Metadata: bin[:split], Value: bin[split:]})
		require.NoError(t, err)
		want = append(want, shape)
	}
	return want
}

// shreddedRow and requiredShreddedRow hold a case's columns, as the struct of a Reader[T] would.
type (
	shreddedRow struct {
		Id  int32          `parquet:"name=id, type=INT32"`
		Var *types.Variant `parquet:"name=var, type=VARIANT"`
	}
	requiredShreddedRow struct {
		Id  int32         `parquet:"name=id, type=INT32"`
		Var types.Variant `parquet:"name=var, type=VARIANT"`
	}
)

// readShreddedVariants returns the shape of each row's var column, nil where it is null, read with the file's schema or a struct's.
func readShreddedVariants(ctx context.Context, path string, structSchema bool) ([]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	open := func(obj any) (*ParquetReader, error) {
		return NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), obj, WithNP(1))
	}
	pr, err := open(nil)
	if err != nil {
		return nil, err
	}
	read := func(pr *ParquetReader) ([]*types.Variant, error) {
		return readShreddedRows(ctx, pr, func(r *shreddedRow) *types.Variant { return r.Var })
	}
	if structSchema {
		file := pr.fileSchemaHandler()
		index, ok := file.MapIndex[common.PathToStr([]string{file.GetRootInName(), "Var"})]
		if err := pr.ReadStop(ctx); err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%s has no var column", path)
		}
		// A struct's VARIANT field must have the file's repetition.
		var obj any = new(shreddedRow)
		if file.SchemaElements[index].GetRepetitionType() == format.FieldRepetitionType_REQUIRED {
			obj = new(requiredShreddedRow)
			read = func(pr *ParquetReader) ([]*types.Variant, error) {
				return readShreddedRows(ctx, pr, func(r *requiredShreddedRow) *types.Variant { return &r.Var })
			}
		}
		if pr, err = open(obj); err != nil {
			return nil, err
		}
	}
	vars, err := read(pr)
	if err != nil {
		return nil, err
	}
	shapes := make([]any, len(vars))
	for i, v := range vars {
		if v == nil {
			continue
		}
		if shapes[i], err = variantShape(*v); err != nil {
			return nil, err
		}
	}
	return shapes, nil
}

// readShreddedRows reads every row of pr as a T and returns the VARIANT each holds.
func readShreddedRows[T any](ctx context.Context, pr *ParquetReader, variant func(*T) *types.Variant) ([]*types.Variant, error) {
	rows := make([]T, pr.GetNumRows())
	if err := errors.Join(pr.Read(ctx, &rows), pr.ReadStop(ctx)); err != nil {
		return nil, err
	}
	vars := make([]*types.Variant, len(rows))
	for i := range rows {
		vars[i] = variant(&rows[i])
	}
	return vars, nil
}

// variantShape decodes v with each scalar as its encoded bytes, so a DATE never equals its date string.
func variantShape(v types.Variant) (any, error) {
	decoded, err := types.DecodeVariantScalars(v)
	if err != nil {
		return nil, err
	}
	var shape func(any) any
	shape = func(v any) any {
		switch x := v.(type) {
		case map[string]any:
			out := make(map[string]any, len(x))
			for k, e := range x {
				out[k] = shape(e)
			}
			return out
		case []any:
			out := make([]any, len(x))
			for i, e := range x {
				out[i] = shape(e)
			}
			return out
		case types.Variant:
			// A short string and a long one are the same string.
			if x.Value[0]&3 == 1 {
				return "string " + string(x.Value[1:])
			}
			if x.Value[0] == 16<<2 {
				return "string " + string(x.Value[5:])
			}
			return fmt.Sprintf("% x", x.Value)
		}
		return v
	}
	return shape(decoded), nil
}

// variantMetadataLen returns the length of the VARIANT metadata that starts b.
func variantMetadataLen(b []byte) int {
	size := int(b[0]>>6) + 1
	at := func(pos int) int {
		n := 0
		for i := range size {
			n |= int(b[pos+i]) << (8 * i)
		}
		return n
	}
	count := at(1)
	return 1 + size + (count+1)*size + at(1+size+count*size)
}

// Written by testdata/pyarrow_flba_delta_byte_array.py: DELTA_BYTE_ARRAY on every column, with data
// page versions 1.0 and 2.0.
const pyarrowFLBADeltaByteArrayV1 = "" +
	"UEFSMRUAFZwBFZwBLBUKFQ4VBhUGHDYAKBABI0VniavN7wAAAAAAAAAEGBABI0VniavN7wAAAAAAAAAAEREAAAACAAAACgGAAQQF" +
	"AAAEAAAADwAAAAAAAAAAAAAAAAAAAIABBAUgHQQAAADw/wAAAAAAAAAAAAAAAAAAASNFZ4mrze8AAAAAAAAAAAECAwQVABV2FXYs" +
	"FQoVDhUGFQYcNgIoBHhiY2QYBGFiY2QREQAAAAIAAAADG4ABBAQABQMAAADGAQAAAAAAAAAAAACAAQQECAcDAAAAOQAAAAAAAAAA" +
	"AAAAYWJjZGV4YmNkFQAVfhV+LBUKFQ4VBhUGHBgFAAABhp8YBf////44FgAoBQAAAYafGAX////+OBERAAAAAgAAAAoBgAEEBQAA" +
	"AgAAACAAAAAAAAAAgAEEBQoDAgAAAIoAAAAAAAAAAAAAAHv////+OAAAAAB8AYafAAAAFQQZTDUAGAZzY2hlbWEVBgAVDhUgFQIY" +
	"AXVs7AAAABUOFQgVAhgBZgAVDhUKFQIYAWQlChUEFRQsXBUEFRQAAAAWChkcGTwmABwVDhklBg4ZGAF1FQAWChaWAhaWAiYIPDYA" +
	"KBABI0VniavN7wAAAAAAAAAEGBABI0VniavN7wAAAAAAAAAAEREAGRwVABUOFQIAPCkGGSYACgAAACYAHBUOGSUGDhkYAWYVABYK" +
	"FrwBFrwBJp4CPDYCKAR4YmNkGARhYmNkEREAGRwVABUOFQIAPCkGGSYCCAAAACYAHBUOGSUGDhkYAWQVABYKFuQBFuQBJtoDPBgF" +
	"AAABhp8YBf////44FgAoBQAAAYafGAX////+OBERABkcFQAVDhUCADwpBhkmAAoAAAAWtgUWCiYIFrYFACggcGFycXVldC1jcHAt" +
	"YXJyb3cgdmVyc2lvbiAyNi4wLjEZPBwAABwAABwAAABkAQAAUEFSMQ=="

const pyarrowFLBADeltaByteArrayV2 = "" +
	"UEFSMRUGFZQBFZQBXBUKFQAVChUOFQQVABIcNgAoEAEjRWeJq83vAAAAAAAAAAQYEAEjRWeJq83vAAAAAAAAAAAREQAAAAoBgAEE" +
	"BQAABAAAAA8AAAAAAAAAAAAAAAAAAACAAQQFIB0EAAAA8P8AAAAAAAAAAAAAAAAAAAEjRWeJq83vAAAAAAAAAAABAgMEFQYVbhVu" +
	"XBUKFQIVChUOFQQVABIcNgIoBHhiY2QYBGFiY2QREQAAAAMbgAEEBAAFAwAAAMYBAAAAAAAAAAAAAIABBAQIBwMAAAA5AAAAAAAA" +
	"AAAAAABhYmNkZXhiY2QVBhV2FXZcFQoVABUKFQ4VBBUAEhwYBQAAAYafGAX////+OBYAKAUAAAGGnxgF/////jgREQAAAAoBgAEE" +
	"BQAAAgAAACAAAAAAAAAAgAEEBQoDAgAAAIoAAAAAAAAAAAAAAHv////+OAAAAAB8AYafAAAAFQQZTDUAGAZzY2hlbWEVBgAVDhUg" +
	"FQIYAXVs7AAAABUOFQgVAhgBZgAVDhUKFQIYAWQlChUEFRQsXBUEFRQAAAAWChkcGTwmABwVDhklBg4ZGAF1FQAWChaYAhaYAiYI" +
	"PDYAKBABI0VniavN7wAAAAAAAAAEGBABI0VniavN7wAAAAAAAAAAEREAGRwVABUOFQIAPCkGGSYACgAAACYAHBUOGSUGDhkYAWYV" +
	"ABYKFr4BFr4BJqACPDYCKAR4YmNkGARhYmNkEREAGRwVABUOFQIAPCkGGSYCCAAAACYAHBUOGSUGDhkYAWQVABYKFuYBFuYBJt4D" +
	"PBgFAAABhp8YBf////44FgAoBQAAAYafGAX////+OBERABkcFQAVDhUCADwpBhkmAAoAAAAWvAUWCiYIFrwFACggcGFycXVldC1j" +
	"cHAtYXJyb3cgdmVyc2lvbiAyNi4wLjEZPBwAABwAABwAAABkAQAAUEFSMQ=="

// Files from other writers; parquet-testing has no FIXED_LEN_BYTE_ARRAY column with DELTA_BYTE_ARRAY.
var fixedLenByteArrayDeltaByteArrayFiles = map[string]struct {
	data     string
	pageType format.PageType
}{
	"pyarrow-v1": {pyarrowFLBADeltaByteArrayV1, format.PageType_DATA_PAGE},
	"pyarrow-v2": {pyarrowFLBADeltaByteArrayV2, format.PageType_DATA_PAGE_V2},
}

func TestRead_FixedLenByteArrayDeltaByteArray(t *testing.T) {
	for name, tc := range fixedLenByteArrayDeltaByteArrayFiles {
		t.Run(name, func(t *testing.T) {
			data, err := base64.StdEncoding.DecodeString(tc.data)
			require.NoError(t, err)

			ctx := context.Background()
			pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil)
			require.NoError(t, err)
			for i, col := range pr.Footer.RowGroups[0].Columns {
				require.Equal(t, format.Type_FIXED_LEN_BYTE_ARRAY, col.MetaData.Type)
				require.Contains(t, col.MetaData.Encodings, format.Encoding_DELTA_BYTE_ARRAY)
				header, err := pr.GetFirstDataPageHeader(context.Background(), 0, i)
				require.NoError(t, err)
				require.Equal(t, tc.pageType, header.PageType)
				require.Equal(t, format.Encoding_DELTA_BYTE_ARRAY, header.Encoding)
			}
			got, err := pr.ReadByNumber(ctx, int(pr.GetNumRows()))
			require.NoError(t, err)
			friendly, err := ConvertToJSONFriendly(got, pr.SchemaHandler)
			require.NoError(t, err)
			raw, err := json.Marshal(friendly)
			require.NoError(t, err)
			require.JSONEq(t, `[
				{"u":"01234567-89ab-cdef-0000-000000000000","f":"YWJjZA==","d":1.23},
				{"u":"01234567-89ab-cdef-0000-000000000001","f":"YWJjZQ==","d":-4.56},
				{"u":"01234567-89ab-cdef-0000-000000000002","f":null,"d":1.24},
				{"u":"01234567-89ab-cdef-0000-000000000003","f":"eGJjZA==","d":999.99},
				{"u":"01234567-89ab-cdef-0000-000000000004","f":"eGJjZA==","d":0}
			]`, string(raw))
		})
	}
}

func TestRead_FixedLenByteArrayDeltaByteArrayWidthMismatch(t *testing.T) {
	for name, tc := range fixedLenByteArrayDeltaByteArrayFiles {
		t.Run(name, func(t *testing.T) {
			data, err := base64.StdEncoding.DecodeString(tc.data)
			require.NoError(t, err)
			ctx := context.Background()
			pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), nil)
			require.NoError(t, err)

			// Declare f as 3 bytes wide while its pages still hold 4-byte values.
			footer := pr.Footer
			for _, se := range footer.Schema {
				if se.Name == "f" {
					se.TypeLength = common.ToPtr(int32(3))
				}
			}
			ts := thrift.NewTSerializer()
			ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
			footerBytes, err := ts.Write(ctx, footer)
			require.NoError(t, err)
			oldLen := binary.LittleEndian.Uint32(data[len(data)-8:])
			patched := append([]byte{}, data[:len(data)-8-int(oldLen)]...)
			patched = append(patched, footerBytes...)
			patched = binary.LittleEndian.AppendUint32(patched, uint32(len(footerBytes)))
			patched = append(patched, "PAR1"...)

			pr, err = NewParquetReader(ctx, bytes.NewReader(patched), int64(len(patched)), nil)
			require.NoError(t, err)
			_, err = pr.ReadByNumber(ctx, int(pr.GetNumRows()))
			require.ErrorContains(t, err, "column f:")
			require.NotContains(t, err.Error(), "column [f]")
			require.ErrorContains(t, err, "byte array of length 4 does not match column length 3")

			pr, err = NewParquetReader(ctx, bytes.NewReader(patched), int64(len(patched)), nil)
			require.NoError(t, err)
			path := common.PathToStr([]string{pr.SchemaHandler.GetRootExName(), "f"})
			_, _, _, err = pr.ReadColumnByPath(ctx, path, pr.GetNumRows())
			require.ErrorContains(t, err, "read rows f:")
			require.NotContains(t, err.Error(), "column [f]")
			require.ErrorContains(t, err, "byte array of length 4 does not match column length 3")
		})
	}
}

func TestDeltaByteArrayRoundTrip(t *testing.T) {
	type record struct {
		Uuid    []byte   `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, encoding=DELTA_BYTE_ARRAY"`
		Decimal []byte   `parquet:"name=decimal, type=FIXED_LEN_BYTE_ARRAY, length=5, logicaltype=DECIMAL, logicaltype.precision=10, logicaltype.scale=2, encoding=DELTA_BYTE_ARRAY"`
		Fixed   *[]byte  `parquet:"name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=4, repetitiontype=OPTIONAL, encoding=DELTA_BYTE_ARRAY"`
		Tags    [][]byte `parquet:"name=tags, type=FIXED_LEN_BYTE_ARRAY, length=2, repetitiontype=REPEATED, encoding=DELTA_BYTE_ARRAY"`
		Raw     []byte   `parquet:"name=raw, type=FIXED_LEN_BYTE_ARRAY, length=3, encoding=DELTA_BYTE_ARRAY"`
		Binary  []byte   `parquet:"name=binary, type=BYTE_ARRAY, encoding=DELTA_BYTE_ARRAY"`
	}
	records := make([]record, 300)
	for i := range records {
		// Consecutive rows share values, so pages hold full-prefix entries with empty suffixes.
		r := record{
			Uuid:    binary.BigEndian.AppendUint64([]byte("\x01\x23\x45\x67\x89\xab\xcd\xef"), uint64(i/2)),
			Decimal: types.StrIntToBinary(strconv.Itoa(i/3*37-5000), "BigEndian", 5, true),
			Raw:     []byte{0x00, 0xff, byte(i / 4)},
			Binary:  []byte(strings.Repeat("\xfe", i%5)),
		}
		if i%7 != 0 {
			r.Fixed = common.ToPtr(fmt.Appendf(nil, "x%03d", i/3%50))
		}
		for j := range i % 3 {
			r.Tags = append(r.Tags, fmt.Appendf(nil, "t%d", (i+j)%4))
		}
		records[i] = r
	}

	for _, version := range []int32{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			pw, err := writer.NewParquetWriter(ctx, &out, new(record), writer.WithNP(1), writer.WithDataPageVersion(version), writer.WithPageSize(1024))
			require.NoError(t, err)
			for _, r := range records {
				require.NoError(t, pw.Write(ctx, r))
			}
			require.NoError(t, pw.WriteStop(ctx))

			pr, err := NewParquetReader(ctx, bytes.NewReader(out.Bytes()), int64(len(out.Bytes())), new(record), WithNP(1))
			require.NoError(t, err)
			pageType := map[int32]format.PageType{1: format.PageType_DATA_PAGE, 2: format.PageType_DATA_PAGE_V2}[version]
			for i, col := range pr.Footer.RowGroups[0].Columns {
				require.Equal(t, []format.Encoding{format.Encoding_RLE, format.Encoding_DELTA_BYTE_ARRAY}, col.MetaData.Encodings)
				header, err := pr.GetFirstDataPageHeader(context.Background(), 0, i)
				require.NoError(t, err)
				require.Equal(t, pageType, header.PageType)
			}
			got := make([]record, len(records))
			require.NoError(t, pr.Read(ctx, &got))
			require.Equal(t, records, got)
			require.NoError(t, pr.ReadStop(ctx))
		})
	}
}

func TestReadListWithRepeatedElementField(t *testing.T) {
	// v (LIST) > repeated list > repeated element: the spec reads list as the element itself.
	type record struct {
		V struct {
			List []struct {
				Element []int32 `parquet:"name=element, type=INT32, repetitiontype=REPEATED"`
			} `parquet:"name=list, repetitiontype=REPEATED"`
		} `parquet:"name=v"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(record), writer.WithNP(1))
	require.NoError(t, err)
	var row record
	row.V.List = append(row.V.List, struct {
		Element []int32 `parquet:"name=element, type=INT32, repetitiontype=REPEATED"`
	}{Element: []int32{1, 2}}, struct {
		Element []int32 `parquet:"name=element, type=INT32, repetitiontype=REPEATED"`
	}{Element: []int32{3}})
	require.NoError(t, pw.Write(context.Background(), row))
	require.NoError(t, pw.WriteStop(context.Background()))

	// The writer leaves a struct group unannotated, so mark v as a LIST in the footer.
	data := rewriteFooter(t, buf.Bytes(), func(footer *format.FileMetaData) {
		footer.Schema[1].ConvertedType = common.ToPtr(format.ConvertedType_LIST)
		footer.Schema[1].LogicalType = &format.LogicalType{LIST: format.NewListType()}
	})

	pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
	got, err := pr.ReadByNumber(context.Background(), 1)
	require.NoError(t, err)
	friendly, err := ConvertToJSONFriendly(got, pr.SchemaHandler)
	require.NoError(t, err)
	jsonBytes, err := json.Marshal(friendly)
	require.NoError(t, err)
	require.JSONEq(t, `[{"v":[{"element":[1,2]},{"element":[3]}]}]`, string(jsonBytes))
}

func TestReadMapAnnotatedByLogicalTypeOnly(t *testing.T) {
	type record struct {
		M map[string]int32 `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(record), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), record{M: map[string]int32{"a": 1}}))
	require.NoError(t, pw.WriteStop(context.Background()))

	// converted_type is optional, so a writer may annotate the MAP with only its logical type.
	data := rewriteFooter(t, buf.Bytes(), func(footer *format.FileMetaData) {
		for _, element := range footer.Schema {
			if element.GetConvertedType() == format.ConvertedType_MAP {
				element.ConvertedType = nil
				element.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
			}
		}
	})

	pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
	got, err := pr.ReadByNumber(context.Background(), 1)
	require.NoError(t, err)
	jsonBytes, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, `[{"m":{"a":1}}]`, string(jsonBytes))
}

func TestReadOptionalGroupWithVariant(t *testing.T) {
	type inner struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type group struct {
		Number int32  `parquet:"name=number, type=INT32"`
		Inner  *inner `parquet:"name=inner"`
	}
	type row struct {
		G *group `parquet:"name=g"`
	}
	rows := []row{{}, {G: &group{Number: 7}}, {G: &group{Inner: &inner{}}}, {G: &group{Inner: &inner{V: "hello"}}}}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(t.Context(), &buf, new(row))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.Write(t.Context(), r))
	}
	require.NoError(t, pw.WriteStop(t.Context()))

	t.Run("full", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		got := make([]row, len(rows))
		require.NoError(t, pr.Read(t.Context(), &got))
		require.Equal(t, rows, got)
	})
}

type (
	namedBool    bool
	namedInt32   int32
	namedInt64   int64
	namedFloat32 float32
	namedFloat64 float64
	namedString  string
	namedBytes   []byte
)

// namedTypeOf maps each built-in a column can hold to a type defined from it.
var namedTypeOf = map[reflect.Type]reflect.Type{
	reflect.TypeFor[bool]():    reflect.TypeFor[namedBool](),
	reflect.TypeFor[int32]():   reflect.TypeFor[namedInt32](),
	reflect.TypeFor[int64]():   reflect.TypeFor[namedInt64](),
	reflect.TypeFor[float32](): reflect.TypeFor[namedFloat32](),
	reflect.TypeFor[float64](): reflect.TypeFor[namedFloat64](),
	reflect.TypeFor[string]():  reflect.TypeFor[namedString](),
	reflect.TypeFor[[]byte]():  reflect.TypeFor[namedBytes](),
}

// withNamedTypes rebuilds t with every built-in replaced by its named type, keeping the tags.
func withNamedTypes(t reflect.Type) reflect.Type {
	if n, ok := namedTypeOf[t]; ok {
		return n
	}
	switch t.Kind() {
	case reflect.Pointer:
		return reflect.PointerTo(withNamedTypes(t.Elem()))
	case reflect.Slice:
		return reflect.SliceOf(withNamedTypes(t.Elem()))
	case reflect.Map:
		return reflect.MapOf(withNamedTypes(t.Key()), withNamedTypes(t.Elem()))
	case reflect.Struct:
		fields := make([]reflect.StructField, t.NumField())
		for i := range fields {
			fields[i] = t.Field(i)
			fields[i].Type = withNamedTypes(fields[i].Type)
		}
		return reflect.StructOf(fields)
	}
	return t
}

// convertDeep copies src into dt, the type withNamedTypes built from src's.
func convertDeep(src reflect.Value, dt reflect.Type) reflect.Value {
	switch src.Kind() {
	case reflect.Pointer:
		if src.IsNil() {
			return reflect.Zero(dt)
		}
		p := reflect.New(dt.Elem())
		p.Elem().Set(convertDeep(src.Elem(), dt.Elem()))
		return p
	case reflect.Slice:
		if src.Type().Elem().Kind() == reflect.Uint8 {
			return src.Convert(dt)
		}
		if src.IsNil() {
			return reflect.Zero(dt)
		}
		s := reflect.MakeSlice(dt, src.Len(), src.Len())
		for i := range src.Len() {
			s.Index(i).Set(convertDeep(src.Index(i), dt.Elem()))
		}
		return s
	case reflect.Map:
		m := reflect.MakeMap(dt)
		for iter := src.MapRange(); iter.Next(); {
			m.SetMapIndex(convertDeep(iter.Key(), dt.Key()), convertDeep(iter.Value(), dt.Elem()))
		}
		return m
	case reflect.Struct:
		s := reflect.New(dt).Elem()
		for i := range src.NumField() {
			s.Field(i).Set(convertDeep(src.Field(i), dt.Field(i).Type))
		}
		return s
	}
	return src.Convert(dt)
}

type namedParityInner struct {
	Dec int32  `parquet:"name=dec, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
	Txt string `parquet:"name=txt, type=BYTE_ARRAY, convertedtype=UTF8"`
}

// namedParityRow has a column per physical type and annotation family, primitives before OptDec.
type namedParityRow struct {
	Bool     bool    `parquet:"name=bool, type=BOOLEAN, bloomfilter=true"`
	I32      int32   `parquet:"name=i32, type=INT32, bloomfilter=true"`
	I32Dec   int32   `parquet:"name=i32dec, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
	I32DecL  int32   `parquet:"name=i32decl, type=INT32, logicaltype=DECIMAL, logicaltype.precision=9, logicaltype.scale=2"`
	Date     int32   `parquet:"name=date, type=INT32, convertedtype=DATE"`
	TimeMs   int32   `parquet:"name=timems, type=INT32, convertedtype=TIME_MILLIS"`
	TimeMsL  int32   `parquet:"name=timemsl, type=INT32, logicaltype=TIME, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS"`
	Int8     int32   `parquet:"name=int8, type=INT32, convertedtype=INT_8"`
	Uint16   int32   `parquet:"name=uint16, type=INT32, convertedtype=UINT_16"`
	Uint32   int32   `parquet:"name=uint32, type=INT32, convertedtype=UINT_32"`
	U8L      int32   `parquet:"name=u8l, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=8, logicaltype.issigned=false"`
	I64      int64   `parquet:"name=i64, type=INT64, bloomfilter=true"`
	I64Dec   int64   `parquet:"name=i64dec, type=INT64, convertedtype=DECIMAL, precision=18, scale=2"`
	TimeUs   int64   `parquet:"name=timeus, type=INT64, convertedtype=TIME_MICROS"`
	TimeNsL  int64   `parquet:"name=timensl, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS"`
	TsMs     int64   `parquet:"name=tsms, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
	TsNsL    int64   `parquet:"name=tsnsl, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=true, logicaltype.unit=NANOS"`
	Uint64   int64   `parquet:"name=uint64, type=INT64, convertedtype=UINT_64"`
	Int96    []byte  `parquet:"name=int96, type=INT96"`
	F32      float32 `parquet:"name=f32, type=FLOAT, bloomfilter=true"`
	F64      float64 `parquet:"name=f64, type=DOUBLE"`
	F64Inf   float64 `parquet:"name=f64inf, type=DOUBLE"`
	BA       []byte  `parquet:"name=ba, type=BYTE_ARRAY, bloomfilter=true"`
	BABytes  []byte  `parquet:"name=babytes, type=BYTE_ARRAY"`
	UTF8     string  `parquet:"name=utf8, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Enum     []byte  `parquet:"name=enum, type=BYTE_ARRAY, convertedtype=ENUM"`
	JSON     []byte  `parquet:"name=json, type=BYTE_ARRAY, convertedtype=JSON"`
	BADec    []byte  `parquet:"name=badec, type=BYTE_ARRAY, convertedtype=DECIMAL, precision=20, scale=2"`
	FDec     []byte  `parquet:"name=fdec, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, precision=10, scale=2, length=12"`
	UUID     []byte  `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"`
	F16      []byte  `parquet:"name=f16, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16"`
	Interval []byte  `parquet:"name=interval, type=FIXED_LEN_BYTE_ARRAY, convertedtype=INTERVAL, length=12"`
	Geom     []byte  `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"`
	Geog     []byte  `parquet:"name=geog, type=BYTE_ARRAY, logicaltype=GEOGRAPHY"`
	FLBA     []byte  `parquet:"name=flba, type=FIXED_LEN_BYTE_ARRAY, length=4"`

	OptDec  *int32             `parquet:"name=optdec, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
	OptNil  *int64             `parquet:"name=optnil, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
	ListDec []int32            `parquet:"name=listdec, type=LIST, valuetype=INT32, valueconvertedtype=DECIMAL, valueprecision=9, valuescale=2"`
	ListStr []string           `parquet:"name=liststr, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	Rep     []int64            `parquet:"name=rep, type=INT64, convertedtype=TIMESTAMP_MICROS, repetitiontype=REPEATED"`
	Map     map[string]int32   `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, valueconvertedtype=DECIMAL, valueprecision=9, valuescale=2"`
	Nested  namedParityInner   `parquet:"name=nested"`
	NestedL []namedParityInner `parquet:"name=nestedl, type=LIST"`
}

// TestRoundTrip_NamedTypesMatchBuiltins checks that types defined from built-ins write, read and render as the built-ins do.
func TestRoundTrip_NamedTypesMatchBuiltins(t *testing.T) {
	pointWKB := []byte{1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0x40}
	int96 := "\x00\x60\xfd\x4b\x32\x29\x00\x00\x59\x68\x25\x00"
	fdec := []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0}
	interval := []byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0}
	dec := int32(256)
	builtinRows := []namedParityRow{
		{
			Bool: true, I32: 7, I32Dec: 256, I32DecL: -256, Date: 19723, TimeMs: 3723004, TimeMsL: 3723004,
			Int8: -5, Uint16: 60000, Uint32: -1, U8L: 255,
			I64: 9, I64Dec: -12345, TimeUs: 3723004005, TimeNsL: 3723004005006,
			TsMs: 1700000000123, TsNsL: 1700000000123456789, Uint64: -1,
			Int96: []byte(int96), F32: 1.5, F64: -2.25, F64Inf: math.Inf(1),
			BA: []byte("raw\xff"), BABytes: []byte{0, 1, 2}, UTF8: "héllo", Enum: []byte("RED"), JSON: []byte(`{"a":1}`),
			BADec: []byte("\x01\x00"), FDec: fdec, UUID: []byte("0123456789abcdef"), F16: []byte("\x00\x3c"), Interval: interval,
			Geom: pointWKB, Geog: pointWKB, FLBA: []byte("abcd"),
			OptDec: &dec, ListDec: []int32{1, 256}, ListStr: []string{"a", "b"}, Rep: []int64{1, 2},
			Map: map[string]int32{"k": 256}, Nested: namedParityInner{Dec: 256, Txt: "in"},
			NestedL: []namedParityInner{{Dec: 1, Txt: "x"}},
		},
		// Distinct values make the statistics and bloom filters depend on more than one row.
		{I32: 8, I64: 10, F32: 2.5, BA: []byte("b"), Int96: []byte(int96), FDec: fdec, UUID: []byte("fedcba9876543210"), F16: []byte("\x00\xbc"), Interval: interval, FLBA: []byte("wxyz")},
	}
	namedRowType := withNamedTypes(reflect.TypeFor[namedParityRow]())
	builtinAny := make([]any, len(builtinRows))
	namedRows := make([]any, len(builtinRows))
	for i, row := range builtinRows {
		builtinAny[i] = row
		namedRows[i] = convertDeep(reflect.ValueOf(row), namedRowType).Interface()
	}

	writeRows := func(obj any, rows []any) []byte {
		fw := &bytes.Buffer{}
		pw, err := writer.NewParquetWriter(t.Context(), fw, obj)
		require.NoError(t, err)
		for _, row := range rows {
			require.NoError(t, pw.Write(t.Context(), row))
		}
		require.NoError(t, pw.WriteStop(t.Context()))
		return fw.Bytes()
	}
	builtinFile := writeRows(new(namedParityRow), builtinAny)
	namedFile := writeRows(reflect.New(namedRowType).Interface(), namedRows)

	t.Run("write", func(t *testing.T) {
		// Byte equality covers values, statistics, dictionaries and bloom filters at once.
		require.Equal(t, builtinFile, namedFile)
	})

	t.Run("read", func(t *testing.T) {
		readRows := func(file []byte, obj any, rowType reflect.Type) reflect.Value {
			pr, err := NewParquetReader(t.Context(), bytes.NewReader(file), int64(len(file)), obj)
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()
			rows := reflect.New(reflect.SliceOf(rowType))
			rows.Elem().Set(reflect.MakeSlice(reflect.SliceOf(rowType), len(namedRows), len(namedRows)))
			require.NoError(t, pr.Read(t.Context(), rows.Interface()))
			return rows.Elem()
		}
		// The built-in read is the reference: an absent list reads back empty for both.
		want := readRows(builtinFile, new(namedParityRow), reflect.TypeFor[namedParityRow]())
		got := readRows(namedFile, reflect.New(namedRowType).Interface(), namedRowType)
		for i := range namedRows {
			require.Equal(t, convertDeep(want.Index(i), namedRowType).Interface(), got.Index(i).Interface())
		}
	})

	sh, err := schema.NewSchemaHandlerFromStruct(new(namedParityRow))
	require.NoError(t, err)
	requireSameRendering := func(t *testing.T, want, got any, wantErr, gotErr error, msg string) {
		t.Helper()
		require.Equal(t, fmt.Sprint(wantErr), fmt.Sprint(gotErr), msg)
		wantJSON, err := json.Marshal(want)
		require.NoError(t, err)
		gotJSON, err := json.Marshal(got)
		require.NoError(t, err)
		require.JSONEq(t, string(wantJSON), string(gotJSON), msg)
	}

	t.Run("convert to JSON friendly", func(t *testing.T) {
		for _, enforceUTF8 := range []bool{false, true} {
			for i := range builtinRows {
				want, wantErr := ConvertToJSONFriendly(builtinAny[i], sh, WithEnforceUTF8(enforceUTF8))
				got, gotErr := ConvertToJSONFriendly(namedRows[i], sh, WithEnforceUTF8(enforceUTF8))
				requireSameRendering(t, want, got, wantErr, gotErr, fmt.Sprintf("row %d, enforceUTF8=%v", i, enforceUTF8))
			}
		}
	})

	t.Run("convert value", func(t *testing.T) {
		builtin, named := reflect.ValueOf(builtinRows[0]), reflect.ValueOf(namedRows[0])
		for i := range builtin.NumField() {
			field := builtin.Type().Field(i)
			if field.Name == "OptDec" {
				break
			}
			index, ok := sh.MapIndex[common.ParGoRootInName+common.ParGoPathDelimiter+field.Name]
			require.True(t, ok, field.Name)
			for _, mode := range []types.ValueMode{types.ValueModeInterpreted, types.ValueModeRaw} {
				opt := types.WithValueMode(mode)
				want, wantErr := types.ConvertValue(builtin.Field(i).Interface(), sh.SchemaElements[index], opt)
				got, gotErr := types.ConvertValue(named.Field(i).Interface(), sh.SchemaElements[index], opt)
				requireSameRendering(t, want, got, wantErr, gotErr, fmt.Sprintf("%s, %v", field.Name, mode))
			}
		}
	})
}

// integerKindRow holds each column in its physical type; TestRoundTrip_IntegerKindsMatchColumnTypes rebuilds it with other kinds.
type integerKindRow struct {
	I8   int32 `parquet:"name=i8, type=INT32, convertedtype=INT_8"`
	I16  int32 `parquet:"name=i16, type=INT32, convertedtype=DECIMAL, precision=4, scale=2"`
	U8   int32 `parquet:"name=u8, type=INT32, convertedtype=UINT_8"`
	U16  int32 `parquet:"name=u16, type=INT32, logicaltype=DATE"`
	U32  int32 `parquet:"name=u32, type=INT32, convertedtype=UINT_32"`
	I64  int32 `parquet:"name=i64, type=INT32, convertedtype=TIME_MILLIS"`
	I32  int64 `parquet:"name=i32, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
	U64  int64 `parquet:"name=u64, type=INT64, convertedtype=UINT_64"`
	U32W int64 `parquet:"name=u32w, type=INT64, convertedtype=DECIMAL, precision=18, scale=2"`
}

// TestRoundTrip_IntegerKindsMatchColumnTypes checks that fixed-size integers of other kinds write, read and render as the column's own type.
func TestRoundTrip_IntegerKindsMatchColumnTypes(t *testing.T) {
	kinds := []reflect.Type{
		reflect.TypeFor[int8](), reflect.TypeFor[int16](), reflect.TypeFor[uint8](), reflect.TypeFor[uint16](), reflect.TypeFor[uint32](),
		reflect.TypeFor[int64](), reflect.TypeFor[int32](), reflect.TypeFor[uint64](), reflect.TypeFor[uint32](),
	}
	columnType := reflect.TypeFor[integerKindRow]()
	fields := make([]reflect.StructField, columnType.NumField())
	for i := range fields {
		fields[i] = columnType.Field(i)
		fields[i].Type = kinds[i]
	}
	kindType := reflect.StructOf(fields)

	columnRows := []integerKindRow{
		{I8: -5, I16: -1234, U8: 200, U16: 19723, U32: -1, I64: 3723004, I32: 7, U64: -1, U32W: 256},
		{I8: 127, I16: 9999, U8: 0, U16: 0, U32: 1 << 30, I64: 0, I32: -7, U64: 1 << 40, U32W: 0},
	}
	columnAny := make([]any, len(columnRows))
	kindAny := make([]any, len(columnRows))
	for i, row := range columnRows {
		columnAny[i] = row
		src, dst := reflect.ValueOf(row), reflect.New(kindType).Elem()
		for f := range fields {
			// Convert keeps the bit pattern, so -1 at UINT_32 becomes the uint32 it stands for.
			dst.Field(f).Set(src.Field(f).Convert(kinds[f]))
		}
		kindAny[i] = dst.Interface()
	}

	writeRows := func(obj any, rows []any) []byte {
		fw := &bytes.Buffer{}
		pw, err := writer.NewParquetWriter(t.Context(), fw, obj)
		require.NoError(t, err)
		for _, row := range rows {
			require.NoError(t, pw.Write(t.Context(), row))
		}
		require.NoError(t, pw.WriteStop(t.Context()))
		return fw.Bytes()
	}
	columnFile := writeRows(new(integerKindRow), columnAny)
	kindFile := writeRows(reflect.New(kindType).Interface(), kindAny)

	t.Run("write", func(t *testing.T) {
		require.Equal(t, columnFile, kindFile)
	})

	t.Run("read", func(t *testing.T) {
		pr, err := NewParquetReader(t.Context(), bytes.NewReader(kindFile), int64(len(kindFile)), reflect.New(kindType).Interface())
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop(context.Background()) }()
		got := reflect.New(reflect.SliceOf(kindType))
		got.Elem().Set(reflect.MakeSlice(reflect.SliceOf(kindType), len(kindAny), len(kindAny)))
		require.NoError(t, pr.Read(t.Context(), got.Interface()))
		for i, want := range kindAny {
			require.Equal(t, want, got.Elem().Index(i).Interface())
		}
	})

	t.Run("convert to JSON friendly", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromStruct(new(integerKindRow))
		require.NoError(t, err)
		for i := range columnAny {
			want, err := ConvertToJSONFriendly(columnAny[i], sh)
			require.NoError(t, err)
			got, err := ConvertToJSONFriendly(kindAny[i], sh)
			require.NoError(t, err)
			wantJSON, err := json.Marshal(want)
			require.NoError(t, err)
			gotJSON, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, string(wantJSON), string(gotJSON))
		}
	})
}

// TestRoundTrip_UINT32IntoWiderField pins that a UINT_32 read into a wider field is the number written, not its sign extension.
func TestRoundTrip_UINT32IntoWiderField(t *testing.T) {
	type row struct {
		U64 uint64 `parquet:"name=u64, type=INT32, convertedtype=UINT_32"`
		I64 int64  `parquet:"name=i64, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=32, logicaltype.issigned=false"`
		I32 int32  `parquet:"name=i32, type=INT32, convertedtype=UINT_32"`
		Any any    `parquet:"name=any, type=INT32, convertedtype=UINT_32"`
	}
	fw := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(t.Context(), fw, new(row))
	require.NoError(t, err)
	written := row{U64: math.MaxUint32, I64: math.MaxUint32, I32: -1, Any: int32(-1)}
	require.NoError(t, pw.Write(t.Context(), written))
	require.NoError(t, pw.WriteStop(t.Context()))

	pr, err := NewParquetReader(t.Context(), bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), new(row))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()
	got := make([]row, 1)
	require.NoError(t, pr.Read(t.Context(), &got))
	// An int32 field and an any keep the stored bit pattern, as they always have.
	require.Equal(t, written, got[0])
}

func TestReadIntegerOutOfRange(t *testing.T) {
	type sourceRow struct {
		Count int32 `parquet:"name=count, type=INT32"`
	}
	type destRow struct {
		Count int8 `parquet:"name=count, type=INT32"`
	}
	fw := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(t.Context(), fw, new(sourceRow))
	require.NoError(t, err)
	require.NoError(t, pw.Write(t.Context(), sourceRow{Count: 1000}))
	require.NoError(t, pw.Write(t.Context(), sourceRow{Count: 42}))
	require.NoError(t, pw.WriteStop(t.Context()))

	pr, err := NewParquetReader(t.Context(), bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), new(destRow))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()
	rows := make([]destRow, 1)
	require.ErrorContains(t, pr.Read(t.Context(), &rows), "integer value 1000 out of range for int8")
	// The failed row is consumed, so a caller that logs the error and reads on gets the next one.
	require.NoError(t, pr.Read(t.Context(), &rows))
	require.Equal(t, []destRow{{Count: 42}}, rows)
}

func TestReadUint64Destinations(t *testing.T) {
	type row struct {
		Value uint64 `parquet:"name=value, type=INT64, convertedtype=UINT_64"`
	}
	fw := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(t.Context(), fw, new(row))
	require.NoError(t, err)
	require.NoError(t, pw.Write(t.Context(), row{Value: math.MaxUint64}))
	require.NoError(t, pw.WriteStop(t.Context()))

	for _, tc := range []struct {
		destination reflect.Type
		want        any
		overflow    bool
	}{
		{reflect.TypeFor[float32](), float32(math.MaxUint64), false},
		{reflect.TypeFor[float64](), float64(math.MaxUint64), false},
		{reflect.TypeFor[uint64](), uint64(math.MaxUint64), false},
		{reflect.TypeFor[int64](), int64(-1), false},
		{reflect.TypeFor[any](), int64(-1), false},
		{reflect.TypeFor[int32](), int32(0), true},
		{reflect.TypeFor[uint32](), uint32(0), true},
	} {
		field := reflect.TypeFor[row]().Field(0)
		field.Type = tc.destination
		t.Run(field.Type.String(), func(t *testing.T) {
			dest := reflect.StructOf([]reflect.StructField{field})
			pr, err := NewParquetReader(t.Context(), bytes.NewReader(fw.Bytes()), int64(len(fw.Bytes())), reflect.New(dest).Interface())
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()
			rows := reflect.New(reflect.SliceOf(dest))
			rows.Elem().Set(reflect.MakeSlice(rows.Elem().Type(), 1, 1))
			err = pr.Read(t.Context(), rows.Interface())
			if tc.overflow {
				require.ErrorContains(t, err, "18446744073709551615 out of range for "+field.Type.String())
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, rows.Elem().Index(0).Field(0).Interface())
		})
	}
}

func TestReadOptionalVariantPointers(t *testing.T) {
	type group[T any] struct {
		V T `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type row[T any] struct {
		V T         `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
		G *group[T] `parquet:"name=g"`
	}
	null := types.Variant{Metadata: types.EncodeVariantMetadata(nil), Value: types.EncodeVariantNull()}
	input := []row[any]{{G: &group[any]{}}, {V: null, G: &group[any]{V: null}}}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(t.Context(), &buf, new(row[any]))
	require.NoError(t, err)
	for _, r := range input {
		require.NoError(t, pw.Write(t.Context(), r))
	}
	require.NoError(t, pw.WriteStop(t.Context()))

	var decoded any
	decodedRows := make([]row[*any], len(input))
	rawRows := make([]row[*types.Variant], len(input))
	for _, tc := range []struct {
		name      string
		dst, want any
	}{
		{"decoded", &decodedRows, &[]row[*any]{{G: &group[*any]{}}, {V: &decoded, G: &group[*any]{V: &decoded}}}},
		{"raw", &rawRows, &[]row[*types.Variant]{{G: &group[*types.Variant]{}}, {V: &null, G: &group[*types.Variant]{V: &null}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr := openPartialTypeFile(t, buf.Bytes())
			require.NoError(t, pr.Read(t.Context(), tc.dst))
			require.Equal(t, tc.want, tc.dst)
		})
	}
}

func TestReadRejectsInvalidDestination(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
	for name, dst := range map[string]any{
		"struct_pointer":    new(Record),
		"slice_value":       []Record{{}},
		"nil_slice_pointer": (*[]Record)(nil),
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, pr.Read(context.Background(), dst), "non-nil pointer to a slice")
		})
	}
	var empty []Record
	require.NoError(t, pr.Read(context.Background(), &empty))
	got := make([]Record, 1)
	require.NoError(t, pr.Read(context.Background(), &got))
	require.Equal(t, "0", got[0].Str1)
}

// TestReadErrorConsumesBatch pins that a read failing to unmarshal consumes its batch, as in v3.13.2, and leaves the destination unchanged.
func TestReadErrorConsumesBatch(t *testing.T) {
	type row struct {
		Name   []byte  `parquet:"name=name, type=BYTE_ARRAY"`
		Values []int32 `parquet:"name=values, type=INT32, repetitiontype=REPEATED"`
	}
	want := []row{{[]byte("first"), []int32{1, 2}}, {[]byte("second"), []int32{3}}, {[]byte("third"), []int32{4, 5, 6}}}
	ctx := t.Context()
	f := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(ctx, f, new(row))
	require.NoError(t, err)
	for _, r := range want {
		require.NoError(t, pw.Write(ctx, r))
	}
	require.NoError(t, pw.WriteStop(ctx))
	for _, tc := range []struct {
		name  string
		batch int
	}{
		{"one", 1},
		{"two", 2},
		{"past_end", len(want) + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr, err := NewParquetReader(ctx, bytes.NewReader(f.Bytes()), int64(len(f.Bytes())), new(row))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			bad := make([]int32, tc.batch)
			require.ErrorContains(t, pr.Read(ctx, &bad), "cannot convert")
			require.Equal(t, make([]int32, tc.batch), bad)
			for _, r := range want[min(tc.batch, len(want)):] {
				got := make([]row, 1)
				require.NoError(t, pr.Read(ctx, &got))
				require.Equal(t, []row{r}, got)
			}
			got := make([]row, 1)
			require.NoError(t, pr.Read(ctx, &got))
			require.Empty(t, got)
		})
	}
}

type cancelDuringRead struct {
	io.ReaderAt
	cancel  context.CancelFunc
	partial bool
}

func (r cancelDuringRead) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if r.partial && len(p) > 1 {
		p = p[:1]
	}
	n, err := r.ReadAt(p, off)
	r.cancel()
	if r.partial {
		return n, ctx.Err()
	}
	return n, err
}

type cancellationRow struct {
	A int32 `parquet:"name=a, type=INT32"`
	B int32 `parquet:"name=b, type=INT32"`
	C int32 `parquet:"name=c, type=INT32"`
}

func newCancellationReader(t *testing.T) *ParquetReader {
	t.Helper()
	ctx := t.Context()
	var f bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &f, new(cancellationRow), writer.WithNP(1))
	require.NoError(t, err)
	for i := range int32(8) {
		require.NoError(t, pw.Write(ctx, cancellationRow{i, i, i}))
		if i == 3 {
			require.NoError(t, pw.Flush(ctx, true))
		}
	}
	require.NoError(t, pw.WriteStop(ctx))
	data := f.Bytes()
	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(cancellationRow), WithNP(1), WithTailPrefetchSize(-1), WithReadCoalesceGap(-1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStop(context.Background())) })
	return pr
}

func TestReadRetriesAfterCancellation(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial_page_%t", partial), func(t *testing.T) {
			ctx := t.Context()
			pr := newCancellationReader(t)
			got := make([]cancellationRow, 1)
			require.NoError(t, pr.Read(ctx, &got))
			readCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			for _, cb := range pr.ColumnBuffers {
				cb.r = cancelDuringRead{cb.r, cancel, partial}
			}
			batch := make([]cancellationRow, 4)
			err := pr.Read(readCtx, &batch)
			require.ErrorIs(t, err, context.Canceled)
			next := int32(1)
			if partial {
				require.ErrorIs(t, err, ErrResetRequired)
				requireResetForCursorOperations(t, pr)
				require.NoError(t, pr.Reset(ctx))
				next = 0
			} else {
				require.NotErrorIs(t, err, ErrResetRequired)
			}
			for i := next; i < 8; i++ {
				require.NoError(t, pr.Read(ctx, &got))
				require.Equal(t, []cancellationRow{{i, i, i}}, got)
			}
		})
	}
}

func TestReadNumericConversions(t *testing.T) {
	const invalidFloat = "out of range"
	type smallInt int8
	type smallFloat float32
	type textField string
	for _, tc := range []struct {
		name, physical     string
		value, destination any
		wantError          string
	}{
		{"signed min", "DOUBLE", -128.0, smallInt(-128), ""},
		{"signed max", "DOUBLE", 127.0, smallInt(127), ""},
		{"below signed min", "DOUBLE", -129.0, int8(0), invalidFloat},
		{"above signed max", "DOUBLE", 1e10, int8(0), invalidFloat},
		{"fraction truncates", "DOUBLE", 1.9, int8(1), ""},
		{"negative fraction truncates", "DOUBLE", -1.9, int8(-1), ""},
		{"fraction truncating into range", "DOUBLE", 255.9, uint8(255), ""},
		{"negative fraction to unsigned zero", "DOUBLE", -0.5, uint8(0), ""},
		{"negative fraction below unsigned", "DOUBLE", -1.5, uint8(0), invalidFloat},
		{"NaN", "DOUBLE", math.NaN(), int32(0), invalidFloat},
		{"positive infinity", "FLOAT", float32(math.Inf(1)), int16(0), invalidFloat},
		{"negative infinity", "DOUBLE", math.Inf(-1), uint64(0), invalidFloat},
		{"negative unsigned", "FLOAT", float32(-1), uint16(0), invalidFloat},
		{"negative zero", "DOUBLE", math.Copysign(0, -1), uint32(0), ""},
		{"unsigned max", "FLOAT", float32(255), uint8(255), ""},
		{"signed 64 min", "DOUBLE", -0x1p63, int64(math.MinInt64), ""},
		{"signed 64 overflow", "DOUBLE", 0x1p63, int64(0), invalidFloat},
		{"unsigned 64 near max", "DOUBLE", math.Nextafter(0x1p64, 0), uint64(0xfffffffffffff800), ""},
		{"unsigned 64 overflow", "DOUBLE", 0x1p64, uint64(0), invalidFloat},
		{"double rounds into float32", "DOUBLE", 1.9, smallFloat(1.9), ""},
		{"double at float32 max", "DOUBLE", float64(math.MaxFloat32), float32(math.MaxFloat32), ""},
		{"double rounding down to float32 max", "DOUBLE", math.Nextafter(math.MaxFloat32, math.Inf(1)), float32(math.MaxFloat32), ""},
		{"double rounding up to float32 infinity", "DOUBLE", math.MaxFloat32 + 0x1p103, float32(0), invalidFloat},
		{"double above float32", "DOUBLE", 1e300, float32(0), invalidFloat},
		{"double below float32", "DOUBLE", -1e300, smallFloat(0), invalidFloat},
		{"infinity into float32", "DOUBLE", math.Inf(-1), float32(math.Inf(-1)), ""},
		{"integer to string", "INT32", int32(65), "", "cannot convert value of type int32 to type string"},
		{"integer to named string", "INT64", int64(65), textField(""), "cannot convert value of type int64 to type reader.textField"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := reflect.StructField{Name: "Value", Type: reflect.TypeOf(tc.value), Tag: reflect.StructTag(fmt.Sprintf(`parquet:"name=value, type=%s"`, tc.physical))}
			src := reflect.New(reflect.StructOf([]reflect.StructField{field}))
			src.Elem().Field(0).Set(reflect.ValueOf(tc.value))
			var buf bytes.Buffer
			pw, err := writer.NewParquetWriter(t.Context(), &buf, src.Interface())
			require.NoError(t, err)
			require.NoError(t, pw.Write(t.Context(), src.Interface()))
			require.NoError(t, pw.WriteStop(t.Context()))

			field.Type = reflect.TypeOf(tc.destination)
			dst := reflect.StructOf([]reflect.StructField{field})
			pr, err := NewParquetReader(t.Context(), bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())), reflect.New(dst).Interface())
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop(context.Background()) }()
			rows := reflect.New(reflect.SliceOf(dst))
			rows.Elem().Set(reflect.MakeSlice(rows.Elem().Type(), 1, 1))
			err = pr.Read(t.Context(), rows.Interface())
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.destination, rows.Elem().Index(0).Field(0).Interface())
		})
	}
}

func TestReadNamesTruncatedColumn(t *testing.T) {
	type field struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	type customer struct {
		Literal int32 `parquet:"name=field.id, type=INT32"`
		Nested  field `parquet:"name=field"`
	}
	type row struct {
		Customer customer `parquet:"name=customer"`
	}

	ctx := t.Context()
	f := &bytes.Buffer{}
	pw, err := writer.NewParquetWriter(ctx, f, new(row))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, row{}))
	require.NoError(t, pw.WriteStop(ctx))

	for column, name := range []string{`customer."field.id"`, "customer.field.id"} {
		t.Run(name, func(t *testing.T) {
			// The chunk declares a second value after its only page.
			data := rewriteFooter(t, f.Bytes(), func(footer *format.FileMetaData) {
				footer.RowGroups[0].Columns[column].MetaData.NumValues++
			})
			pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(row))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			rows := make([]row, 1)
			err = pr.Read(ctx, &rows)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.ErrorIs(t, err, ErrResetRequired)
			require.ErrorContains(t, err, "column "+name+": read rows: read page: truncated column chunk")
		})
	}
}

func TestReadInvalidUTF8Batch(t *testing.T) {
	type row struct {
		Text string `parquet:"name=text,type=BYTE_ARRAY,convertedtype=UTF8"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &buf, new(row))
	require.NoError(t, err)
	for _, s := range []string{"\xff", "ok"} {
		require.NoError(t, w.Write(ctx, row{s}))
	}
	require.NoError(t, w.WriteStop(ctx))
	size := int64(buf.Len())
	r, err := NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), size, new(row), WithReadUTF8(true))
	require.NoError(t, err)
	dst := []row{{"initial"}}
	require.ErrorIs(t, r.Read(ctx, &dst), types.ErrUnrenderable)
	require.Equal(t, "initial", dst[0].Text)
	require.NoError(t, r.Read(ctx, &dst))
	require.Equal(t, "ok", dst[0].Text)
	require.NoError(t, r.ReadStop(ctx))
	inferred, err := NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), size, nil, WithReadUTF8(true))
	require.NoError(t, err)
	_, err = inferred.ReadByNumber(ctx, 1)
	require.ErrorIs(t, err, types.ErrUnrenderable)
	rows, err := inferred.ReadByNumber(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, "ok", reflect.ValueOf(rows[0]).FieldByName("Text").String())
	require.NoError(t, inferred.ReadStop(ctx))
	c, err := NewParquetColumnReader(ctx, bytes.NewReader(buf.Bytes()), size, WithReadUTF8(true))
	require.NoError(t, err)
	_, _, _, err = c.ReadColumnByIndex(ctx, 0, 1)
	require.ErrorIs(t, err, types.ErrUnrenderable)
	_, _, err = c.DecodeStatisticsMinMax(c.Footer.Schema[1], &format.Statistics{MaxValue: []byte{0xff}})
	require.ErrorIs(t, err, types.ErrUnrenderable)
	require.NoError(t, c.ReadStop(ctx))
}

func TestReadProjectedUTF8(t *testing.T) {
	type record struct {
		Raw  []byte `parquet:"name=raw,type=BYTE_ARRAY"`
		Text string `parquet:"name=text,type=BYTE_ARRAY,convertedtype=UTF8"`
	}
	type projected struct {
		Text []byte `parquet:"name=text,type=BYTE_ARRAY"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &buf, new(record))
	require.NoError(t, err)
	for _, s := range []string{"\xff", "ok"} {
		require.NoError(t, w.Write(ctx, record{[]byte{0xff}, s}))
	}
	require.NoError(t, w.WriteStop(ctx))
	for _, strict := range []bool{false, true} {
		r, err := NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), new(projected), WithReadUTF8(strict))
		require.NoError(t, err)
		dst := make([]projected, 1)
		err = r.Read(ctx, &dst)
		if strict {
			require.ErrorIs(t, err, types.ErrUnrenderable)
		} else {
			require.NoError(t, err)
			require.Equal(t, []byte{0xff}, dst[0].Text)
		}
		require.NoError(t, r.Read(ctx, &dst))
		require.Equal(t, []byte("ok"), dst[0].Text)
		require.NoError(t, r.ReadStop(ctx))
	}
}
