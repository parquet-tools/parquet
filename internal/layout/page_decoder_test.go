package layout

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/encoding"
	"github.com/parquet-tools/parquet/internal/schema"
)

func TestPageDecoderHugeLevels(t *testing.T) {
	const count = int32(1<<31 - 1)
	for _, tt := range []struct {
		repetition format.FieldRepetitionType
		null       bool
	}{
		{format.FieldRepetitionType_REQUIRED, false},
		{format.FieldRepetitionType_OPTIONAL, false},
		{format.FieldRepetitionType_OPTIONAL, true},
		{format.FieldRepetitionType_REPEATED, false},
		{format.FieldRepetitionType_REPEATED, true},
	} {
		repetition, null := tt.repetition, tt.null
		t.Run(fmt.Sprintf("%s/null=%t", repetition, null), func(t *testing.T) {
			sh := testSchemaHandler(t)
			sh.SchemaElements[1].Type = common.ToPtr(format.Type_BOOLEAN)
			sh.SchemaElements[1].RepetitionType = common.ToPtr(repetition)
			var data []byte
			level := func(v byte) []byte {
				run := append(encoding.WriteUnsignedVarInt(uint64(count)<<1), v)
				return append([]byte{byte(len(run)), 0, 0, 0}, run...)
			}
			if repetition == format.FieldRepetitionType_REPEATED {
				data = append(data, level(0)...)
			}
			if repetition != format.FieldRepetitionType_REQUIRED {
				v := byte(1)
				if null {
					v = 0
				}
				data = append(data, level(v)...)
			}
			if !null {
				data = append(data, level(1)...)
			}
			p := NewDataPage()
			p.Path = common.StrToPath(sh.IndexMap[1])
			p.Header.Type = format.PageType_DATA_PAGE
			p.Header.DataPageHeader.NumValues = count
			p.Header.DataPageHeader.Encoding = format.Encoding_RLE
			p.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_RLE
			p.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_RLE
			require.NoError(t, p.initDecoder(data, nil, sh, int64(count)))
			n, rows, err := p.ReadBatch(false)
			require.NoError(t, err)
			require.Equal(t, int64(PageBatchSize), n)
			require.Equal(t, n, rows)
			require.True(t, p.HasMoreValues())
			n, _, err = p.ReadBatch(false)
			require.NoError(t, err)
			require.Equal(t, int64(PageBatchSize), n)
			require.NoError(t, p.decodeBatchValues())
			require.NoError(t, p.decodeBatchValues())
			for _, v := range p.DataTable.Values {
				if null {
					require.Nil(t, v)
				} else {
					require.Equal(t, true, v)
				}
			}
		})
	}
}

func TestPageDecoderErrors(t *testing.T) {
	sh := testSchemaHandler(t)
	p := NewDataPage()
	p.Path = common.StrToPath(sh.IndexMap[1])
	p.Header.Type = format.PageType_DATA_PAGE
	p.Header.DataPageHeader.NumValues = -1
	require.ErrorContains(t, p.initDecoder(nil, nil, sh, 0), "negative")
	p.Header.DataPageHeader.NumValues = 2
	require.ErrorContains(t, p.initDecoder(nil, nil, sh, 1), "exceeds column chunk")
	path := p.Path
	p.Path = []string{sh.GetRootInName(), "Missing"}
	require.ErrorContains(t, p.initDecoder(nil, nil, sh, 0), "is not in the schema")
	p.Path = path
	p.Header.DataPageHeader = nil
	require.ErrorContains(t, p.initDecoder(nil, nil, sh, 0), "missing")
	p.Header.Type = format.PageType_DATA_PAGE_V2
	require.ErrorContains(t, p.initDecoder(nil, nil, sh, 0), "missing")
	p.Header.Type = format.PageType_INDEX_PAGE
	require.ErrorContains(t, p.initDecoder(nil, nil, sh, 0), "unsupported")
	_, _, err := p.ReadBatch(true)
	require.Error(t, err)
	require.Error(t, p.decodeBatchValues())
}

func TestPageDecoderSkipFlatRows(t *testing.T) {
	sh := testSchemaHandler(t)
	sh.SchemaElements[1].Type = common.ToPtr(format.Type_BOOLEAN)
	p := NewDataPage()
	p.Path = common.StrToPath(sh.IndexMap[1])
	p.Header.Type = format.PageType_DATA_PAGE
	p.Header.DataPageHeader.NumValues = 1<<31 - 1
	p.Header.DataPageHeader.Encoding = format.Encoding_RLE
	body := append(encoding.WriteUnsignedVarInt(uint64(1<<31-1)<<1), byte(1))
	data := append([]byte{byte(len(body)), 0, 0, 0}, body...)
	require.NoError(t, p.initDecoder(data, nil, sh, 0))
	n, err := p.SkipFlatRows(1<<31 - 3)
	require.NoError(t, err)
	require.Equal(t, int64(1<<31-3), n)
	n, rows, err := p.ReadBatch(true)
	require.NoError(t, err)
	require.Equal(t, int64(2), n)
	require.Equal(t, n, rows)
	require.Equal(t, []any{true, true}, p.DataTable.Values)
	n, err = p.SkipFlatRows(1)
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = p.SkipFlatRows(0)
	require.NoError(t, err)
	require.Zero(t, n)
	p.decoder = nil
	n, err = p.SkipFlatRows(1)
	require.NoError(t, err)
	require.Zero(t, n)
}

func TestPageDecoderMalformedLevelsAndValues(t *testing.T) {
	for _, tt := range []struct {
		name       string
		repetition format.FieldRepetitionType
		data       []byte
		method     format.Encoding
		want       string
	}{
		{"truncated repetition section", format.FieldRepetitionType_REPEATED, nil, format.Encoding_PLAIN, "read repetition levels"},
		{"truncated definition section", format.FieldRepetitionType_OPTIONAL, nil, format.Encoding_PLAIN, "read definition levels"},
		{"truncated definition run", format.FieldRepetitionType_OPTIONAL, []byte{1, 0, 0, 0, 2}, format.Encoding_PLAIN, "read definition levels"},
		{"truncated repetition run", format.FieldRepetitionType_REPEATED, []byte{1, 0, 0, 0, 2, 2, 0, 0, 0, 2, 1}, format.Encoding_PLAIN, "read repetition levels"},
		{"repetition level out of range", format.FieldRepetitionType_REPEATED, []byte{2, 0, 0, 0, 2, 2, 2, 0, 0, 0, 2, 1}, format.Encoding_PLAIN, "page level out of range"},
		{"unknown encoding", format.FieldRepetitionType_REQUIRED, nil, format.Encoding(-1), "unknown Encoding"},
		{"missing value", format.FieldRepetitionType_REQUIRED, nil, format.Encoding_PLAIN, "read data page values"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sh := testSchemaHandler(t)
			sh.SchemaElements[1].RepetitionType = common.ToPtr(tt.repetition)
			p := NewDataPage()
			p.Path = common.StrToPath(sh.IndexMap[1])
			p.Header.Type = format.PageType_DATA_PAGE
			p.Header.DataPageHeader.NumValues = 1
			p.Header.DataPageHeader.Encoding = tt.method
			p.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_RLE
			p.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_RLE
			err := p.initDecoder(tt.data, nil, sh, 0)
			if err == nil {
				_, _, err = p.ReadBatch(true)
			}
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestDropRowContinuation(t *testing.T) {
	p := &Page{DataTable: &Table{Values: []any{int64(1), int64(2)}, RepetitionLevels: []int32{1, 1}, DefinitionLevels: []int32{1, 1}, MaxDefinitionLevel: 1}, decoder: &pageDecoder{}}
	require.True(t, p.DropRowContinuation())
	require.Empty(t, p.DataTable.Values)
	require.Equal(t, uint64(2), p.decoder.batchStart)
	p.DataTable = &Table{Values: []any{nil, int64(2), int64(3)}, RepetitionLevels: []int32{1, 0, 1}, DefinitionLevels: []int32{0, 1, 1}, MaxDefinitionLevel: 1}
	require.False(t, p.DropRowContinuation())
	require.Equal(t, []any{int64(2), int64(3)}, p.DataTable.Values)
}

func TestPageDecoderSkippedMalformedValues(t *testing.T) {
	sh := testSchemaHandler(t)
	sh.SchemaElements[1].Type = common.ToPtr(format.Type_BOOLEAN)
	p := NewDataPage()
	p.Path = common.StrToPath(sh.IndexMap[1])
	p.Header.Type = format.PageType_DATA_PAGE
	p.Header.DataPageHeader.NumValues = PageBatchSize + 1
	p.Header.DataPageHeader.Encoding = format.Encoding_RLE
	require.NoError(t, p.initDecoder([]byte{1, 0, 0, 0, 2}, nil, sh, 0))
	_, _, err := p.ReadBatch(false)
	require.NoError(t, err)
	_, _, err = p.ReadBatch(false)
	require.NoError(t, err)
	require.ErrorContains(t, p.decodeBatchValues(), "skip data page values")
}

func TestPageDecoderImplicitLevelsAcrossBatches(t *testing.T) {
	sh := testSchemaHandler(t)
	values := make([]any, 2*PageBatchSize+1)
	for i := range values {
		values[i] = int32(i)
	}
	data, err := encoding.WritePlainINT32(values)
	require.NoError(t, err)
	p := NewDataPage()
	p.Path = common.StrToPath(sh.IndexMap[1])
	p.Header.Type = format.PageType_DATA_PAGE
	p.Header.DataPageHeader.NumValues = int32(len(values))
	p.Header.DataPageHeader.Encoding = format.Encoding_PLAIN
	require.NoError(t, p.initDecoder(data, nil, sh, int64(len(values))))
	n, rows, err := p.ReadBatch(true)
	require.NoError(t, err)
	require.Equal(t, int64(PageBatchSize), n)
	require.Equal(t, n, rows)
	require.Equal(t, values[:PageBatchSize], p.DataTable.Values)
	require.Equal(t, make([]int32, PageBatchSize), p.DataTable.DefinitionLevels)
	require.Equal(t, make([]int32, PageBatchSize), p.DataTable.RepetitionLevels)
	n, err = p.SkipFlatRows(PageBatchSize)
	require.NoError(t, err)
	require.Equal(t, int64(PageBatchSize), n)
	n, rows, err = p.ReadBatch(true)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.Equal(t, n, rows)
	require.Equal(t, values[2*PageBatchSize:], p.DataTable.Values)
	require.False(t, p.HasMoreValues())
}

func TestPageDecoderByteBudgetPerBatch(t *testing.T) {
	const valueLen = 1024
	sh := testSchemaHandler(t)
	sh.SchemaElements[1].Type = common.ToPtr(format.Type_BYTE_ARRAY)
	// Large shared prefixes make every value after the first depend on prefix state carried from its predecessor.
	values := make([]any, 2*PageBatchSize)
	for i := range values {
		values[i] = fmt.Sprintf("%0*d", valueLen, i)
	}
	data, err := encoding.WriteDeltaByteArray(values)
	require.NoError(t, err)
	// One batch fits exactly, so the second succeeds only if the budget resets per batch.
	limit := int64(PageBatchSize * valueLen)
	open := func(t *testing.T) *Page {
		p := NewDataPage()
		p.Path = common.StrToPath(sh.IndexMap[1])
		p.Header.Type = format.PageType_DATA_PAGE
		p.Header.DataPageHeader.NumValues = int32(len(values))
		p.Header.DataPageHeader.Encoding = format.Encoding_DELTA_BYTE_ARRAY
		p.maxDecodedBatchBytes = limit
		require.NoError(t, p.initDecoder(data, nil, sh, int64(len(values))))
		return p
	}
	for _, decodeFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("decode-first=%t", decodeFirst), func(t *testing.T) {
			p := open(t)
			_, _, err := p.ReadBatch(decodeFirst)
			require.NoError(t, err)
			if decodeFirst {
				require.Equal(t, values[:PageBatchSize], p.DataTable.Values)
			}
			// A skipped first batch is replayed through skip() when the second batch is decoded.
			_, _, err = p.ReadBatch(true)
			require.NoError(t, err)
			require.Equal(t, values[PageBatchSize:], p.DataTable.Values)
		})
	}

	limit--
	_, _, err = open(t).ReadBatch(true)
	require.ErrorContains(t, err, "budget")
	require.ErrorContains(t, err, "reader.WithMaxDecodedBatchBytes")
	// Skipped values draw nothing, so the full shortfall lands on the decoded batch.
	p := open(t)
	_, _, err = p.ReadBatch(false)
	require.NoError(t, err)
	_, _, err = p.ReadBatch(true)
	require.ErrorContains(t, err, "budget")

	for name, pageLimit := range map[string]int64{"unlimited": NoSizeLimit, "default": 0} {
		limit = pageLimit
		t.Run(name, func(t *testing.T) {
			p := open(t)
			for p.HasMoreValues() {
				_, _, err := p.ReadBatch(true)
				require.NoError(t, err)
			}
		})
	}
}

func packLevelsMSB(levels []int32, width uint) []byte {
	totalBits := len(levels) * int(width)
	out := make([]byte, (totalBits+7)/8)
	bitPos := 0
	for _, level := range levels {
		for i := int(width) - 1; i >= 0; i-- {
			if (uint32(level)>>uint(i))&1 != 0 {
				out[bitPos/8] |= 1 << uint(7-bitPos%8)
			}
			bitPos++
		}
	}
	return out
}

func TestPageDecoderV1LevelEncodings(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{
		"Tag": "name=root",
		"Fields": [{
			"Tag": "name=groups, repetitiontype=REPEATED",
			"Fields": [{
				"Tag": "name=items, repetitiontype=REPEATED",
				"Fields": [{
					"Tag": "name=val, type=INT32, repetitiontype=OPTIONAL"
				}]
			}]
		}]
	}`)
	require.NoError(t, err)

	path := common.StrToPath(sh.ValueColumns[0])
	// maxRL=2 (width 2), maxDL=3 (width 2).
	repLevels := []int32{0, 2, 1, 0, 2, 1, 0, 2, 0}
	defLevels := []int32{3, 2, 3, 0, 3, 1, 3, 3, 2}
	nonNulls := []any{int32(10), int32(20), int32(30), int32(40), int32(50)}
	wantValues := []any{int32(10), nil, int32(20), nil, int32(30), nil, int32(40), int32(50), nil}
	valueBytes, err := encoding.WritePlainINT32(nonNulls)
	require.NoError(t, err)

	encodeLevels := func(levels []int32, enc format.Encoding) []byte {
		if enc == format.Encoding_BIT_PACKED {
			return packLevelsMSB(levels, 2)
		}
		b, err := encoding.WriteRLEBitPackedHybridInt32(levels, 2)
		require.NoError(t, err)
		return b
	}

	for _, tc := range []struct {
		name   string
		repEnc format.Encoding
		defEnc format.Encoding
	}{
		{"both_bit_packed", format.Encoding_BIT_PACKED, format.Encoding_BIT_PACKED},
		{"rep_bit_packed_def_rle", format.Encoding_BIT_PACKED, format.Encoding_RLE},
		{"rep_rle_def_bit_packed", format.Encoding_RLE, format.Encoding_BIT_PACKED},
		{"both_rle", format.Encoding_RLE, format.Encoding_RLE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body []byte
			body = append(body, encodeLevels(repLevels, tc.repEnc)...)
			body = append(body, encodeLevels(defLevels, tc.defEnc)...)
			body = append(body, valueBytes...)

			p := NewDataPage()
			p.Path = path
			p.Header.Type = format.PageType_DATA_PAGE
			p.Header.DataPageHeader.NumValues = int32(len(repLevels))
			p.Header.DataPageHeader.Encoding = format.Encoding_PLAIN
			p.Header.DataPageHeader.RepetitionLevelEncoding = tc.repEnc
			p.Header.DataPageHeader.DefinitionLevelEncoding = tc.defEnc

			require.NoError(t, p.initDecoder(body, nil, sh, int64(len(repLevels))))
			n, rows, err := p.ReadBatch(true)
			require.NoError(t, err)
			require.Equal(t, int64(len(repLevels)), n)
			require.Equal(t, int64(4), rows)
			require.Equal(t, repLevels, p.DataTable.RepetitionLevels)
			require.Equal(t, defLevels, p.DataTable.DefinitionLevels)
			require.Equal(t, wantValues, p.DataTable.Values)
		})
	}

	t.Run("optional_flat_bit_packed_skip", func(t *testing.T) {
		optSH := testSchemaHandler(t)
		optSH.SchemaElements[1].RepetitionType = common.ToPtr(format.FieldRepetitionType_OPTIONAL)
		// Five values at width 1 -> 1 byte: 0b10110000 = 0xB0.
		defs := []int32{1, 0, 1, 1, 0}
		vals, err := encoding.WritePlainINT32([]any{int32(7), int32(8), int32(9)})
		require.NoError(t, err)
		body := append([]byte{0xB0}, vals...)

		p := NewDataPage()
		p.Path = common.StrToPath(optSH.IndexMap[1])
		p.Header.Type = format.PageType_DATA_PAGE
		p.Header.DataPageHeader.NumValues = int32(len(defs))
		p.Header.DataPageHeader.Encoding = format.Encoding_PLAIN
		p.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_PLAIN
		p.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_BIT_PACKED

		require.NoError(t, p.initDecoder(body, nil, optSH, int64(len(defs))))
		skipped, err := p.SkipFlatRows(2)
		require.NoError(t, err)
		require.Equal(t, int64(2), skipped)
		n, rows, err := p.ReadBatch(true)
		require.NoError(t, err)
		require.Equal(t, int64(3), n)
		require.Equal(t, int64(3), rows)
		require.Equal(t, []any{int32(8), int32(9), nil}, p.DataTable.Values)
	})

	t.Run("unsupported_level_encodings", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			repEnc    format.Encoding
			defEnc    format.Encoding
			numValues int32
			want      string
		}{
			{"plain_rep", format.Encoding_PLAIN, format.Encoding_RLE, 1, "read repetition levels: unsupported level encoding: PLAIN"},
			{"plain_def", format.Encoding_BIT_PACKED, format.Encoding_PLAIN, 0, "read definition levels: unsupported level encoding: PLAIN"},
			{"delta_def", format.Encoding_BIT_PACKED, format.Encoding_DELTA_BINARY_PACKED, 0, "read definition levels: unsupported level encoding: DELTA_BINARY_PACKED"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := NewDataPage()
				p.Path = path
				p.Header.Type = format.PageType_DATA_PAGE
				p.Header.DataPageHeader.NumValues = tc.numValues
				p.Header.DataPageHeader.Encoding = format.Encoding_PLAIN
				p.Header.DataPageHeader.RepetitionLevelEncoding = tc.repEnc
				p.Header.DataPageHeader.DefinitionLevelEncoding = tc.defEnc
				err := p.initDecoder(nil, nil, sh, int64(tc.numValues))
				require.ErrorContains(t, err, tc.want)
			})
		}
	})

	t.Run("truncated_bit_packed_levels", func(t *testing.T) {
		p := NewDataPage()
		p.Path = path
		p.Header.Type = format.PageType_DATA_PAGE
		p.Header.DataPageHeader.NumValues = 5
		p.Header.DataPageHeader.Encoding = format.Encoding_PLAIN
		p.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_BIT_PACKED
		p.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_BIT_PACKED
		// 5 values at width 2 need 2 bytes for repetition levels alone.
		require.ErrorContains(t, p.initDecoder([]byte{0x00}, nil, sh, 5), "read repetition levels")
		require.ErrorContains(t, p.initDecoder([]byte{0x00, 0x00, 0x00}, nil, sh, 5), "read definition levels")
	})

	t.Run("bit_packed_across_batches", func(t *testing.T) {
		const total = 2*PageBatchSize + 37

		t.Run("optional_flat_read_skip_read", func(t *testing.T) {
			optSH := testSchemaHandler(t)
			optSH.SchemaElements[1].RepetitionType = common.ToPtr(format.FieldRepetitionType_OPTIONAL)

			defs := make([]int32, total)
			want := make([]any, total)
			var nonNulls []any
			for i := range total {
				if i%3 != 1 {
					defs[i] = 1
					v := int32(i * 10)
					want[i] = v
					nonNulls = append(nonNulls, v)
				}
			}
			valBytes, err := encoding.WritePlainINT32(nonNulls)
			require.NoError(t, err)
			body := append(packLevelsMSB(defs, 1), valBytes...)

			p := NewDataPage()
			p.Path = common.StrToPath(optSH.IndexMap[1])
			p.Header.Type = format.PageType_DATA_PAGE
			p.Header.DataPageHeader.NumValues = total
			p.Header.DataPageHeader.Encoding = format.Encoding_PLAIN
			p.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_BIT_PACKED

			require.NoError(t, p.initDecoder(body, nil, optSH, total))

			// Read first batch.
			n, rows, err := p.ReadBatch(true)
			require.NoError(t, err)
			require.Equal(t, int64(PageBatchSize), n)
			require.Equal(t, int64(PageBatchSize), rows)
			require.Equal(t, defs[:PageBatchSize], p.DataTable.DefinitionLevels)
			require.Equal(t, want[:PageBatchSize], p.DataTable.Values)
			require.True(t, p.HasMoreValues())

			// Skip across the second batch boundary into the third batch.
			const skip = PageBatchSize + 13
			skipped, err := p.SkipFlatRows(skip)
			require.NoError(t, err)
			require.Equal(t, int64(skip), skipped)

			// Read remaining values and verify cursor and level/value synchronization.
			rem := total - PageBatchSize - skip
			n, rows, err = p.ReadBatch(true)
			require.NoError(t, err)
			require.Equal(t, int64(rem), n)
			require.Equal(t, int64(rem), rows)
			require.Equal(t, defs[PageBatchSize+skip:], p.DataTable.DefinitionLevels)
			require.Equal(t, want[PageBatchSize+skip:], p.DataTable.Values)
			require.False(t, p.HasMoreValues())
		})

		t.Run("repeated_nested_decode_skip_decode", func(t *testing.T) {
			reps := make([]int32, total)
			defs := make([]int32, total)
			want := make([]any, total)
			var nonNulls []any
			for i := range total {
				reps[i] = int32(i % 3)
				defs[i] = int32((i + 1) % 4)
				if defs[i] == 3 {
					v := int32(i + 100)
					want[i] = v
					nonNulls = append(nonNulls, v)
				}
			}
			valBytes, err := encoding.WritePlainINT32(nonNulls)
			require.NoError(t, err)
			var body []byte
			body = append(body, packLevelsMSB(reps, 2)...)
			body = append(body, packLevelsMSB(defs, 2)...)
			body = append(body, valBytes...)

			p := NewDataPage()
			p.Path = path
			p.Header.Type = format.PageType_DATA_PAGE
			p.Header.DataPageHeader.NumValues = total
			p.Header.DataPageHeader.Encoding = format.Encoding_PLAIN
			p.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_BIT_PACKED
			p.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_BIT_PACKED

			require.NoError(t, p.initDecoder(body, nil, sh, total))

			n, _, err := p.ReadBatch(true)
			require.NoError(t, err)
			require.Equal(t, int64(PageBatchSize), n)
			require.Equal(t, reps[:PageBatchSize], p.DataTable.RepetitionLevels)
			require.Equal(t, defs[:PageBatchSize], p.DataTable.DefinitionLevels)
			require.Equal(t, want[:PageBatchSize], p.DataTable.Values)

			// Advance the second batch without decoding values, then decode the third.
			n, _, err = p.ReadBatch(false)
			require.NoError(t, err)
			require.Equal(t, int64(PageBatchSize), n)
			require.Equal(t, reps[PageBatchSize:2*PageBatchSize], p.DataTable.RepetitionLevels)
			require.Equal(t, defs[PageBatchSize:2*PageBatchSize], p.DataTable.DefinitionLevels)

			n, _, err = p.ReadBatch(true)
			require.NoError(t, err)
			require.Equal(t, int64(total-2*PageBatchSize), n)
			require.Equal(t, reps[2*PageBatchSize:], p.DataTable.RepetitionLevels)
			require.Equal(t, defs[2*PageBatchSize:], p.DataTable.DefinitionLevels)
			require.Equal(t, want[2*PageBatchSize:], p.DataTable.Values)
			require.False(t, p.HasMoreValues())
		})
	})
}
