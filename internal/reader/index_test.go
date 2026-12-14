package reader

import (
	"context"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/source"
	"github.com/parquet-tools/parquet/source/buffer"
)

func TestReadColumnAndOffsetIndex(t *testing.T) {
	t.Parallel()

	columnIndex := &format.ColumnIndex{
		NullPages:     []bool{false},
		MinValues:     [][]byte{{1}},
		MaxValues:     [][]byte{{9}},
		BoundaryOrder: format.BoundaryOrder_ASCENDING,
		NullCounts:    []int64{0},
	}
	offsetIndex := &format.OffsetIndex{
		PageLocations: []*format.PageLocation{{
			Offset:             12,
			CompressedPageSize: 34,
			FirstRowIndex:      56,
		}},
	}
	columnIndexBuf := serializeThrift(t, columnIndex)
	offsetIndexBuf := serializeThrift(t, offsetIndex)
	file := append(append([]byte{}, columnIndexBuf...), offsetIndexBuf...)

	pr := indexTestReader(file, false, nil, nil, int32(len(columnIndexBuf)), int32(len(offsetIndexBuf)))
	gotColumnIndex, err := pr.ReadColumnIndex(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, columnIndex, gotColumnIndex)

	gotOffsetIndex, err := pr.ReadOffsetIndex(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, offsetIndex, gotOffsetIndex)
}

func TestReadColumnIndexInvalidBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		element   *format.SchemaElement
		min       []byte
		max       []byte
		wantIndex bool
	}{
		{
			name:      "compact raw fixed bounds",
			element:   &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), TypeLength: common.ToPtr(int32(4))},
			min:       []byte{0x01},
			max:       []byte{0xfe, 0xff},
			wantIndex: true,
		},
		{
			name:      "raw byte array empty minimum",
			element:   &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY)},
			min:       []byte{},
			max:       []byte("zebra"),
			wantIndex: true,
		},
		{
			name:      "string empty minimum and maximum",
			element:   &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY), LogicalType: &format.LogicalType{STRING: format.NewStringType()}},
			min:       []byte{},
			max:       []byte{},
			wantIndex: true,
		},
		{
			name:    "invalid UTF8 minimum",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY), LogicalType: &format.LogicalType{STRING: format.NewStringType()}},
			min:     []byte{0xff},
			max:     []byte("zebra"),
		},
		{
			name:    "invalid JSON maximum",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY), LogicalType: &format.LogicalType{JSON: format.NewJsonType()}},
			min:     []byte(`{"a":1}`),
			max:     []byte(`{"z":`),
		},
		{
			name:    "invalid BSON minimum",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY), LogicalType: &format.LogicalType{BSON: format.NewBsonType()}},
			min:     []byte{5, 0, 0},
			max:     []byte{5, 0, 0, 0, 0},
		},
		{
			name:    "invalid UUID minimum",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), TypeLength: common.ToPtr(int32(16)), LogicalType: &format.LogicalType{UUID: format.NewUUIDType()}},
			min:     make([]byte, 15),
			max:     make([]byte, 16),
		},
		{
			name: "invalid DECIMAL minimum",
			element: &format.SchemaElement{
				Name:          "leaf",
				Type:          common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:    common.ToPtr(int32(4)),
				ConvertedType: common.ToPtr(format.ConvertedType_DECIMAL),
			},
			min: []byte{1, 2, 3},
			max: []byte{1, 2, 3, 4},
		},
		{
			name:    "invalid FLOAT16 maximum",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_FIXED_LEN_BYTE_ARRAY), TypeLength: common.ToPtr(int32(2)), LogicalType: &format.LogicalType{FLOAT16: format.NewFloat16Type()}},
			min:     []byte{0, 0},
			max:     []byte{0},
		},
		{
			name:    "unsupported GEOMETRY bounds",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY), LogicalType: &format.LogicalType{GEOMETRY: format.NewGeometryType()}},
			min:     []byte{1, 2},
			max:     []byte{3, 4},
		},
		{
			name:    "unsupported GEOGRAPHY bounds",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY), LogicalType: &format.LogicalType{GEOGRAPHY: format.NewGeographyType()}},
			min:     []byte{1, 2},
			max:     []byte{3, 4},
		},
		{
			name:    "unsupported unknown logical bounds",
			element: &format.SchemaElement{Name: "leaf", Type: common.ToPtr(format.Type_BYTE_ARRAY), LogicalType: format.NewLogicalType()},
			min:     []byte("a"),
			max:     []byte("z"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			columnIndex := &format.ColumnIndex{
				NullPages:     []bool{false},
				MinValues:     [][]byte{tc.min},
				MaxValues:     [][]byte{tc.max},
				BoundaryOrder: format.BoundaryOrder_UNORDERED,
			}
			buf := serializeThrift(t, columnIndex)
			pr := indexTestReader(buf, false, nil, nil, int32(len(buf)), 0)
			// Bounds decode by the file's leaf at the chunk's position.
			pr.Footer.Schema = []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, tc.element}
			pr.Footer.RowGroups[0].Columns[0].MetaData = &format.ColumnMetaData{PathInSchema: []string{"leaf"}}

			got, err := pr.ReadColumnIndex(context.Background(), 0, 0)
			require.NoError(t, err)
			if tc.wantIndex {
				require.Equal(t, columnIndex, got)
			} else {
				require.Nil(t, got)
			}
		})
	}
}

func TestReadEncryptedColumnAndOffsetIndex(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("prefix")
	fileUnique := []byte("file-unique")
	columnIndex := &format.ColumnIndex{
		NullPages:     []bool{false},
		MinValues:     [][]byte{{2}},
		MaxValues:     [][]byte{{8}},
		BoundaryOrder: format.BoundaryOrder_ASCENDING,
		NullCounts:    []int64{1},
	}
	offsetIndex := &format.OffsetIndex{
		PageLocations: []*format.PageLocation{{
			Offset:             22,
			CompressedPageSize: 44,
			FirstRowIndex:      66,
		}},
	}
	encryptedColumnIndex := encryptGCMModule(t, key, encryption.AAD(aadPrefix, fileUnique, encryption.ModuleColumnIndex, 0, 0, 0), serializeThrift(t, columnIndex))
	encryptedOffsetIndex := encryptGCMModule(t, key, encryption.AAD(aadPrefix, fileUnique, encryption.ModuleOffsetIndex, 0, 0, 0), serializeThrift(t, offsetIndex))
	file := append(append([]byte{}, encryptedColumnIndex...), encryptedOffsetIndex...)

	pr := indexTestReader(file, true, key, encryptionAlgorithm(aadPrefix, fileUnique), int32(len(encryptedColumnIndex)), int32(len(encryptedOffsetIndex)))
	gotColumnIndex, err := pr.ReadColumnIndex(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, columnIndex, gotColumnIndex)

	gotOffsetIndex, err := pr.ReadOffsetIndex(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, offsetIndex, gotOffsetIndex)
}

func TestReadIndexMissingAndErrors(t *testing.T) {
	t.Parallel()

	pr := indexTestReader(nil, false, nil, nil, 0, 0)
	pr.Footer.RowGroups[0].Columns[0].ColumnIndexOffset = nil
	pr.Footer.RowGroups[0].Columns[0].ColumnIndexLength = nil

	columnIndex, err := pr.ReadColumnIndex(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Nil(t, columnIndex)

	_, err = pr.ReadOffsetIndex(context.Background(), 1, 0)
	require.ErrorContains(t, err, "invalid row group index")

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("prefix")
	fileUnique := []byte("file-unique")
	encryptedColumnIndex := encryptGCMModule(t, key, encryption.AAD(aadPrefix, fileUnique, encryption.ModuleColumnIndex, 0, 0, 0), serializeThrift(t, format.NewColumnIndex()))
	badKeyReader := indexTestReader(encryptedColumnIndex, true, []byte("abcdef0123456789"), encryptionAlgorithm(aadPrefix, fileUnique), int32(len(encryptedColumnIndex)), 0)
	_, err = badKeyReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "decrypt index module")

	_, err = (&ParquetReader{}).ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "reader footer is nil")

	nilRowGroupReader := indexTestReader(nil, false, nil, nil, 0, 0)
	nilRowGroupReader.Footer.RowGroups[0] = nil
	_, err = nilRowGroupReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "row group 0 is nil")

	_, err = pr.ReadColumnIndex(context.Background(), 0, 1)
	require.ErrorContains(t, err, "invalid column index")

	plainMissingOffsetReader := indexTestReader(nil, false, nil, nil, 0, 0)
	plainMissingOffsetReader.Footer.RowGroups[0].Columns[0].OffsetIndexOffset = nil
	plainMissingOffsetReader.Footer.RowGroups[0].Columns[0].OffsetIndexLength = nil
	offsetIndex, err := plainMissingOffsetReader.ReadOffsetIndex(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Nil(t, offsetIndex)

	nilFileReader := indexTestReader(nil, false, nil, nil, 1, 0)
	nilFileReader.PFile = nil
	_, err = nilFileReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "file reader is nil")

	negativeLengthReader := indexTestReader(nil, false, nil, nil, -1, 0)
	_, err = negativeLengthReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "negative index length")

	invalidPlainReader := indexTestReader([]byte{0xff}, false, nil, nil, 1, 0)
	_, err = invalidPlainReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "read column index")

	missingAlgorithmReader := indexTestReader(encryptedColumnIndex, true, key, nil, int32(len(encryptedColumnIndex)), 0)
	_, err = missingAlgorithmReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "encrypted index missing file encryption algorithm")

	missingKeyReader := indexTestReader(encryptedColumnIndex, true, nil, encryptionAlgorithm(aadPrefix, fileUnique), int32(len(encryptedColumnIndex)), 0)
	_, err = missingKeyReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "decryption key required")

	truncatedEncryptedReader := indexTestReader([]byte{1, 2}, true, key, encryptionAlgorithm(aadPrefix, fileUnique), 2, 0)
	_, err = truncatedEncryptedReader.ReadColumnIndex(context.Background(), 0, 0)
	require.ErrorContains(t, err, "read encrypted index module")
}

func TestReadIndexChecksRangeAgainstFileSize(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	algorithm := encryptionAlgorithm([]byte("prefix"), []byte("file-unique"))
	file := serializeThrift(t, format.NewOffsetIndex())
	// An encrypted module prefix claiming almost 4 GiB.
	hugeModule := []byte{0xf0, 0xff, 0xff, 0xff}

	readColumnIndex := func(pr *ParquetReader) error {
		_, err := pr.ReadColumnIndex(context.Background(), 0, 0)
		return err
	}
	readOffsetIndex := func(pr *ParquetReader) error {
		_, err := pr.ReadOffsetIndex(context.Background(), 0, 0)
		return err
	}
	negativeOffset := indexTestReader(file, false, nil, nil, 1, 0)
	negativeOffset.Footer.RowGroups[0].Columns[0].ColumnIndexOffset = common.ToPtr(int64(-1))
	unknownSize := indexTestReader(file, false, nil, nil, 0, int32(len(file)))
	unknownSize.PFile = unknownSizeReader{unknownSize.PFile}

	tests := map[string]struct {
		reader *ParquetReader
		read   func(*ParquetReader) error
		errMsg string
	}{
		"plain-max-length": {
			reader: indexTestReader(file, false, nil, nil, math.MaxInt32, 0),
			read:   readColumnIndex,
			errMsg: fmt.Sprintf("index at offset 0 with length 2147483647 exceeds file size %d", len(file)),
		},
		"plain-past-end": {
			reader: indexTestReader(file, false, nil, nil, int32(len(file)), 1),
			read:   readOffsetIndex,
			errMsg: fmt.Sprintf("index at offset %d with length 1 exceeds file size %d", len(file), len(file)),
		},
		"plain-negative-offset": {
			reader: negativeOffset,
			read:   readColumnIndex,
			errMsg: fmt.Sprintf("index at offset -1 with length 1 exceeds file size %d", len(file)),
		},
		"plain-fills-file": {
			reader: indexTestReader(file, false, nil, nil, 0, int32(len(file))),
			read:   readOffsetIndex,
		},
		"plain-unknown-size": {
			reader: unknownSize,
			read:   readOffsetIndex,
		},
		"encrypted-max-length": {
			reader: indexTestReader(hugeModule, true, key, algorithm, math.MaxInt32, 0),
			read:   readColumnIndex,
			errMsg: "index at offset 0 with length 2147483647 exceeds file size 4",
		},
		// A zero length used to leave the module prefix unbounded.
		"encrypted-zero-length": {
			reader: indexTestReader(hugeModule, true, key, algorithm, 0, 0),
			read:   readColumnIndex,
			errMsg: "encrypted module too short: 0",
		},
		"encrypted-module-past-length": {
			reader: indexTestReader(hugeModule, true, key, algorithm, 4, 0),
			read:   readColumnIndex,
			errMsg: "encrypted module length 4294967280 exceeds available bytes 0",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := tc.read(tc.reader)
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

func TestReadIndexRangeIOErrors(t *testing.T) {
	t.Parallel()

	_, err := readIndexRange(&indexFailSeeker{}, 0, 1)
	require.ErrorContains(t, err, "seek to end of file")

	_, err = readIndexRange(&indexSizedSeeker{size: 1, failOffsetSeek: true}, 0, 1)
	require.ErrorContains(t, err, "seek to index offset 0")

	_, err = readIndexRange(&indexSizedSeeker{size: 1}, 0, 1)
	require.ErrorContains(t, err, "read index module")
}

// indexSizedSeeker reports a file size but returns no data.
type indexSizedSeeker struct {
	indexFailSeeker
	size           int64
	failOffsetSeek bool
}

func (f *indexSizedSeeker) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekEnd {
		return f.size + offset, nil
	}
	if f.failOffsetSeek {
		return 0, io.ErrClosedPipe
	}
	return offset, nil
}

type indexFailSeeker struct{}

func (f *indexFailSeeker) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (f *indexFailSeeker) Seek(int64, int) (int64, error) {
	return 0, io.ErrClosedPipe
}

func (f *indexFailSeeker) Close() error {
	return nil
}

func (f *indexFailSeeker) Open(string) (source.ParquetFileReader, error) {
	return nil, io.ErrClosedPipe
}

func (f *indexFailSeeker) Clone() (source.ParquetFileReader, error) {
	return nil, io.ErrClosedPipe
}

func indexTestReader(file []byte, encrypted bool, key []byte, algorithm *format.EncryptionAlgorithm, columnIndexLength, offsetIndexLength int32) *ParquetReader {
	columnIndexOffset := int64(0)
	offsetIndexOffset := int64(columnIndexLength)
	column := &format.ColumnChunk{
		ColumnIndexOffset: &columnIndexOffset,
		ColumnIndexLength: &columnIndexLength,
		OffsetIndexOffset: &offsetIndexOffset,
		OffsetIndexLength: &offsetIndexLength,
	}
	if encrypted {
		column.CryptoMetadata = &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		}
	}
	return &ParquetReader{
		PFile:     buffer.NewBufferReaderFromBytesNoAlloc(file),
		Footer:    &format.FileMetaData{EncryptionAlgorithm: algorithm, RowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{column}}}},
		footerKey: key,
	}
}

func encryptionAlgorithm(aadPrefix, fileUnique []byte) *format.EncryptionAlgorithm {
	return &format.EncryptionAlgorithm{
		AES_GCM_V1: &format.AesGcmV1{
			AadPrefix:     aadPrefix,
			AadFileUnique: fileUnique,
		},
	}
}
