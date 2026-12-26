package writer

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/reader"
	"github.com/parquet-tools/parquet/internal/schema"
)

// mixedRecord has a column-key name with an encrypted bloom filter between two plaintext
// columns with plain bloom filters.
type mixedRecord struct {
	ID    int64   `parquet:"name=id, type=INT64"`
	Name  string  `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, bloomfilter=true"`
	Score float64 `parquet:"name=score, type=DOUBLE"`
}

type plaintextDictionaryRecord struct {
	ID       int64  `parquet:"name=id, type=INT64"`
	Category string `parquet:"name=category, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Secret   string `parquet:"name=secret, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func writeMixedFile(t *testing.T, opts ...WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	base := []WriterOption{
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(64),
		WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		WithAADPrefix([]byte("mixed-test")),
		WithAADFileUnique([]byte("mixed-001")),
	}
	pw, err := NewParquetWriter(
		context.Background(), &buf,
		new(mixedRecord),
		append(base, opts...)...,
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), mixedRecord{ID: 1, Name: "alpha", Score: 1.1}))
	require.NoError(t, pw.Write(context.Background(), mixedRecord{ID: 2, Name: "beta", Score: 2.2}))
	require.NoError(t, pw.Write(context.Background(), mixedRecord{ID: 3, Name: "gamma", Score: 3.3}))
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

func writePlaintextDictionaryFile(t *testing.T, opts ...WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	base := []WriterOption{
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(64),
		WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		WithAADPrefix([]byte("plain-dict-test")),
		WithAADFileUnique([]byte("plain-dict-001")),
	}
	pw, err := NewParquetWriter(
		context.Background(), &buf,
		new(plaintextDictionaryRecord),
		append(base, opts...)...,
	)
	require.NoError(t, err)
	for i, category := range []string{"red", "blue", "red", "green", "blue", "red"} {
		require.NoError(t, pw.Write(context.Background(), plaintextDictionaryRecord{
			ID:       int64(i + 1),
			Category: category,
			Secret:   []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}[i],
		}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

func readCompactStructFrom(data []byte, offset int64, out thrift.TStruct) (int, error) {
	if offset < 0 || offset > int64(len(data)) {
		return 0, fmt.Errorf("offset %d outside buffer of size %d", offset, len(data))
	}
	buf := data[offset:]
	mem := thrift.NewTMemoryBufferLen(len(buf))
	if _, err := mem.Write(buf); err != nil {
		return 0, err
	}
	protocol := thrift.NewTCompactProtocolConf(mem, &thrift.TConfiguration{})
	if err := out.Read(context.Background(), protocol); err != nil {
		return 0, err
	}
	return len(buf) - int(mem.RemainingBytes()), nil
}

func rawPageHeaderAt(t *testing.T, data []byte, offset int64) (*format.PageHeader, int) {
	t.Helper()
	header := format.NewPageHeader()
	headerLen, err := readCompactStructFrom(data, offset, header)
	require.NoErrorf(t, err, "could not parse raw page header at offset %d", offset)
	require.Positive(t, headerLen)
	require.Positive(t, header.GetCompressedPageSize())
	bodyEnd := offset + int64(headerLen) + int64(header.GetCompressedPageSize())
	require.LessOrEqual(t, bodyEnd, int64(len(data)))
	return header, headerLen
}

func readPlaintextFooter(t *testing.T, data []byte) *format.FileMetaData {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12)
	require.Equal(t, common.MagicBytes, string(data[:4]))
	require.Equal(t, common.MagicBytes, string(data[len(data)-4:]))
	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	require.GreaterOrEqual(t, footerLen, 28)
	footerStart := len(data) - 8 - footerLen
	require.GreaterOrEqual(t, footerStart, 4)
	section := data[footerStart : len(data)-8]
	footerBytes := section[:len(section)-28]
	footer := format.NewFileMetaData()
	_, err := readCompactStructFrom(footerBytes, 0, footer)
	require.NoError(t, err)
	return footer
}

// TestMixedEncryptedFooterRoundTrip writes one column-key column and two plaintext columns
// and reads every row back with both keys.
func TestMixedEncryptedFooterRoundTrip(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"name"}, nameKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]mixedRecord, 3)
	//nolint:staticcheck
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []mixedRecord{
		{ID: 1, Name: "alpha", Score: 1.1},
		{ID: 2, Name: "beta", Score: 2.2},
		{ID: 3, Name: "gamma", Score: 3.3},
	}, rows)
}

// TestMixedEncryptedFooterMetadata checks that plaintext columns have no crypto metadata and
// the column-key column has ENCRYPTION_WITH_COLUMN_KEY.
func TestMixedEncryptedFooterMetadata(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"name"}, nameKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	require.NotEmpty(t, pr.Footer.RowGroups)
	rg := pr.Footer.RowGroups[0]
	require.Len(t, rg.Columns, 3)

	cols := make(map[string]*format.ColumnChunk, 3)
	for _, c := range rg.Columns {
		require.NotNil(t, c.MetaData)
		require.NotEmpty(t, c.MetaData.PathInSchema)
		leaf := c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1]
		cols[leaf] = c
	}

	require.Nil(t, cols["id"].CryptoMetadata)
	require.Empty(t, cols["id"].EncryptedColumnMetadata)
	require.Nil(t, cols["score"].CryptoMetadata)
	require.Empty(t, cols["score"].EncryptedColumnMetadata)

	require.NotNil(t, cols["name"].CryptoMetadata)
	require.True(t, cols["name"].CryptoMetadata.IsSetENCRYPTION_WITH_COLUMN_KEY())
}

// TestMixedEncryptedFooterPartialRead checks that, without the column key, plaintext columns
// read by path and full rows fail.
func TestMixedEncryptedFooterPartialRead(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { _ = pr.ReadStop(context.Background()) }()

	//nolint:staticcheck
	idValues, _, _, err := pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"id"}), 3)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), int64(2), int64(3)}, idValues)

	//nolint:staticcheck
	require.NoError(t, pr.Reset(context.Background()))

	//nolint:staticcheck
	scoreValues, _, _, err := pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"score"}), 3)
	require.NoError(t, err)
	require.Equal(t, []any{1.1, 2.2, 3.3}, scoreValues)

	//nolint:staticcheck
	require.NoError(t, pr.Reset(context.Background()))

	//nolint:staticcheck
	_, _, _, err = pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"name"}), 3)
	require.Error(t, err)
	require.ErrorContains(t, err, "decryption key required for column")
}

// TestMixedAllColumnsPlaintextWithEncryptedFooter checks that an encrypted footer with no
// ColumnKeys, leaving every column plaintext, is valid.
func TestMixedAllColumnsPlaintextWithEncryptedFooter(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]mixedRecord, 3)
	//nolint:staticcheck
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []mixedRecord{
		{ID: 1, Name: "alpha", Score: 1.1},
		{ID: 2, Name: "beta", Score: 2.2},
		{ID: 3, Name: "gamma", Score: 3.3},
	}, rows)

	rg := pr.Footer.RowGroups[0]
	for _, c := range rg.Columns {
		require.Nilf(t, c.CryptoMetadata, "column %v should be plaintext", c.MetaData.PathInSchema)
	}

	//nolint:staticcheck
	_, err = reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "decryption key required for footer")
}

// TestMixedFooterKeyColumn checks that WithColumnEncrypted(path, ColumnFooterKey()) encrypts one
// column with the footer key and leaves its siblings plaintext.
func TestMixedFooterKeyColumn(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnFooterKey()),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]mixedRecord, 3)
	//nolint:staticcheck
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []mixedRecord{
		{ID: 1, Name: "alpha", Score: 1.1},
		{ID: 2, Name: "beta", Score: 2.2},
		{ID: 3, Name: "gamma", Score: 3.3},
	}, rows)

	rg := pr.Footer.RowGroups[0]
	cols := make(map[string]*format.ColumnChunk, len(rg.Columns))
	for _, c := range rg.Columns {
		cols[c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1]] = c
	}
	require.NotNil(t, cols["name"].CryptoMetadata)
	require.True(t, cols["name"].CryptoMetadata.IsSetENCRYPTION_WITH_FOOTER_KEY())
	require.Nil(t, cols["id"].CryptoMetadata)
	require.Nil(t, cols["score"].CryptoMetadata)
}

// TestMixedPlaintextFooterRoundTrip covers a plaintext footer with
// mixed columns. A reader with the footer key reads successfully.
func TestMixedPlaintextFooterRoundTrip(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
		WithPlaintextFooter(true),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"name"}, nameKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]mixedRecord, 3)
	//nolint:staticcheck
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []mixedRecord{
		{ID: 1, Name: "alpha", Score: 1.1},
		{ID: 2, Name: "beta", Score: 2.2},
		{ID: 3, Name: "gamma", Score: 3.3},
	}, rows)
}

// TestMixedPlaintextFooterMetadataStripping checks that under a plaintext footer only encrypted
// columns lose their plaintext statistics.
func TestMixedPlaintextFooterMetadataStripping(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
		WithPlaintextFooter(true),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"name"}, nameKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rg := pr.Footer.RowGroups[0]
	cols := make(map[string]*format.ColumnChunk, len(rg.Columns))
	for _, c := range rg.Columns {
		cols[c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1]] = c
	}

	// Plaintext columns keep their statistics.
	require.NotNil(t, cols["id"].MetaData.Statistics)
	require.NotNil(t, cols["score"].MetaData.Statistics)

	// The reader restores stripped statistics from EncryptedColumnMetadata when
	// it has the key, so parse the raw footer instead.
	//nolint:staticcheck
	prRaw, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { _ = prRaw.ReadStop(context.Background()) }()
	rgRaw := prRaw.Footer.RowGroups[0]
	for _, c := range rgRaw.Columns {
		if !strings.EqualFold(c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1], "name") {
			continue
		}
		require.NotEmpty(t, c.EncryptedColumnMetadata,
			"encrypted column-key column under plaintext footer must store EncryptedColumnMetadata")
	}

	rawFooter := readPlaintextFooter(t, data)
	var rawID, rawName, rawScore *format.ColumnChunk
	for _, c := range rawFooter.RowGroups[0].Columns {
		leaf := c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1]
		switch {
		case strings.EqualFold(leaf, "id"):
			rawID = c
		case strings.EqualFold(leaf, "name"):
			rawName = c
		case strings.EqualFold(leaf, "score"):
			rawScore = c
		}
	}
	require.NotNil(t, rawID)
	require.NotNil(t, rawName)
	require.NotNil(t, rawScore)
	require.NotNil(t, rawID.MetaData.Statistics)
	require.NotNil(t, rawScore.MetaData.Statistics)
	require.Nil(t, rawName.MetaData.Statistics)
	require.Nil(t, rawName.MetaData.SizeStatistics)
	require.Nil(t, rawName.MetaData.GeospatialStatistics)
}

// TestMixedPlaintextPageRawVerification parses plaintext columns' raw pages and checks their body
// lengths, and that the encrypted sibling's page does not parse.
func TestMixedPlaintextPageRawVerification(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	secretKey := []byte("abcdef0123456789")

	data := writePlaintextDictionaryFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"secret"}, ColumnKey(secretKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(plaintextDictionaryRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"secret"}, secretKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { _ = pr.ReadStop(context.Background()) }()

	rg := pr.Footer.RowGroups[0]
	cols := make(map[string]*format.ColumnChunk, len(rg.Columns))
	for _, c := range rg.Columns {
		cols[c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1]] = c
	}

	categoryCol := cols["category"]
	require.Nil(t, categoryCol.CryptoMetadata)
	require.NotNil(t, categoryCol.MetaData)
	require.NotNil(t, categoryCol.MetaData.DictionaryPageOffset)

	columnStart := *categoryCol.MetaData.DictionaryPageOffset
	columnEnd := columnStart + categoryCol.MetaData.TotalCompressedSize

	dictHeader, dictHeaderLen := rawPageHeaderAt(t, data, *categoryCol.MetaData.DictionaryPageOffset)
	require.Equal(t, format.PageType_DICTIONARY_PAGE, dictHeader.GetType())
	require.Equal(t, format.Encoding_PLAIN, dictHeader.DictionaryPageHeader.GetEncoding())
	dictBodyEnd := *categoryCol.MetaData.DictionaryPageOffset + int64(dictHeaderLen) + int64(dictHeader.GetCompressedPageSize())
	require.LessOrEqual(t, dictBodyEnd, categoryCol.MetaData.DataPageOffset)

	dataHeader, dataHeaderLen := rawPageHeaderAt(t, data, categoryCol.MetaData.DataPageOffset)
	require.Equal(t, format.PageType_DATA_PAGE, dataHeader.GetType())
	require.Contains(t, []format.Encoding{format.Encoding_PLAIN_DICTIONARY, format.Encoding_RLE_DICTIONARY}, dataHeader.DataPageHeader.GetEncoding())
	dataBodyEnd := categoryCol.MetaData.DataPageOffset + int64(dataHeaderLen) + int64(dataHeader.GetCompressedPageSize())
	require.LessOrEqual(t, dataBodyEnd, columnEnd)

	secretCol := cols["secret"]
	require.NotNil(t, secretCol.CryptoMetadata)
	require.True(t, secretCol.CryptoMetadata.IsSetENCRYPTION_WITH_COLUMN_KEY())
	encryptedHeader := format.NewPageHeader()
	_, err = readCompactStructFrom(data, secretCol.MetaData.DataPageOffset, encryptedHeader)
	require.Error(t, err, "encrypted page bytes must not parse as a plaintext page header")

	//nolint:staticcheck
	prNoColumnKey, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(plaintextDictionaryRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { _ = prNoColumnKey.ReadStop(context.Background()) }()
	//nolint:staticcheck
	values, _, _, err := prNoColumnKey.ReadColumn(context.Background(), leafIndex(t, prNoColumnKey.SchemaHandler, columnpath.Path{"category"}), 6)
	require.NoError(t, err)
	require.Equal(t, []any{"red", "blue", "red", "green", "blue", "red"}, values)
}

// threeWayRecord has plaintext, footer-key and column-key columns in one row group, with
// dictionary encoding and bloom filters across them to cover every module path.
type threeWayRecord struct {
	PlainID    int64   `parquet:"name=plain_id, type=INT64"`
	FooterTag  string  `parquet:"name=footer_tag, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, bloomfilter=true"`
	SecretName string  `parquet:"name=secret_name, type=BYTE_ARRAY, convertedtype=UTF8, bloomfilter=true"`
	PlainScore float64 `parquet:"name=plain_score, type=DOUBLE, bloomfilter=true"`
}

func writeThreeWayFile(t *testing.T, opts ...WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	base := []WriterOption{
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(64),
		WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		WithAADPrefix([]byte("three-way")),
		WithAADFileUnique([]byte("three-way-001")),
	}
	pw, err := NewParquetWriter(
		context.Background(), &buf,
		new(threeWayRecord),
		append(base, opts...)...,
	)
	require.NoError(t, err)
	for i, name := range []string{"alpha", "beta", "gamma", "alpha", "beta"} {
		require.NoError(t, pw.Write(context.Background(), threeWayRecord{
			PlainID:    int64(i + 1),
			FooterTag:  []string{"red", "blue", "red", "green", "blue"}[i],
			SecretName: name,
			PlainScore: float64(i+1) * 1.1,
		}))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

// TestThreeWayMixRoundTrip checks that plaintext, footer-key and column-key columns round-trip
// together in one row group.
func TestThreeWayMixRoundTrip(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeThreeWayFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"footer_tag"}, ColumnFooterKey()),
		WithColumnEncrypted(columnpath.Path{"secret_name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(threeWayRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"secret_name"}, nameKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]threeWayRecord, 5)
	//nolint:staticcheck
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []threeWayRecord{
		{PlainID: 1, FooterTag: "red", SecretName: "alpha", PlainScore: 1.1},
		{PlainID: 2, FooterTag: "blue", SecretName: "beta", PlainScore: 2.2},
		{PlainID: 3, FooterTag: "red", SecretName: "gamma", PlainScore: 3.3000000000000003},
		{PlainID: 4, FooterTag: "green", SecretName: "alpha", PlainScore: 4.4},
		{PlainID: 5, FooterTag: "blue", SecretName: "beta", PlainScore: 5.5},
	}, rows)

	// Verify the footer carries the expected CryptoMetadata variants.
	rg := pr.Footer.RowGroups[0]
	cols := make(map[string]*format.ColumnChunk, len(rg.Columns))
	for _, c := range rg.Columns {
		cols[c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1]] = c
	}
	require.Nil(t, cols["plain_id"].CryptoMetadata)
	require.Nil(t, cols["plain_score"].CryptoMetadata)
	require.NotNil(t, cols["footer_tag"].CryptoMetadata)
	require.True(t, cols["footer_tag"].CryptoMetadata.IsSetENCRYPTION_WITH_FOOTER_KEY())
	require.NotNil(t, cols["secret_name"].CryptoMetadata)
	require.True(t, cols["secret_name"].CryptoMetadata.IsSetENCRYPTION_WITH_COLUMN_KEY())
}

// TestThreeWayBloomFilterAccess verifies bloom-filter lookups for each
// classification when the appropriate keys are configured.
func TestThreeWayBloomFilterAccess(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeThreeWayFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"footer_tag"}, ColumnFooterKey()),
		WithColumnEncrypted(columnpath.Path{"secret_name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(threeWayRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"secret_name"}, nameKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	// Plaintext column bloom filter - accessible with no special key,
	// but the reader still needs the footer key to open the file.
	//nolint:staticcheck
	found, err := pr.BloomFilterCheck(context.Background(), 0, leafIndex(t, pr.SchemaHandler, columnpath.Path{"plain_score"}), 1.1)
	require.NoError(t, err)
	require.True(t, found)

	// Footer-key column bloom filter - decrypts with the footer key.
	//nolint:staticcheck
	found, err = pr.BloomFilterCheck(context.Background(), 0, leafIndex(t, pr.SchemaHandler, columnpath.Path{"footer_tag"}), "red")
	require.NoError(t, err)
	require.True(t, found)

	// Column-key column bloom filter - decrypts with the column key.
	//nolint:staticcheck
	found, err = pr.BloomFilterCheck(context.Background(), 0, leafIndex(t, pr.SchemaHandler, columnpath.Path{"secret_name"}), "alpha")
	require.NoError(t, err)
	require.True(t, found)

	// Sizes read the bloom filter header alone, decrypting it per classification.
	for _, column := range []string{"plain_score", "footer_tag", "secret_name"} {
		size, err := pr.BloomFilterSize(context.Background(), 0, leafIndex(t, pr.SchemaHandler, columnpath.Path{column}))
		require.NoError(t, err, column)
		require.Equal(t, int32(1024), size, column)
	}
}

// TestThreeWayColumnIndexAccess checks column index lookups for each kind of column given its
// keys; plaintext indexes need no decryption.
func TestThreeWayColumnIndexAccess(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeThreeWayFile(
		t,
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"footer_tag"}, ColumnFooterKey()),
		WithColumnEncrypted(columnpath.Path{"secret_name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(threeWayRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"secret_name"}, nameKey),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rg := pr.Footer.RowGroups[0]
	require.Len(t, rg.Columns, 4)
	for i := range rg.Columns {
		//nolint:staticcheck
		idx, err := pr.ReadColumnIndex(context.Background(), 0, i)
		require.NoErrorf(t, err, "column %d ColumnIndex must decode under configured keys", i)
		require.NotNil(t, idx)
		//nolint:staticcheck
		off, err := pr.ReadOffsetIndex(context.Background(), 0, i)
		require.NoErrorf(t, err, "column %d OffsetIndex must decode under configured keys", i)
		require.NotNil(t, off)
	}
}

// TestMixedPlaintextFooterNoKeyOpens checks that a plaintext-footer file opens and reads its
// plaintext columns without keys, leaving the signature unverified.
func TestMixedPlaintextFooterNoKeyOpens(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	data := writeMixedFile(
		t,
		WithFooterKey(footerKey),
		WithPlaintextFooter(true),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey)),
	)

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(mixedRecord),
		// no keys at all
	)
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { _ = pr.ReadStop(context.Background()) }()

	//nolint:staticcheck
	idValues, _, _, err := pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, columnpath.Path{"id"}), 3)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), int64(2), int64(3)}, idValues)
}

// TestColumnEncryptedInvalidPathFailsValidation checks that a path matching no leaf fails writer
// construction under every option.
func TestColumnEncryptedInvalidPathFailsValidation(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	otherKey := []byte("abcdef0123456789")

	cases := []struct {
		name string
		opt  WriterOption
	}{
		{"footer-key (zero-opt)", WithColumnEncrypted(columnpath.Path{"invalid_name"})},
		{"footer-key (explicit)", WithColumnEncrypted(columnpath.Path{"invalid_name"}, ColumnFooterKey())},
		{"column-key literal", WithColumnEncrypted(columnpath.Path{"invalid_name"}, ColumnKey(otherKey))},
		{"column-key by metadata", WithColumnEncrypted(columnpath.Path{"invalid_name"}, ColumnKeyByMetadata([]byte("kid")))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := createTestParquetWriter(
				new(mixedRecord),
				WithFooterKey(footerKey),
				WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return otherKey, nil }),
				tc.opt,
			)
			require.Error(t, err)
			require.ErrorContains(t, err, `path invalid_name does not match any schema column`)
			require.ErrorContains(t, err, "does not match any schema column")
		})
	}
}

func TestEncryptedWriterColumnOrdinalLimit(t *testing.T) {
	const limit = 1 << 15
	pw, _, err := createTestParquetWriter(new(encryptedWriterRecord), WithFooterKey([]byte("0123456789abcdef")))
	require.NoError(t, err)
	wide := func(columns int) *schema.SchemaHandler {
		elements := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(columns))}}
		for i := range columns {
			elements = append(elements, &format.SchemaElement{Name: fmt.Sprintf("c%d", i), Type: common.ToPtr(format.Type_INT32), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)})
		}
		sh, err := schema.NewSchemaHandlerFromSchemaList(elements)
		require.NoError(t, err)
		return sh
	}
	pw.SchemaHandler = wide(limit + 1)
	require.ErrorContains(t, pw.validateEncryptionColumnKeys(), "column ordinal 32768")
	pw.SchemaHandler = wide(limit)
	require.NoError(t, pw.validateEncryptionColumnKeys())
}

// TestColumnStateFollowsReplacedSchema pins that per-column state is rebuilt by leaf for each schema set
// later, even one that reorders the columns, and restored when a replacement is rejected.
func TestColumnStateFollowsReplacedSchema(t *testing.T) {
	const first = `{"Tag": "name=first_root", "Fields": [
		{"Tag": "name=id, type=INT64, bloomfilter=true"},
		{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=GZIP:1"}]}`
	// The columns in the other order, under another root, with other Go names and options.
	const second = `{"Tag": "name=second_root", "Fields": [
		{"Tag": "name=name, inname=Label, type=BYTE_ARRAY, convertedtype=UTF8, compression=ZSTD:3"},
		{"Tag": "name=id, inname=Ident, type=INT64, bloomfilter=true"}]}`
	// Lacking the encrypted column, this is rejected after its compressors and bloom filters are built.
	const missing = `{"Tag": "name=third_root", "Fields": [{"Tag": "name=id, type=INT64, compression=GZIP:9, bloomfilter=true"}]}`
	type row struct {
		Ident int64
		Label string
	}
	ctx := t.Context()
	footerKey, nameKey := []byte("0123456789abcdef"), []byte("abcdef0123456789")
	pw, buf, err := createTestParquetWriter(nil, WithNP(1), WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey, []byte("name-key"))),
	)
	require.NoError(t, err)
	require.NoError(t, pw.SetSchemaHandlerFromJSON(first))
	// A count set for the first schema's leaf 0 is dropped, so it cannot land on the next schema's leaf 0.
	require.NoError(t, pw.SetDistinctCount(leafIndex(t, pw.SchemaHandler, columnpath.Path{"id"}), 0))
	require.NoError(t, pw.SetSchemaHandlerFromJSON(second))
	require.NoError(t, pw.SetDistinctCount(leafIndex(t, pw.SchemaHandler, columnpath.Path{"id"}), 2))
	// A compressor sets only the level, so check it here: reading back would not notice a wrong one.
	require.Len(t, pw.columnCompressors, 1)
	nameCompressor := pw.columnCompressors[0]
	require.NotNil(t, nameCompressor)
	require.ErrorContains(t, pw.SetSchemaHandlerFromJSON(missing), "WithColumnEncrypted: path name does not match any schema column")
	require.Len(t, pw.columnCompressors, 1)
	require.Same(t, nameCompressor, pw.columnCompressors[0])

	for _, r := range []row{{1, "alpha"}, {2, "beta"}} {
		require.NoError(t, pw.Write(ctx, r))
	}
	require.NoError(t, pw.WriteStop(ctx))

	type readRow struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		ID   int64  `parquet:"name=id, type=INT64"`
	}
	data := buf.Bytes()
	//nolint:staticcheck
	pr, err := reader.NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(readRow),
		reader.WithFooterKey(footerKey), reader.WithColumnKey(columnpath.Path{"name"}, nameKey))
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
	got := make([]readRow, 2)
	//nolint:staticcheck
	require.NoError(t, pr.Read(ctx, &got), "each column decompresses with the codec its chunk names")
	require.Equal(t, []readRow{{"alpha", 1}, {"beta", 2}}, got)

	columns := pr.Footer.RowGroups[0].Columns
	require.Len(t, columns, 2)
	name, id := columns[0], columns[1]
	require.Equal(t, []string{"name"}, name.MetaData.PathInSchema)
	require.Equal(t, []byte("name-key"), name.CryptoMetadata.GetENCRYPTION_WITH_COLUMN_KEY().GetKeyMetadata())
	require.Nil(t, id.CryptoMetadata, "the id column is not listed, so it is plaintext")
	require.Equal(t, format.CompressionCodec_ZSTD, name.MetaData.GetCodec())

	require.False(t, name.MetaData.IsSetBloomFilterOffset())
	require.True(t, id.MetaData.IsSetBloomFilterOffset())
	for value, want := range map[int64]bool{2: true, 99: false} {
		found, err := pr.BloomFilterCheck(ctx, 0, leafIndex(t, pr.SchemaHandler, columnpath.Path{"id"}), value)
		require.NoError(t, err)
		require.Equal(t, want, found, value)
	}

	require.NotNil(t, name.MetaData.Statistics)
	require.False(t, name.MetaData.Statistics.IsSetDistinctCount())
	require.Equal(t, int64(2), id.MetaData.GetStatistics().GetDistinctCount())
}

// collidingRecord gives Go field Foo the file name Bar while Go field Bar is file column baz, so
// any lookup that takes a file name for a Go name picks the other column.
type collidingRecord struct {
	Foo int64  `parquet:"name=Bar, type=INT64, bloomfilter=true"`
	Bar string `parquet:"name=baz, type=BYTE_ARRAY, convertedtype=UTF8, bloomfilter=true"`
}

func TestEncryptionResolvesFileNamesAfterRename(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	barKey := []byte("Bar-key-01234567")
	bazKey := []byte("baz-key-01234567")
	const (
		plain  = "plaintext"
		footer = "footer key"
		column = "column key"
	)
	tests := []struct {
		name       string
		opts       []WriterOption
		columnKeys []reader.ReaderOption
		want       map[string]string
	}{
		{
			"column key on baz",
			[]WriterOption{WithColumnEncrypted(columnpath.Path{"baz"}, ColumnKey(bazKey))},
			[]reader.ReaderOption{reader.WithColumnKey(columnpath.Path{"baz"}, bazKey)},
			map[string]string{"Bar": plain, "baz": column},
		},
		{
			"column key on Bar",
			[]WriterOption{WithColumnEncrypted(columnpath.Path{"Bar"}, ColumnKey(barKey))},
			[]reader.ReaderOption{reader.WithColumnKey(columnpath.Path{"Bar"}, barKey)},
			map[string]string{"Bar": column, "baz": plain},
		},
		{
			"a column key on each",
			[]WriterOption{WithColumnEncrypted(columnpath.Path{"Bar"}, ColumnKey(barKey)), WithColumnEncrypted(columnpath.Path{"baz"}, ColumnKey(bazKey))},
			[]reader.ReaderOption{reader.WithColumnKey(columnpath.Path{"Bar"}, barKey), reader.WithColumnKey(columnpath.Path{"baz"}, bazKey)},
			map[string]string{"Bar": column, "baz": column},
		},
		{
			"footer key on Bar",
			[]WriterOption{WithColumnEncrypted(columnpath.Path{"Bar"})},
			nil,
			map[string]string{"Bar": footer, "baz": plain},
		},
		{
			"footer key on Bar, column key on baz",
			[]WriterOption{WithColumnEncrypted(columnpath.Path{"Bar"}), WithColumnEncrypted(columnpath.Path{"baz"}, ColumnKey(bazKey))},
			[]reader.ReaderOption{reader.WithColumnKey(columnpath.Path{"baz"}, bazKey)},
			map[string]string{"Bar": footer, "baz": column},
		},
	}
	rows := []collidingRecord{{Foo: 1, Bar: "alpha"}, {Foo: 2, Bar: "beta"}, {Foo: 3, Bar: "gamma"}}
	for _, tt := range tests {
		for _, plaintextFooter := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, plaintext footer %t", tt.name, plaintextFooter), func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				var buf bytes.Buffer
				opts := append([]WriterOption{WithNP(1), WithFooterKey(footerKey), WithPlaintextFooter(plaintextFooter)}, tt.opts...)
				pw, err := NewParquetWriter(ctx, &buf, new(collidingRecord), opts...)
				require.NoError(t, err)
				for _, row := range rows {
					require.NoError(t, pw.Write(ctx, row))
				}
				require.NoError(t, pw.WriteStop(ctx))
				data := buf.Bytes()

				//nolint:staticcheck
				pr, err := reader.NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(collidingRecord),
					append([]reader.ReaderOption{reader.WithFooterKey(footerKey)}, tt.columnKeys...)...)
				require.NoError(t, err)
				//nolint:staticcheck
				defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
				got := make([]collidingRecord, len(rows))
				//nolint:staticcheck
				require.NoError(t, pr.Read(ctx, &got))
				require.Equal(t, rows, got)

				// Each chunk names its own file column, and its indexes and bloom filter are written and decrypt.
				probes := map[string][2]any{"Bar": {int64(1), int64(99)}, "baz": {"alpha", "zzz"}}
				for i, chunk := range pr.Footer.RowGroups[0].Columns {
					name := chunk.MetaData.PathInSchema[0]
					switch tt.want[name] {
					case plain:
						require.Nil(t, chunk.CryptoMetadata, name)
					case footer:
						require.True(t, chunk.GetCryptoMetadata().IsSetENCRYPTION_WITH_FOOTER_KEY(), name)
					case column:
						require.Equal(t, []string{name}, chunk.GetCryptoMetadata().GetENCRYPTION_WITH_COLUMN_KEY().GetPathInSchema(), name)
					}
					columnIndex, err := pr.ReadColumnIndex(ctx, 0, i)
					require.NoError(t, err, name)
					require.NotNil(t, columnIndex, name)
					offsetIndex, err := pr.ReadOffsetIndex(ctx, 0, i)
					require.NoError(t, err, name)
					require.NotNil(t, offsetIndex, name)
					require.True(t, chunk.MetaData.IsSetBloomFilterOffset(), name)
					found, err := pr.BloomFilterCheck(ctx, 0, leafIndex(t, pr.SchemaHandler, columnpath.Path{name}), probes[name][0])
					require.NoError(t, err, name)
					require.True(t, found, name)
					found, err = pr.BloomFilterCheck(ctx, 0, leafIndex(t, pr.SchemaHandler, columnpath.Path{name}), probes[name][1])
					require.NoError(t, err, name)
					require.False(t, found, name)
				}

				if plaintextFooter {
					// Only plaintext columns keep statistics in a plaintext footer.
					for _, chunk := range readPlaintextFooter(t, data).RowGroups[0].Columns {
						name := chunk.MetaData.PathInSchema[0]
						require.Equal(t, tt.want[name] == plain, chunk.MetaData.Statistics != nil, name)
					}
				}
			})
		}
	}
}
