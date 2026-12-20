package reader

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/writer"
)

type encryptedReaderRecord struct {
	ID   int32  `parquet:"name=id, type=INT32"`
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

func applyReaderOptionsForTest(t *testing.T, pr *ParquetReader, opts ...ReaderOption) {
	t.Helper()

	// These tests build minimal readers to exercise footer and encryption helper
	// paths directly. The public option API remains constructor-only.
	for _, opt := range opts {
		opt.apply(pr)
	}
}

const (
	encryptedFooterFile  = "../../build/testdata/encrypt_columns_and_footer.parquet.encrypted"
	plaintextFooterFile  = "../../build/testdata/encrypt_columns_plaintext_footer.parquet.encrypted"
	aadDisabledFile      = "../../build/testdata/encrypt_columns_and_footer_disable_aad_storage.parquet.encrypted"
	ctrFile              = "../../build/testdata/encrypt_columns_and_footer_ctr.parquet.encrypted"
	uniformEncryptedFile = "../../build/testdata/uniform_encryption.parquet.encrypted"
)

var encryptionKeys = map[string][]byte{
	"kf":  []byte("0123456789012345"),
	"kc1": []byte("1234567890123450"),
	"kc2": []byte("1234567890123451"),
}

func retrieveEncryptionKey(_ context.Context, keyMetadata []byte) ([]byte, error) {
	id := string(keyMetadata)
	if id == "" {
		id = "kf"
	}
	key, ok := encryptionKeys[id]
	if !ok {
		return nil, fmt.Errorf("unknown key ID: %q", id)
	}
	return key, nil
}

func TestInteropEncryptedFooter(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(context.Background(), encryptedFooterFile, nil, WithKeyRetriever(retrieveEncryptionKey))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Positive(t, pr.GetNumRows())
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	require.NotEmpty(t, rows)
}

func TestInteropEncryptedFooter_WrongKey(t *testing.T) {
	t.Parallel()
	wrongKey := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}
	_, err := OpenFile(context.Background(), encryptedFooterFile, nil, WithFooterKey(wrongKey))
	require.ErrorContains(t, err, "read footer")
}

func TestInteropEncryptedFooter_FooterKeyOnly_PartialColumnRead(t *testing.T) {
	t.Parallel()
	// Column-key columns carry no plaintext metadata, so a footer-key reader opens the file and fails
	// only on reading them.
	pr, err := OpenFile(context.Background(), encryptedFooterFile, nil, WithFooterKey(encryptionKeys["kf"]))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	values, _, _, err := pr.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, pr, "boolean_field"), 1)
	require.NoError(t, err)
	require.NotEmpty(t, values)

	require.NoError(t, pr.Reset(context.Background()))
	_, _, _, err = pr.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, pr, "double_field"), 1)
	require.ErrorContains(t, err, "decryption key required for column double_field")
}

func TestInteropPlaintextFooter(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(
		context.Background(), plaintextFooterFile, nil,
		WithFooterKey(encryptionKeys["kf"]),
		WithColumnKey("double_field", encryptionKeys["kc1"]),
		WithColumnKey("float_field", encryptionKeys["kc2"]),
	)
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Positive(t, pr.GetNumRows())
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	require.NotEmpty(t, rows)
}

func TestInteropPlaintextFooter_NoKey_OpensWithSchema(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(context.Background(), plaintextFooterFile, nil)
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Positive(t, pr.GetNumRows())
	require.NotEmpty(t, pr.SchemaHandler.ValueColumns)
}

func TestInteropPlaintextFooter_NoKey_PartialColumnRead(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(context.Background(), plaintextFooterFile, nil)
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	plaintextPath := valueColumnPathWithLeaf(t, pr, "boolean_field")
	values, _, _, err := pr.ReadColumnByPath(context.Background(), plaintextPath, 1)
	require.NoError(t, err)
	require.NotEmpty(t, values)

	require.NoError(t, pr.Reset(context.Background()))

	encryptedPath := valueColumnPathWithLeaf(t, pr, "double_field")
	_, _, _, err = pr.ReadColumnByPath(context.Background(), encryptedPath, 1)
	require.ErrorContains(t, err, "decryption key required for column double_field")
}

func TestInteropPlaintextFooter_WrongFooterKey(t *testing.T) {
	t.Parallel()
	wrongKey := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}
	_, err := OpenFile(
		context.Background(), plaintextFooterFile, nil,
		WithFooterKey(wrongKey),
		WithColumnKey("double_field", encryptionKeys["kc1"]),
		WithColumnKey("float_field", encryptionKeys["kc2"]),
	)
	require.ErrorContains(t, err, "verify plaintext footer signature")
}

func TestInteropAADPrefix(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(
		context.Background(), aadDisabledFile, nil,
		WithKeyRetriever(retrieveEncryptionKey),
		WithAADPrefix([]byte("tester")),
	)
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Positive(t, pr.GetNumRows())
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	require.NotEmpty(t, rows)
}

func TestInteropAADPrefix_MissingAAD(t *testing.T) {
	t.Parallel()
	_, err := OpenFile(context.Background(), aadDisabledFile, nil, WithKeyRetriever(retrieveEncryptionKey))
	require.ErrorContains(t, err, "AAD prefix is required")
}

func TestInteropCTRMode(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(context.Background(), ctrFile, nil, WithKeyRetriever(retrieveEncryptionKey))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Positive(t, pr.GetNumRows())
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	require.NotEmpty(t, rows)
}

func TestInteropUniformEncryption_KeyRetriever(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(context.Background(), uniformEncryptedFile, nil, WithKeyRetriever(retrieveEncryptionKey))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Positive(t, pr.GetNumRows())
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	require.NotEmpty(t, rows)
}

func TestInteropUniformEncryption_FooterKey(t *testing.T) {
	t.Parallel()
	pr, err := OpenFile(context.Background(), uniformEncryptedFile, nil, WithFooterKey(encryptionKeys["kf"]))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	require.Positive(t, pr.GetNumRows())
	rows, err := pr.ReadByNumber(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	require.NotEmpty(t, rows)
}

func TestReadFooterEncryptedFooter(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer := minimalFileMetaData()
	file := buildEncryptedFooterFile(t, key, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{
		r: bytes.NewReader(file), fileSize: int64(len(file)),
	}
	applyReaderOptionsForTest(t, pr, WithFooterKey(key))

	require.NoError(t, pr.ReadFooter(context.Background()))
	require.NotNil(t, pr.FileCrypto)
	require.True(t, footer.Equals(pr.Footer))
}

func TestReadFooterDoesNotReloadAfterSuccessfulRead(t *testing.T) {
	t.Parallel()

	firstFooter := minimalFileMetaData()
	firstFooter.NumRows = 1
	secondFooter := minimalFileMetaData()
	secondFooter.NumRows = 2

	pr := &ParquetReader{r: bytes.NewReader(buildPlainFooterFile(t, firstFooter)), fileSize: int64(len(buildPlainFooterFile(t, firstFooter)))}
	require.NoError(t, pr.ReadFooter(context.Background()))
	loadedFooter := pr.Footer
	require.Equal(t, int64(1), pr.Footer.GetNumRows())

	pr.r = bytes.NewReader(buildPlainFooterFile(t, secondFooter))
	pr.fileSize = int64(len(buildPlainFooterFile(t, secondFooter)))
	require.NoError(t, pr.ReadFooter(context.Background()))
	require.Same(t, loadedFooter, pr.Footer)
	require.Equal(t, int64(1), pr.Footer.GetNumRows())
}

func TestReadFooterEncryptedFooterErrors(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	file := buildEncryptedFooterFile(t, key, aadPrefix, fileUnique, minimalFileMetaData())

	tests := []struct {
		name    string
		opts    []ReaderOption
		wantErr string
	}{
		{name: "missing key", wantErr: "decryption key required"},
		{name: "wrong key", opts: []ReaderOption{WithFooterKey([]byte("abcdef0123456789"))}, wantErr: "decrypt footer"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
			applyReaderOptionsForTest(t, pr, tt.opts...)
			err := pr.ReadFooter(context.Background())
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestReadFooterEncryptedFooterWithSuppliedAADPrefix(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("external-prefix")
	fileUnique := []byte("file-unique")
	footer := minimalFileMetaData()
	file := buildEncryptedFooterFileWithAlgorithm(t, key, aadPrefix, fileUnique, footer, &format.EncryptionAlgorithm{
		AES_GCM_V1: &format.AesGcmV1{
			AadFileUnique:   fileUnique,
			SupplyAadPrefix: boolPtr(true),
		},
	})

	t.Run("provided", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
		applyReaderOptionsForTest(t, pr, WithFooterKey(key), WithAADPrefix(aadPrefix))
		require.NoError(t, pr.ReadFooter(context.Background()))
		require.True(t, footer.Equals(pr.Footer))
	})

	t.Run("missing", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
		applyReaderOptionsForTest(t, pr, WithFooterKey(key))
		require.ErrorContains(t, pr.ReadFooter(context.Background()), "AAD prefix is required")
	})
}

func TestNewParquetReaderChecksSuppliedAADPrefixAgainstStored(t *testing.T) {
	t.Parallel()

	const storedPrefix = "orders"
	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	write := func(opts ...writer.WriterOption) []byte {
		ctx := context.Background()
		var out bytes.Buffer
		opts = append([]writer.WriterOption{
			writer.WithNP(1),
			writer.WithFooterKey(footerKey),
			writer.WithColumnEncrypted("name", writer.ColumnKey(nameKey)),
		}, opts...)
		pw, err := writer.NewParquetWriter(ctx, &out, new(encryptedReaderRecord), opts...)
		require.NoError(t, err)
		require.NoError(t, pw.Write(ctx, encryptedReaderRecord{ID: 1, Name: "alpha"}))
		require.NoError(t, pw.WriteStop(ctx))
		return out.Bytes()
	}
	encryptedFooter := write(writer.WithAADPrefix([]byte(storedPrefix)))
	encryptedFooterNoPrefix := write()
	plaintextFooter := write(writer.WithAADPrefix([]byte(storedPrefix)), writer.WithPlaintextFooter(true))

	allKeys := []ReaderOption{WithFooterKey(footerKey), WithColumnKey("name", nameKey)}
	columnKeyOnly := []ReaderOption{WithColumnKey("name", nameKey)}
	with := func(base []ReaderOption, prefix string) []ReaderOption {
		return append(append([]ReaderOption{}, base...), WithAADPrefix([]byte(prefix)))
	}

	// Mismatches must fail at open, even when the reader holds no key for the
	// footer and would otherwise touch only plaintext columns.
	tests := []struct {
		name    string
		data    []byte
		opts    []ReaderOption
		wantErr string
	}{
		{name: "encrypted footer no supplied prefix", data: encryptedFooter, opts: allKeys},
		{name: "encrypted footer matching prefix", data: encryptedFooter, opts: with(allKeys, storedPrefix)},
		{name: "encrypted footer mismatched prefix", data: encryptedFooter, opts: with(allKeys, "customers"), wantErr: "AAD prefix mismatch"},
		{name: "encrypted footer without prefix", data: encryptedFooterNoPrefix, opts: allKeys},
		{name: "prefix supplied for file without one", data: encryptedFooterNoPrefix, opts: with(allKeys, "expected"), wantErr: "not used for file encryption"},
		{name: "plaintext footer signed matching prefix", data: plaintextFooter, opts: with(allKeys, storedPrefix)},
		{name: "plaintext footer signed mismatched prefix", data: plaintextFooter, opts: with(allKeys, "customers"), wantErr: "AAD prefix mismatch"},
		{name: "plaintext footer unsigned matching prefix", data: plaintextFooter, opts: with(columnKeyOnly, storedPrefix)},
		{name: "plaintext footer unsigned mismatched prefix", data: plaintextFooter, opts: with(columnKeyOnly, "customers"), wantErr: "AAD prefix mismatch"},
		{name: "plaintext footer no keys mismatched prefix", data: plaintextFooter, opts: with(nil, "customers"), wantErr: "AAD prefix mismatch"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(tt.data), int64(len(tt.data)), new(encryptedReaderRecord), tt.opts...)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			got := make([]encryptedReaderRecord, 1)
			require.NoError(t, pr.Read(context.Background(), &got))
			require.Equal(t, encryptedReaderRecord{ID: 1, Name: "alpha"}, got[0])
			require.NoError(t, pr.ReadStop(context.Background()))
		})
	}
}

func TestReadFooterVerifiesPlaintextFooterSignature(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer := minimalFileMetaData()
	footer.EncryptionAlgorithm = &format.EncryptionAlgorithm{
		AES_GCM_V1: &format.AesGcmV1{
			AadPrefix:     aadPrefix,
			AadFileUnique: fileUnique,
		},
	}
	file := buildPlaintextEncryptedFooterFile(t, key, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	applyReaderOptionsForTest(t, pr, WithFooterKey(key))
	require.NoError(t, pr.ReadFooter(context.Background()))
	require.True(t, footer.Equals(pr.Footer))

	badKeyReader := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	applyReaderOptionsForTest(t, badKeyReader, WithFooterKey([]byte("abcdef0123456789")))
	require.ErrorContains(t, badKeyReader.ReadFooter(context.Background()), "verify plaintext footer signature")
}

func TestReadFooterPlaintextFooterDoesNotRequireKey(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer := minimalFileMetaData()
	footer.EncryptionAlgorithm = encryptionAlgorithm(aadPrefix, fileUnique)
	file := buildPlaintextEncryptedFooterFile(t, key, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	require.NoError(t, pr.ReadFooter(context.Background()))
	require.True(t, footer.Equals(pr.Footer))
}

func TestReadFooterPlaintextFooterMixedColumnsSkipsMissingColumnKeys(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	columnKey := []byte("abcdef0123456789")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer, plaintextMeta, encryptedPlaceholder, wantEncryptedMeta := fileMetaDataWithMixedPlainAndEncryptedColumns(
		t,
		columnKey,
		aadPrefix,
		fileUnique,
	)
	file := buildPlaintextEncryptedFooterFile(t, footerKey, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	require.NoError(t, pr.ReadFooter(context.Background()))
	require.True(t, plaintextMeta.Equals(pr.Footer.RowGroups[0].Columns[0].MetaData))
	require.True(t, encryptedPlaceholder.Equals(pr.Footer.RowGroups[0].Columns[1].MetaData))

	withColumnKey := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	applyReaderOptionsForTest(t, withColumnKey, WithColumnKey("encrypted_leaf", columnKey))
	require.NoError(t, withColumnKey.ReadFooter(context.Background()))
	require.True(t, plaintextMeta.Equals(withColumnKey.Footer.RowGroups[0].Columns[0].MetaData))
	require.True(t, wantEncryptedMeta.Equals(withColumnKey.Footer.RowGroups[0].Columns[1].MetaData))
}

func TestNewParquetReaderPlaintextFooterMixedColumnsDoesNotRequireUnreadColumnKey(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	columnKey := []byte("abcdef0123456789")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer, _, _, _ := fileMetaDataWithMixedPlainAndEncryptedColumns(t, columnKey, aadPrefix, fileUnique)
	file := buildPlaintextEncryptedFooterFile(t, footerKey, aadPrefix, fileUnique, footer)

	pr, err := NewParquetReader(context.Background(), bytes.NewReader(file), int64(len(file)), nil)
	require.NoError(t, err)
	require.Len(t, pr.ColumnBuffers, 2)
	var encryptedBuffer *ColumnBufferType
	for _, columnBuffer := range pr.ColumnBuffers {
		if columnBuffer.ChunkHeader != nil && columnBuffer.ChunkHeader.GetCryptoMetadata() != nil {
			encryptedBuffer = columnBuffer
		}
	}
	require.NotNil(t, encryptedBuffer)
	require.Nil(t, encryptedBuffer.PageReadOptions.Decryptor)
	require.NoError(t, pr.ReadStop(context.Background()))
}

func TestPlaintextFooterMixedColumnsDefersAADUntilEncryptedColumnRead(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	aadPrefix := []byte("aad-must-be-supplied")
	data := buildMixedPlaintextFooterSuppliedAADData(t, footerKey, nameKey, aadPrefix)

	prPlainOnly, err := NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(encryptedReaderRecord),
	)
	require.NoError(t, err)
	idValues, _, _, err := prPlainOnly.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, prPlainOnly, "id"), 2)
	require.NoError(t, err)
	require.Equal(t, []any{int32(1), int32(2)}, idValues)
	require.NoError(t, prPlainOnly.ReadStop(context.Background()))

	_, err = NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(encryptedReaderRecord),
		WithColumnKey("name", nameKey),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "AAD prefix is required")

	_, err = NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(encryptedReaderRecord),
		WithColumnKey("name", nameKey),
		WithAADPrefix([]byte("wrong-aad-prefix")),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "decrypt column metadata")

	prWithPrefix, err := NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(encryptedReaderRecord),
		WithColumnKey("name", nameKey),
		WithAADPrefix(aadPrefix),
	)
	require.NoError(t, err)
	nameValues, _, _, err := prWithPrefix.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, prWithPrefix, "name"), 2)
	require.NoError(t, err)
	require.Equal(t, []any{"alpha", "beta"}, nameValues)
	require.NoError(t, prWithPrefix.ReadStop(context.Background()))
}

func TestPlaintextFooterDefersUnreadEncryptedColumnRetrieverError(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	data := buildPlaintextFooterEncryptedColumnData(t, footerKey, nameKey)

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unknown key", errors.New("unknown key id")},
		{"KMS deadline", context.DeadlineExceeded},
		{"KMS cancellation", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			pr, err := NewParquetReader(
				context.Background(), bytes.NewReader(data), int64(len(data)),
				new(encryptedReaderRecord),
				WithFooterKey(footerKey),
				WithKeyRetriever(func(_ context.Context, keyMetadata []byte) ([]byte, error) {
					if string(keyMetadata) == "name-key" {
						calls.Add(1)
						return nil, fmt.Errorf("kms: %w", tc.err)
					}
					return nil, nil
				}),
			)
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			values, _, _, err := pr.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, pr, "id"), 2)
			require.NoError(t, err)
			require.Equal(t, []any{int32(1), int32(2)}, values)

			_, _, _, err = pr.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, pr, "name"), 1)
			require.ErrorIs(t, err, tc.err)
			require.ErrorContains(t, err, "retrieve column key for name")
			require.Equal(t, int32(1), calls.Load())
		})
	}
}

func TestResetDoesNotRequireUnreadEncryptedColumnKey(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	data := buildPlaintextFooterEncryptedColumnData(t, footerKey, nameKey)

	pr, err := NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(encryptedReaderRecord),
		WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	require.NoError(t, pr.Reset(context.Background()))
	values, _, _, err := pr.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, pr, "id"), 2)
	require.NoError(t, err)
	require.Equal(t, []any{int32(1), int32(2)}, values)
}

func TestNextRowGroupDoesNotRequireUnreadEncryptedColumnKey(t *testing.T) {
	t.Parallel()

	footer := &format.FileMetaData{
		EncryptionAlgorithm: encryptionAlgorithm([]byte("prefix"), []byte("file-unique")),
		RowGroups: []*format.RowGroup{
			{Columns: []*format.ColumnChunk{encryptedTestColumnChunk("leaf")}},
			{Columns: []*format.ColumnChunk{encryptedTestColumnChunk("leaf")}},
		},
	}
	pr := &ParquetReader{Footer: footer}
	cbt := &ColumnBufferType{
		r: bytes.NewReader(make([]byte, 64)), fileSize: int64(len(make([]byte, 64))),
		Footer:        footer,
		SchemaHandler: newSchemaHandlerWithPath("leaf"),
		PathStr:       common.PathToStr([]string{"root", "leaf"}),
		RowGroupIndex: 1,
		Reader:        pr,
	}

	require.NoError(t, cbt.NextRowGroup())
	require.Nil(t, cbt.PageReadOptions.Decryptor)
}

func TestReadFooterPlaintextFooterFooterKeyColumnMetadata(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer, placeholderMeta, wantColumnMeta := fileMetaDataWithFooterKeyEncryptedColumnMetadataAndPlaintextPlaceholder(
		t,
		footerKey,
		aadPrefix,
		fileUnique,
	)
	file := buildPlaintextEncryptedFooterFile(t, footerKey, aadPrefix, fileUnique, footer)

	noKeyReader := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	require.NoError(t, noKeyReader.ReadFooter(context.Background()))
	require.True(t, placeholderMeta.Equals(noKeyReader.Footer.RowGroups[0].Columns[0].MetaData))

	withFooterKey := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	applyReaderOptionsForTest(t, withFooterKey, WithFooterKey(footerKey))
	require.NoError(t, withFooterKey.ReadFooter(context.Background()))
	require.True(t, wantColumnMeta.Equals(withFooterKey.Footer.RowGroups[0].Columns[0].MetaData))

	// Only a column-key chunk may lack plaintext metadata, so a footer-key chunk without it fails at open.
	footer.RowGroups[0].Columns[0].MetaData = nil
	file = buildPlaintextEncryptedFooterFile(t, footerKey, aadPrefix, fileUnique, footer)
	noKeyReader = &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	require.ErrorIs(t, noKeyReader.ReadFooter(context.Background()), ErrColumnKeyRequired)
}

func TestReadEncryptedColumnWithoutKeyFailsBeforePageRead(t *testing.T) {
	t.Parallel()

	cbt := &ColumnBufferType{
		ChunkHeader: &format.ColumnChunk{
			MetaData: &format.ColumnMetaData{
				NumValues:      1,
				PathInSchema:   []string{"leaf"},
				DataPageOffset: 4,
			},
			CryptoMetadata: &format.ColumnCryptoMetaData{
				ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
			},
		},
		Reader: &ParquetReader{},
	}

	require.ErrorContains(t, cbt.ReadPage(), "decryption key required for column leaf")
}

func TestReadPageForSkipEncryptedColumnWithoutKeyFailsBeforePageRead(t *testing.T) {
	t.Parallel()

	cbt := &ColumnBufferType{
		ChunkHeader: &format.ColumnChunk{
			MetaData: &format.ColumnMetaData{
				NumValues:      1,
				PathInSchema:   []string{"leaf"},
				DataPageOffset: 4,
			},
			CryptoMetadata: &format.ColumnCryptoMetaData{
				ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
			},
		},
		Reader: &ParquetReader{},
	}

	_, err := cbt.ReadPageForSkip()
	require.ErrorContains(t, err, "decryption key required for column leaf")
}

func TestReadFooterDecryptsEncryptedColumnMetadata(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	columnKey := []byte("abcdef0123456789")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer, wantColumnMeta := fileMetaDataWithEncryptedColumnMetadata(t, columnKey, aadPrefix, fileUnique)
	file := buildEncryptedFooterFile(t, footerKey, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	applyReaderOptionsForTest(t, pr, WithFooterKey(footerKey), WithColumnKey("leaf", columnKey))

	require.NoError(t, pr.ReadFooter(context.Background()))
	require.True(t, wantColumnMeta.Equals(pr.Footer.RowGroups[0].Columns[0].MetaData))
}

func TestReadFooterFooterKeyPrecedence(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	wrongFooterKey := []byte("abcdef0123456789")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	keyMetadata := []byte("footer-key")
	footer, wantColumnMeta := fileMetaDataWithFooterKeyEncryptedColumnMetadata(t, footerKey, aadPrefix, fileUnique)
	file := buildEncryptedFooterFileWithKeyMetadata(t, footerKey, keyMetadata, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	// WithFooterKey wins: retriever returning wrongFooterKey is ignored
	applyReaderOptionsForTest(t, pr, WithFooterKey(footerKey), WithKeyRetriever(func(context.Context, []byte) ([]byte, error) {
		return wrongFooterKey, nil
	}))

	require.NoError(t, pr.ReadFooter(context.Background()))
	require.True(t, wantColumnMeta.Equals(pr.Footer.RowGroups[0].Columns[0].MetaData))
}

func TestReadFooterReusesRetrievedFooterKeyForColumnMetadata(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	keyMetadata := []byte("footer-key")
	footer, wantColumnMeta := fileMetaDataWithFooterKeyEncryptedColumnMetadata(t, footerKey, aadPrefix, fileUnique)
	file := buildEncryptedFooterFileWithKeyMetadata(t, footerKey, keyMetadata, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(_ context.Context, got []byte) ([]byte, error) {
		if string(got) != string(keyMetadata) {
			return nil, fmt.Errorf("unexpected key metadata: %q", got)
		}
		return footerKey, nil
	}))

	require.NoError(t, pr.ReadFooter(context.Background()))
	require.True(t, wantColumnMeta.Equals(pr.Footer.RowGroups[0].Columns[0].MetaData))
}

func TestKeyRetrieverCachesColumnKeyByMetadata(t *testing.T) {
	t.Parallel()

	key := []byte("abcdef0123456789")
	keyMetadata := []byte{0x00, 0x01, 'k', 'e', 'y'}
	var calls int32
	pr := &ParquetReader{}
	applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(_ context.Context, got []byte) ([]byte, error) {
		require.Equal(t, keyMetadata, got)
		atomic.AddInt32(&calls, 1)
		return key, nil
	}))
	chunk := &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
				PathInSchema: []string{"leaf"},
				KeyMetadata:  keyMetadata,
			},
		},
	}

	got, err := pr.resolveColumnKey(chunk)
	require.NoError(t, err)
	require.Equal(t, key, got)
	got[0] = 'x'

	got, err = pr.resolveColumnKey(chunk)
	require.NoError(t, err)
	require.Equal(t, key, got)
	require.Equal(t, int32(1), atomic.LoadInt32(&calls))
}

func TestKeyRetrieverCacheIsConcurrentSafe(t *testing.T) {
	t.Parallel()

	key := []byte("abcdef0123456789")
	keyMetadata := []byte("shared-key")
	var calls int32
	pr := &ParquetReader{}
	applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(_ context.Context, got []byte) ([]byte, error) {
		require.Equal(t, keyMetadata, got)
		atomic.AddInt32(&calls, 1)
		return key, nil
	}))
	chunk := &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
				PathInSchema: []string{"leaf"},
				KeyMetadata:  keyMetadata,
			},
		},
	}

	const goroutines = 32
	start := make(chan struct{})
	errs := make(chan error, goroutines)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			<-start
			got, err := pr.resolveColumnKey(chunk)
			if err != nil {
				errs <- err
				return
			}
			if string(got) != string(key) {
				errs <- fmt.Errorf("unexpected key: %q", got)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int32(1), atomic.LoadInt32(&calls))
}

func TestKeyRetrieverCacheDoesNotRetryError(t *testing.T) {
	t.Parallel()

	retrieverErr := errors.New("temporary kms failure")
	var calls int32
	pr := &ParquetReader{}
	applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) {
		atomic.AddInt32(&calls, 1)
		return nil, retrieverErr
	}))
	chunk := &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
				PathInSchema: []string{"leaf"},
				KeyMetadata:  []byte("shared-key"),
			},
		},
	}

	_, err := pr.resolveColumnKey(chunk)
	require.ErrorIs(t, err, retrieverErr)
	_, err = pr.resolveColumnKey(chunk)
	require.ErrorIs(t, err, retrieverErr)
	require.Equal(t, int32(1), atomic.LoadInt32(&calls))
}

func TestReadFooterEncryptedColumnMetadataMissingKey(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	columnKey := []byte("abcdef0123456789")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer, _ := fileMetaDataWithEncryptedColumnMetadata(t, columnKey, aadPrefix, fileUnique)
	file := buildEncryptedFooterFile(t, footerKey, aadPrefix, fileUnique, footer)

	pr := &ParquetReader{r: bytes.NewReader(file), fileSize: int64(len(file))}
	applyReaderOptionsForTest(t, pr, WithFooterKey(footerKey))

	// The column stays hidden until it is read, as in Arrow and parquet-java.
	require.NoError(t, pr.ReadFooter(context.Background()))
	require.Nil(t, pr.Footer.RowGroups[0].Columns[0].MetaData)
}

func TestHiddenChunkError(t *testing.T) {
	t.Parallel()

	kmsErr := errors.New("kms unavailable")
	chunk := &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
			PathInSchema: []string{"leaf"},
			KeyMetadata:  []byte("leaf-key"),
		}},
		EncryptedColumnMetadata: []byte{1},
	}
	readerWith := func(opts ...ReaderOption) *ParquetReader {
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, opts...)
		return pr
	}
	tests := []struct {
		name string
		pr   *ParquetReader
		want error
		msg  string
	}{
		{"no reader", nil, ErrColumnKeyRequired, "decryption key required for column leaf"},
		{"no key", readerWith(), ErrColumnKeyRequired, "decryption key required for column leaf"},
		{"failing key retriever", readerWith(WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, kmsErr })), kmsErr, "retrieve column key for leaf"},
		{"key found after all", readerWith(WithColumnKey("leaf", []byte("abcdef0123456789"))), perr.ErrDecryption, "column leaf metadata was not decrypted"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.pr.hiddenChunkError(chunk)
			require.ErrorIs(t, err, tt.want)
			require.ErrorContains(t, err, tt.msg)
			if tt.want != ErrColumnKeyRequired {
				require.NotErrorIs(t, err, ErrColumnKeyRequired)
			}
		})
	}
}

func TestColumnKeyChunkWithoutAnyMetadata(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	columnKey := []byte("abcdef0123456789")
	aadPrefix := []byte("table/part-0")
	fileUnique := []byte("file-unique")
	footer, _ := fileMetaDataWithEncryptedColumnMetadata(t, columnKey, aadPrefix, fileUnique)
	footer.RowGroups[0].Columns[0].EncryptedColumnMetadata = nil
	file := buildEncryptedFooterFile(t, footerKey, aadPrefix, fileUnique, footer)

	// With no metadata anywhere the chunk is corrupt, not hidden, so its key does not help.
	_, err := NewParquetReader(context.Background(), bytes.NewReader(file), int64(len(file)), nil,
		WithFooterKey(footerKey), WithColumnKey("leaf", columnKey))
	require.ErrorContains(t, err, "row group 0 column chunk 0 has no metadata")
	require.NotErrorIs(t, err, ErrColumnKeyRequired)
}

func TestEncryptedFooterColumnKeyRoundTrip(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	file := buildEncryptedColumnData(t, footerKey, nameKey, false)

	t.Run("footer key only", func(t *testing.T) {
		t.Parallel()
		pr, err := NewParquetReader(context.Background(), bytes.NewReader(file), int64(len(file)), nil, WithFooterKey(footerKey))
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop(context.Background()) }()
		require.Nil(t, pr.Footer.RowGroups[0].Columns[1].MetaData)

		values, _, _, err := pr.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, pr, "id"), 2)
		require.NoError(t, err)
		require.Equal(t, []any{int32(1), int32(2)}, values)

		require.NoError(t, pr.Reset(context.Background()))
		_, _, _, err = pr.ReadColumnByPath(context.Background(), valueColumnPathWithLeaf(t, pr, "name"), 2)
		require.ErrorContains(t, err, "decryption key required for column name")
	})

	t.Run("every use of the hidden column", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		kmsErr := errors.New("kms unavailable")
		failing := WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, kmsErr })
		readers := []struct {
			name string
			opts []ReaderOption
			want error
			msg  string
		}{
			{"footer key only", []ReaderOption{WithFooterKey(footerKey)}, ErrColumnKeyRequired, "decryption key required for column name"},
			// Open defers the retriever's own failure, and every use must report it.
			{"failing key retriever", []ReaderOption{WithFooterKey(footerKey), failing}, kmsErr, "retrieve column key for name"},
		}
		uses := map[string]func(t *testing.T, pr *ParquetReader) error{
			"read after a reset": func(t *testing.T, pr *ParquetReader) error {
				_, _, _, first := pr.ReadColumnByIndex(ctx, 1, 1)
				require.Error(t, first)
				require.NoError(t, pr.Reset(ctx))
				_, _, _, err := pr.ReadColumnByIndex(ctx, 1, 1)
				require.EqualError(t, err, first.Error())
				return err
			},
			"skip":         func(_ *testing.T, pr *ParquetReader) error { return pr.SkipRowsByIndex(ctx, 1, 1) },
			"column index": func(_ *testing.T, pr *ParquetReader) error { _, err := pr.ReadColumnIndex(ctx, 0, 1); return err },
			"offset index": func(_ *testing.T, pr *ParquetReader) error { _, err := pr.ReadOffsetIndex(ctx, 0, 1); return err },
			"bloom check": func(_ *testing.T, pr *ParquetReader) error {
				_, err := pr.BloomFilterCheck(ctx, "name", 0, "alpha")
				return err
			},
			"bloom size":   func(_ *testing.T, pr *ParquetReader) error { _, err := pr.BloomFilterSize(ctx, "name", 0); return err },
			"page headers": func(_ *testing.T, pr *ParquetReader) error { _, err := pr.GetAllPageHeaders(ctx, 0, 1); return err },
			"first page": func(_ *testing.T, pr *ParquetReader) error {
				_, err := pr.GetFirstDataPageHeader(ctx, 0, 1)
				return err
			},
			"dictionary": func(_ *testing.T, pr *ParquetReader) error {
				_, err := pr.ReadDictionaryPageValuesInColumn(ctx, 0, 1)
				return err
			},
		}
		for _, r := range readers {
			t.Run(r.name, func(t *testing.T) {
				t.Parallel()
				for name, use := range uses {
					t.Run(name, func(t *testing.T) {
						t.Parallel()
						pr, err := NewParquetReader(ctx, bytes.NewReader(file), int64(len(file)), nil, r.opts...)
						require.NoError(t, err)
						defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
						err = use(t, pr)
						require.ErrorIs(t, err, r.want)
						require.ErrorContains(t, err, r.msg)
					})
				}
			})
		}
	})

	t.Run("footer key only reading rows", func(t *testing.T) {
		t.Parallel()
		pr, err := NewParquetReader(context.Background(), bytes.NewReader(file), int64(len(file)), new(encryptedReaderRecord), WithFooterKey(footerKey))
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop(context.Background()) }()
		_, err = pr.ReadByNumber(context.Background(), 2)
		require.ErrorIs(t, err, ErrColumnKeyRequired)
		require.ErrorContains(t, err, "decryption key required for column name")
	})

	t.Run("with the column key", func(t *testing.T) {
		t.Parallel()
		pr, err := NewParquetReader(context.Background(), bytes.NewReader(file), int64(len(file)), new(encryptedReaderRecord),
			WithFooterKey(footerKey), WithColumnKey("name", nameKey))
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop(context.Background()) }()
		require.NotNil(t, pr.Footer.RowGroups[0].Columns[1].MetaData.GetStatistics())

		rows, err := pr.ReadByNumber(context.Background(), 2)
		require.NoError(t, err)
		require.Equal(t, []any{encryptedReaderRecord{ID: 1, Name: "alpha"}, encryptedReaderRecord{ID: 2, Name: "beta"}}, rows)
	})
}

func TestNewColumnBufferConfiguresPageDecryptor(t *testing.T) {
	t.Parallel()

	key := []byte("abcdef0123456789")
	aadPrefix := []byte("prefix")
	fileUnique := []byte("file-unique")
	pr := &ParquetReader{
		r: bytes.NewReader(make([]byte, 64)), fileSize: int64(len(make([]byte, 64))),
		Footer: &format.FileMetaData{
			Schema: []*format.SchemaElement{
				{Name: "root", NumChildren: int32Ptr(1)},
				{Name: "leaf", Type: format.TypePtr(format.Type_INT64), RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED)},
			},
			RowGroups: []*format.RowGroup{
				{
					Columns: []*format.ColumnChunk{
						{
							MetaData: &format.ColumnMetaData{
								Type:                  format.Type_INT64,
								PathInSchema:          []string{"leaf"},
								Codec:                 format.CompressionCodec_UNCOMPRESSED,
								DataPageOffset:        0,
								TotalCompressedSize:   0,
								TotalUncompressedSize: 0,
							},
							CryptoMetadata: &format.ColumnCryptoMetaData{
								ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
							},
						},
					},
				},
			},
		},
		FileCrypto: &format.FileCryptoMetaData{
			EncryptionAlgorithm: &format.EncryptionAlgorithm{
				AES_GCM_V1: &format.AesGcmV1{
					AadPrefix:     aadPrefix,
					AadFileUnique: fileUnique,
				},
			},
		},
		SchemaHandler: newSchemaHandlerWithPath("leaf"),
	}
	applyReaderOptionsForTest(t, pr, WithColumnKey("leaf", key))

	cb, err := pr.newColumnBuffer(common.PathToStr([]string{"root", "leaf"}))
	require.NoError(t, err)
	require.NotNil(t, cb.PageReadOptions.Decryptor)
	require.Equal(t, key, cb.PageReadOptions.Decryptor.Key)
}

func TestPageInspectionRejectsEncryptedColumnsWithoutKeys(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	data := buildPlaintextFooterEncryptedColumnData(t, footerKey, []byte("abcdef0123456789"))

	pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(encryptedReaderRecord))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	nameColumn := encryptedColumnIndex(t, pr, "name")

	_, err = pr.GetAllPageHeaders(context.Background(), 0, nameColumn)
	require.ErrorContains(t, err, "decryption key required for column name")

	_, err = pr.GetFirstDataPageHeader(context.Background(), 0, nameColumn)
	require.ErrorContains(t, err, "decryption key required for column name")

	_, err = pr.ReadDictionaryPageValuesInColumn(context.Background(), 0, nameColumn)
	require.ErrorContains(t, err, "decryption key required for column name")
}

func TestReadDictionaryPageValuesByOffsetRejectsEncryptedOffset(t *testing.T) {
	t.Parallel()

	pr := &ParquetReader{
		Footer: &format.FileMetaData{
			RowGroups: []*format.RowGroup{
				{
					Columns: []*format.ColumnChunk{
						{
							MetaData: &format.ColumnMetaData{
								Type:                 format.Type_INT32,
								PathInSchema:         []string{"leaf"},
								Codec:                format.CompressionCodec_UNCOMPRESSED,
								DataPageOffset:       8,
								DictionaryPageOffset: int64Ptr(4),
							},
							CryptoMetadata: &format.ColumnCryptoMetaData{
								ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
							},
						},
					},
				},
			},
		},
	}

	_, err := pr.ReadDictionaryPageValues(context.Background(), 4, format.CompressionCodec_UNCOMPRESSED, format.Type_INT32)
	require.ErrorContains(t, err, "ReadDictionaryPageValuesInColumn")

	encrypted, err := (*ParquetReader)(nil).pageOffsetEncrypted(4)
	require.NoError(t, err)
	require.False(t, encrypted)

	encrypted, err = (&ParquetReader{}).pageOffsetEncrypted(4)
	require.NoError(t, err)
	require.False(t, encrypted)
}

func TestPageInspectionDecryptsEncryptedColumns(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	algorithms := []struct {
		name    string
		algoOpt writer.WriterOption
	}{
		{name: "AES-GCM", algoOpt: writer.WithEncryptionAlgorithm(writer.EncryptionAESGCMV1)},
		{name: "AES-GCM-CTR", algoOpt: writer.WithEncryptionAlgorithm(writer.EncryptionAESGCMCTRV1)},
	}

	for _, algo := range algorithms {
		algo := algo
		t.Run(algo.name, func(t *testing.T) {
			t.Parallel()

			data := buildEncryptedInspectionFile(t, footerKey, nameKey, algo.algoOpt)

			pr, err := NewParquetReader(
				context.Background(), bytes.NewReader(data), int64(len(data)),
				new(encryptedReaderRecord),
				WithFooterKey(footerKey),
				WithColumnKey("name", nameKey),
			)
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			nameColumn := encryptedColumnIndex(t, pr, "name")

			headers, err := pr.GetAllPageHeaders(context.Background(), 0, nameColumn)
			require.NoError(t, err)
			require.NotEmpty(t, headers)

			var seenDataPage, seenDictPage bool
			for _, h := range headers {
				require.Positive(t, h.CompressedSize)
				require.Positive(t, h.UncompressedSize)
				switch h.PageType {
				case format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2:
					seenDataPage = true
				case format.PageType_DICTIONARY_PAGE:
					seenDictPage = true
				}
			}
			require.True(t, seenDictPage)
			require.True(t, seenDataPage)

			firstData, err := pr.GetFirstDataPageHeader(context.Background(), 0, nameColumn)
			require.NoError(t, err)
			require.Contains(t, []format.PageType{format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2}, firstData.PageType)

			values, err := pr.ReadDictionaryPageValuesInColumn(context.Background(), 0, nameColumn)
			require.NoError(t, err)
			require.NotEmpty(t, values)
			seen := map[string]bool{}
			for _, v := range values {
				str, ok := v.(string)
				require.True(t, ok)
				seen[str] = true
			}
			require.True(t, seen["alpha"] || seen["beta"] || seen["gamma"])
		})
	}
}

func TestReadDictionaryPageValuesInColumnErrors(t *testing.T) {
	t.Parallel()

	t.Run("invalid row group index", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{Footer: &format.FileMetaData{RowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{{}}}}}}
		_, err := pr.ReadDictionaryPageValuesInColumn(context.Background(), -1, 0)
		require.ErrorContains(t, err, "invalid row group index")
		_, err = pr.ReadDictionaryPageValuesInColumn(context.Background(), 99, 0)
		require.ErrorContains(t, err, "invalid row group index")
	})

	t.Run("invalid column index", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{Footer: &format.FileMetaData{RowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{{}}}}}}
		_, err := pr.ReadDictionaryPageValuesInColumn(context.Background(), 0, -1)
		require.ErrorContains(t, err, "invalid column index")
		_, err = pr.ReadDictionaryPageValuesInColumn(context.Background(), 0, 99)
		require.ErrorContains(t, err, "invalid column index")
	})

	t.Run("nil column metadata", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{Footer: &format.FileMetaData{RowGroups: []*format.RowGroup{{Columns: []*format.ColumnChunk{{}}}}}}
		_, err := pr.ReadDictionaryPageValuesInColumn(context.Background(), 0, 0)
		require.ErrorContains(t, err, "metadata is nil")
	})

	t.Run("no dictionary page", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{
			Footer: &format.FileMetaData{
				RowGroups: []*format.RowGroup{
					{Columns: []*format.ColumnChunk{{MetaData: &format.ColumnMetaData{Type: format.Type_INT32, PathInSchema: []string{"leaf"}, DataPageOffset: 8}}}},
				},
			},
		}
		_, err := pr.ReadDictionaryPageValuesInColumn(context.Background(), 0, 0)
		require.ErrorContains(t, err, "does not have a dictionary page")
	})

	t.Run("offset does not point to dictionary page", func(t *testing.T) {
		t.Parallel()
		testFile := getTestParquetFile(t)
		pr, err := OpenFile(context.Background(), testFile, new(TestPageRecord), WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop(context.Background()) }()

		// Forge a dictionary page offset that actually points to a data page,
		// so the read succeeds but the page type mismatches.
		dataPageOffset := pr.Footer.RowGroups[0].Columns[0].MetaData.GetDataPageOffset()
		pr.Footer.RowGroups[0].Columns[0].MetaData.DictionaryPageOffset = &dataPageOffset
		_, err = pr.ReadDictionaryPageValuesInColumn(context.Background(), 0, 0)
		require.ErrorContains(t, err, "expected dictionary page")
	})
}

func TestPageInspectionDecryptorErrors(t *testing.T) {
	t.Parallel()

	pr := &ParquetReader{}
	column := &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		},
	}

	_, err := pr.pageInspectionDecryptor(nil, column, 0, 0)
	require.ErrorContains(t, err, "encrypted column missing file encryption algorithm")
}

func TestPageInspectionDecryptorAADPrefixError(t *testing.T) {
	t.Parallel()

	// Algorithm requires the supplied AAD prefix but the reader was not
	// configured with one, so footerAADParts returns an error.
	pr := &ParquetReader{
		FileCrypto: &format.FileCryptoMetaData{
			EncryptionAlgorithm: &format.EncryptionAlgorithm{
				AES_GCM_V1: &format.AesGcmV1{
					AadFileUnique:   []byte("file-unique"),
					SupplyAadPrefix: boolPtr(true),
				},
			},
		},
	}
	column := &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		},
	}

	_, err := pr.pageInspectionDecryptor(nil, column, 0, 0)
	require.ErrorContains(t, err, "AAD prefix is required")
}

func TestPageBodyDiskSize(t *testing.T) {
	t.Parallel()

	t.Run("plaintext returns CompressedPageSize", func(t *testing.T) {
		t.Parallel()
		header := &format.PageHeader{CompressedPageSize: 17}
		size, err := pageBodyDiskSize(bytes.NewReader(nil), header, nil, layout.DefaultMaxPageSize)
		require.NoError(t, err)
		require.Equal(t, int64(17), size)
		// Plaintext bodies are skipped, not read, so the page size limit does not apply.
		size, err = pageBodyDiskSize(bytes.NewReader(nil), header, nil, 16)
		require.NoError(t, err)
		require.Equal(t, int64(17), size)
	})

	t.Run("encrypted reads length prefix", func(t *testing.T) {
		t.Parallel()
		var prefix [4]byte
		binary.LittleEndian.PutUint32(prefix[:], 123)
		size, err := pageBodyDiskSize(bytes.NewReader(prefix[:]), &format.PageHeader{}, &layout.PageDecryptor{}, layout.DefaultMaxPageSize)
		require.NoError(t, err)
		require.Equal(t, int64(4+123), size)
	})

	t.Run("length too short to read", func(t *testing.T) {
		t.Parallel()
		_, err := pageBodyDiskSize(bytes.NewReader([]byte{1, 2}), &format.PageHeader{}, &layout.PageDecryptor{}, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "read encrypted page body length")
	})

	t.Run("length exceeds max page size", func(t *testing.T) {
		t.Parallel()
		var prefix [4]byte
		binary.LittleEndian.PutUint32(prefix[:], 123)
		_, err := pageBodyDiskSize(bytes.NewReader(prefix[:]), &format.PageHeader{}, &layout.PageDecryptor{}, 122)
		require.ErrorContains(t, err, "page size 123 exceeds limit 122 (see reader.WithMaxPageSize)")
	})
}

func TestReadPageBodyErrors(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	decryptor := &layout.PageDecryptor{
		Algorithm:     layout.PageEncryptionAESGCM,
		Key:           key,
		AADPrefix:     []byte("prefix"),
		AADFileUnique: []byte("file-unique"),
	}

	t.Run("read encrypted body fails", func(t *testing.T) {
		t.Parallel()
		// Empty buffer — encryption.ReadModule will fail reading the length.
		_, err := readPageBody(bytes.NewReader(nil), 0, &format.PageHeader{Type: format.PageType_DICTIONARY_PAGE}, format.CompressionCodec_UNCOMPRESSED, layout.PageReadOptions{Decryptor: decryptor})
		require.ErrorContains(t, err, "read encrypted page body")
	})

	t.Run("decrypt fails with wrong key", func(t *testing.T) {
		t.Parallel()
		header := &format.PageHeader{Type: format.PageType_DICTIONARY_PAGE}
		// Build a well-formed module encrypted with the right key, then try to
		// decrypt with a different decryptor key so DecryptGCM fails the tag.
		aad := encryption.AAD(decryptor.AADPrefix, decryptor.AADFileUnique, encryption.ModuleDictionaryPage, 0, 0, 0)
		mod, err := encryption.EncryptGCM(key, aad, []byte("hello"))
		require.NoError(t, err)
		encoded, err := encryption.EncodeModule(mod)
		require.NoError(t, err)

		wrongKeyDecryptor := *decryptor
		wrongKeyDecryptor.Key = []byte("abcdef0123456789")
		_, err = readPageBody(bytes.NewReader(encoded), 0, header, format.CompressionCodec_UNCOMPRESSED, layout.PageReadOptions{Decryptor: &wrongKeyDecryptor})
		require.ErrorContains(t, err, "decrypt page body")
	})

	t.Run("plaintext body out of range", func(t *testing.T) {
		t.Parallel()
		for size, limit := range map[int32]int64{-1: 0, 17: 16} {
			header := &format.PageHeader{CompressedPageSize: size}
			_, err := readPageBody(bytes.NewReader(nil), 0, header, format.CompressionCodec_UNCOMPRESSED, layout.PageReadOptions{MaxPageSize: limit})
			require.ErrorContains(t, err, "page size")
		}
	})

	t.Run("encrypted body exceeds max page size", func(t *testing.T) {
		t.Parallel()
		encoded, err := encryption.EncodeModule([]byte("hello"))
		require.NoError(t, err)
		_, err = readPageBody(bytes.NewReader(encoded), 0, &format.PageHeader{}, format.CompressionCodec_UNCOMPRESSED, layout.PageReadOptions{Decryptor: decryptor, MaxPageSize: 4})
		require.ErrorContains(t, err, "exceeds limit 4 (see reader.WithMaxPageSize)")
	})

	t.Run("decompressed size exceeds compressor limit", func(t *testing.T) {
		t.Parallel()
		compressed, err := compress.Compress(make([]byte, 64), format.CompressionCodec_GZIP)
		require.NoError(t, err)
		header := &format.PageHeader{CompressedPageSize: int32(len(compressed)), UncompressedPageSize: 64}
		compressor, err := compress.NewCompressor(compress.WithMaxDecompressedSize(32))
		require.NoError(t, err)
		_, err = readPageBody(bytes.NewReader(compressed), 0, header, format.CompressionCodec_GZIP, layout.PageReadOptions{Compressor: compressor})
		require.ErrorIs(t, err, compress.ErrDecompressedSizeExceeded)
		data, err := readPageBody(bytes.NewReader(compressed), 0, header, format.CompressionCodec_GZIP, layout.PageReadOptions{})
		require.NoError(t, err)
		require.Len(t, data, 64)
	})

	t.Run("decompress fails on bogus data", func(t *testing.T) {
		t.Parallel()
		// Plaintext path: feed bytes that aren't valid GZIP.
		header := &format.PageHeader{CompressedPageSize: 8, UncompressedPageSize: 64}
		buf := make([]byte, 8) // not a valid gzip stream
		_, err := readPageBody(bytes.NewReader(buf), 0, header, format.CompressionCodec_GZIP, layout.PageReadOptions{})
		require.ErrorContains(t, err, "decompress page data")
	})
}

func TestReadPageHeaderEncryptedErrors(t *testing.T) {
	t.Parallel()

	decryptor := &layout.PageDecryptor{
		Algorithm:     layout.PageEncryptionAESGCM,
		Key:           []byte("0123456789abcdef"),
		AADPrefix:     []byte("prefix"),
		AADFileUnique: []byte("file-unique"),
	}

	t.Run("read module length fails", func(t *testing.T) {
		t.Parallel()
		_, _, err := readPageHeader(context.Background(), bytes.NewReader(nil), 0, decryptor, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "read encrypted page header module")
	})

	t.Run("decrypt fails", func(t *testing.T) {
		t.Parallel()
		// Build a module encrypted with a different key so DecryptPageHeader fails.
		aad := encryption.AAD(decryptor.AADPrefix, decryptor.AADFileUnique, encryption.ModuleDataPageHeader, 0, 0, 0)
		header := &format.PageHeader{
			Type:                 format.PageType_DATA_PAGE,
			CompressedPageSize:   4,
			UncompressedPageSize: 4,
			DataPageHeader:       &format.DataPageHeader{NumValues: 1, Encoding: format.Encoding_PLAIN, DefinitionLevelEncoding: format.Encoding_RLE, RepetitionLevelEncoding: format.Encoding_RLE},
		}
		plain := serializeThrift(t, header)
		mod, err := encryption.EncryptGCM([]byte("abcdef0123456789"), aad, plain)
		require.NoError(t, err)
		encoded, err := encryption.EncodeModule(mod)
		require.NoError(t, err)

		_, _, err = readPageHeader(context.Background(), bytes.NewReader(encoded), 0, decryptor, layout.DefaultMaxPageSize)
		require.ErrorContains(t, err, "decrypt page header")
	})
}

func TestPageInspectionDecryptorUsesRowGroupOrdinal(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	pr := &ParquetReader{
		FileCrypto: &format.FileCryptoMetaData{
			EncryptionAlgorithm: &format.EncryptionAlgorithm{
				AES_GCM_V1: &format.AesGcmV1{
					AadPrefix:     []byte("prefix"),
					AadFileUnique: []byte("file-unique"),
				},
			},
		},
	}
	applyReaderOptionsForTest(t, pr, WithFooterKey(key))

	column := &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		},
	}
	rg := &format.RowGroup{Ordinal: int16Ptr(42)}

	dec, err := pr.pageInspectionDecryptor(rg, column, 1, 2)
	require.NoError(t, err)
	require.NotNil(t, dec)
	require.Equal(t, int16(42), dec.RowGroupOrdinal)
	require.Equal(t, int16(2), dec.ColumnOrdinal)
}

// buildEncryptedInspectionFile writes an encrypted file with a dictionary page and data pages in
// each encrypted column, for the page-inspection helpers.
func buildEncryptedInspectionFile(t *testing.T, footerKey, nameKey []byte, algoOpt writer.WriterOption) []byte {
	t.Helper()

	var out bytes.Buffer
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(
		context.Background(), &out,
		new(encryptedReaderRecord),
		writer.WithNP(1),
		writer.WithRowGroupSize(128),
		writer.WithPageSize(32),
		writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		algoOpt,
		writer.WithFooterKey(footerKey, []byte("footer-key")),
		writer.WithColumnEncrypted("name", writer.ColumnKey(nameKey, []byte("name-key"))),
		writer.WithAADPrefix([]byte("reader-test")),
		writer.WithAADFileUnique([]byte("reader-test-001")),
	)
	require.NoError(t, err)
	// Small page size + multiple unique names ensures the dictionary is written
	// and we get more than one data page after it.
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 1, Name: "alpha"}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 2, Name: "beta"}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 3, Name: "gamma"}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 4, Name: "alpha"}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 5, Name: "beta"}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 6, Name: "gamma"}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))
	return out.Bytes()
}

// encryptedColumnIndex finds the leaf-name column in the first row group.
func encryptedColumnIndex(t *testing.T, pr *ParquetReader, leaf string) int {
	t.Helper()
	for i, c := range pr.Footer.RowGroups[0].Columns {
		path := c.MetaData.GetPathInSchema()
		if len(path) > 0 && strings.EqualFold(path[len(path)-1], leaf) {
			return i
		}
	}
	t.Fatalf("column with leaf %q not found", leaf)
	return -1
}

func TestPageOffsetEncryptedCachesAllEncryptedOffsets(t *testing.T) {
	t.Parallel()

	const (
		dictionaryPageOffset int64 = 4
		dataPageOffset       int64 = 8
		indexPageOffset      int64 = 12
		bloomFilterOffset    int64 = 16
	)

	column := encryptedOffsetTestColumn(dictionaryPageOffset, dataPageOffset)
	column.MetaData.IndexPageOffset = int64Ptr(indexPageOffset)
	column.MetaData.BloomFilterOffset = int64Ptr(bloomFilterOffset)

	pr := &ParquetReader{
		Footer: &format.FileMetaData{
			RowGroups: []*format.RowGroup{
				{Columns: []*format.ColumnChunk{column}},
			},
		},
	}

	for _, offset := range []int64{dictionaryPageOffset, dataPageOffset, indexPageOffset, bloomFilterOffset} {
		encrypted, err := pr.pageOffsetEncrypted(offset)
		require.NoError(t, err)
		require.True(t, encrypted)
	}
	require.Len(t, pr.encryptedPageOffsets, 4)
}

func TestPageOffsetEncryptedBuildsAfterFooterSet(t *testing.T) {
	t.Parallel()

	const (
		dictionaryPageOffset int64 = 4
		dataPageOffset       int64 = 8
	)

	pr := &ParquetReader{}
	encrypted, err := pr.pageOffsetEncrypted(dictionaryPageOffset)
	require.NoError(t, err)
	require.False(t, encrypted)
	require.Nil(t, pr.encryptedPageOffsets)

	pr.Footer = &format.FileMetaData{
		RowGroups: []*format.RowGroup{
			{Columns: []*format.ColumnChunk{encryptedOffsetTestColumn(dictionaryPageOffset, dataPageOffset)}},
		},
	}
	encrypted, err = pr.pageOffsetEncrypted(dictionaryPageOffset)
	require.NoError(t, err)
	require.True(t, encrypted)
	encrypted, err = pr.pageOffsetEncrypted(dataPageOffset)
	require.NoError(t, err)
	require.True(t, encrypted)
	require.Len(t, pr.encryptedPageOffsets, 2)
}

func TestPageOffsetEncryptedSkipsDeferredColumnMetadata(t *testing.T) {
	t.Parallel()

	pr := &ParquetReader{
		Footer: &format.FileMetaData{
			RowGroups: []*format.RowGroup{
				{Columns: []*format.ColumnChunk{{
					CryptoMetadata: &format.ColumnCryptoMetaData{
						ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
					},
					EncryptedColumnMetadata: []byte("opaque-ciphertext"),
				}}},
			},
		},
	}

	encrypted, err := pr.pageOffsetEncrypted(0)
	require.NoError(t, err)
	require.False(t, encrypted)
	require.Empty(t, pr.encryptedPageOffsets)
}

func TestPageOffsetEncryptedFailsOnCorruptedColumn(t *testing.T) {
	t.Parallel()

	pr := &ParquetReader{
		Footer: &format.FileMetaData{
			RowGroups: []*format.RowGroup{
				{Columns: []*format.ColumnChunk{{
					CryptoMetadata: &format.ColumnCryptoMetaData{
						ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
					},
				}}},
			},
		},
	}

	_, err := pr.pageOffsetEncrypted(0)
	require.ErrorContains(t, err, "encrypted column is missing metadata")

	// Error is cached across calls.
	_, err2 := pr.pageOffsetEncrypted(123)
	require.Equal(t, err, err2)

	_, err = pr.ReadDictionaryPageValues(context.Background(), 0, format.CompressionCodec_UNCOMPRESSED, format.Type_INT32)
	require.ErrorContains(t, err, "encrypted column is missing metadata")
}

// BenchmarkPageOffsetEncrypted times cached lookups in a large encrypted footer, which a return to
// per-call footer scans would slow from O(1) to O(R*C).
func BenchmarkPageOffsetEncrypted(b *testing.B) {
	const (
		numRowGroups = 1000
		numColumns   = 100
	)

	rowGroups := make([]*format.RowGroup, numRowGroups)
	offsets := make([]int64, 0, numRowGroups*numColumns*2)
	for rg := range numRowGroups {
		columns := make([]*format.ColumnChunk, numColumns)
		for c := range numColumns {
			base := int64(rg*numColumns+c) * 1024
			columns[c] = encryptedOffsetTestColumn(base, base+4)
			offsets = append(offsets, base, base+4)
		}
		rowGroups[rg] = &format.RowGroup{Columns: columns}
	}

	pr := &ParquetReader{
		Footer: &format.FileMetaData{RowGroups: rowGroups},
	}

	// Force the one-shot cache build before timing so the loop measures lookups only.
	if _, err := pr.pageOffsetEncrypted(offsets[0]); err != nil {
		b.Fatalf("cache build: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		encrypted, err := pr.pageOffsetEncrypted(offsets[i%len(offsets)])
		if err != nil || !encrypted {
			b.Fatalf("offset %d: encrypted=%v err=%v", offsets[i%len(offsets)], encrypted, err)
		}
	}
}

func TestEncryptionHelperErrors(t *testing.T) {
	t.Parallel()

	pr := &ParquetReader{}
	_, err := pr.resolveColumnKey(&format.ColumnChunk{})
	require.ErrorContains(t, err, "column crypto metadata is required")

	_, err = pr.resolveColumnKey(&format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{},
	})
	require.ErrorContains(t, err, "unsupported column crypto metadata")

	_, err = pr.resolveColumnKey(&format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
		},
	})
	require.ErrorContains(t, err, "decryption key required")
	require.ErrorIs(t, err, ErrColumnKeyRequired)

	// A footer-key column reports the same condition, so it carries the same sentinel.
	_, err = pr.resolveColumnKey(&format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		},
	})
	require.ErrorContains(t, err, "decryption key required for footer")
	require.ErrorIs(t, err, ErrColumnKeyRequired)

	retrieverErr := fmt.Errorf("kms failure")
	pr = &ParquetReader{}
	applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, retrieverErr }))
	_, err = pr.resolveColumnKey(&format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
		},
	})
	require.ErrorContains(t, err, "retrieve column key")

	_, _, err = pr.footerAADParts(nil)
	require.ErrorContains(t, err, "missing encryption algorithm")

	_, _, err = pr.footerAADParts(&format.EncryptionAlgorithm{})
	require.ErrorContains(t, err, "unsupported encryption algorithm")

	require.NoError(t, (&ParquetReader{}).configurePageDecryptor(nil, nil, 0))

	cbt := &ColumnBufferType{}
	require.NoError(t, (&ParquetReader{}).configurePageDecryptor(cbt, nil, 0))
	require.Nil(t, cbt.PageReadOptions.Decryptor)

	cbt = &ColumnBufferType{
		ChunkHeader: &format.ColumnChunk{
			CryptoMetadata: &format.ColumnCryptoMetaData{ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey()},
		},
	}
	err = (&ParquetReader{}).configurePageDecryptor(cbt, nil, 0)
	require.ErrorContains(t, err, "encrypted column missing file encryption algorithm")

	require.NoError(t, (&ParquetReader{}).reconfigureDecryptorForBuffer(nil))
	require.NoError(t, (&ParquetReader{}).reconfigureDecryptorForBuffer(&ColumnBufferType{}))
	require.NoError(t, (&ParquetReader{Footer: &format.FileMetaData{}}).reconfigureDecryptorForBuffer(&ColumnBufferType{RowGroupIndex: 1}))

	require.NoError(t, (&ParquetReader{}).decryptEncryptedColumnMetadata())
	require.NoError(t, (&ParquetReader{Footer: &format.FileMetaData{RowGroups: []*format.RowGroup{nil}}}).decryptEncryptedColumnMetadata())
}

func TestOptionalKeyResolutionHelpers(t *testing.T) {
	t.Parallel()

	t.Run("footer key from retriever", func(t *testing.T) {
		t.Parallel()
		key := []byte("0123456789abcdef")
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return key, nil }))

		got, err := pr.resolveOptionalFooterKeyFromMetadata([]byte("meta"))
		require.NoError(t, err)
		require.Equal(t, key, got)
		require.Equal(t, key, pr.resolvedFooterKey)
	})

	t.Run("footer key retriever returns empty", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, nil }))

		got, err := pr.resolveOptionalFooterKeyFromMetadata(nil)
		require.NoError(t, err)
		require.Nil(t, got)
	})

	t.Run("footer key retriever returns error", func(t *testing.T) {
		t.Parallel()
		retrieverErr := errors.New("kms unavailable")
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, retrieverErr }))

		_, err := pr.resolveOptionalFooterKeyFromMetadata(nil)
		require.ErrorIs(t, err, retrieverErr)
		require.ErrorContains(t, err, "retrieve footer key")
	})

	t.Run("optional column key nil crypto", func(t *testing.T) {
		t.Parallel()
		_, err := (&ParquetReader{}).resolveOptionalColumnKey(&format.ColumnChunk{})
		require.ErrorContains(t, err, "column crypto metadata is required")
	})

	t.Run("optional column key unsupported", func(t *testing.T) {
		t.Parallel()
		chunk := &format.ColumnChunk{CryptoMetadata: &format.ColumnCryptoMetaData{}}
		_, err := (&ParquetReader{}).resolveOptionalColumnKey(chunk)
		require.ErrorContains(t, err, "unsupported column crypto metadata")
	})

	t.Run("optional column key footer-key path with retriever error", func(t *testing.T) {
		t.Parallel()
		retrieverErr := errors.New("kms unavailable")
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, retrieverErr }))
		chunk := &format.ColumnChunk{
			CryptoMetadata: &format.ColumnCryptoMetaData{ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey()},
		}
		_, err := pr.resolveOptionalColumnKey(chunk)
		require.ErrorIs(t, err, retrieverErr)
	})

	t.Run("optional column key from retriever", func(t *testing.T) {
		t.Parallel()
		key := []byte("0123456789abcdef")
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return key, nil }))
		chunk := &format.ColumnChunk{
			CryptoMetadata: &format.ColumnCryptoMetaData{
				ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
					PathInSchema: []string{"leaf"},
					KeyMetadata:  []byte("meta"),
				},
			},
		}
		got, err := pr.resolveOptionalColumnKey(chunk)
		require.NoError(t, err)
		require.Equal(t, key, got)
	})

	t.Run("optional column key retriever returns empty", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, nil }))
		chunk := &format.ColumnChunk{
			CryptoMetadata: &format.ColumnCryptoMetaData{
				ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
			},
		}
		got, err := pr.resolveOptionalColumnKey(chunk)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("optional column key retriever returns error", func(t *testing.T) {
		t.Parallel()
		retrieverErr := errors.New("kms unavailable")
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, retrieverErr }))
		chunk := &format.ColumnChunk{
			CryptoMetadata: &format.ColumnCryptoMetaData{
				ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
			},
		}
		got, err := pr.resolveOptionalColumnKey(chunk)
		require.NoError(t, err)
		require.Empty(t, got)

		_, err = pr.resolveColumnKey(chunk)
		require.ErrorIs(t, err, retrieverErr)
		require.ErrorContains(t, err, "retrieve column key for leaf")
	})
}

func TestOptionalPageDecryptorHelpers(t *testing.T) {
	t.Parallel()

	t.Run("reconfigureOptionalDecryptorForBuffer guards", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, (&ParquetReader{}).reconfigureOptionalDecryptorForBuffer(nil))
		require.NoError(t, (&ParquetReader{}).reconfigureOptionalDecryptorForBuffer(&ColumnBufferType{}))
		require.NoError(t, (&ParquetReader{Footer: &format.FileMetaData{}}).reconfigureOptionalDecryptorForBuffer(&ColumnBufferType{RowGroupIndex: 1}))
	})

	t.Run("configurePageDecryptor missing column key", func(t *testing.T) {
		t.Parallel()
		pr := &ParquetReader{
			Footer: &format.FileMetaData{EncryptionAlgorithm: encryptionAlgorithm([]byte("prefix"), []byte("file-unique"))},
		}
		cbt := &ColumnBufferType{
			ChunkHeader: &format.ColumnChunk{
				CryptoMetadata: &format.ColumnCryptoMetaData{
					ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}},
				},
			},
		}
		err := pr.configurePageDecryptor(cbt, nil, 0)
		require.ErrorContains(t, err, "decryption key required")
		require.Nil(t, cbt.PageReadOptions.Decryptor)
	})
}

func TestReadBloomFilterForColumnErrors(t *testing.T) {
	t.Parallel()

	pr := &ParquetReader{}
	_, err := pr.readBloomFilterForColumn(0, 0, nil, nil)
	require.ErrorContains(t, err, "column metadata is nil")

	chunk := &format.ColumnChunk{
		MetaData:       &format.ColumnMetaData{},
		CryptoMetadata: &format.ColumnCryptoMetaData{ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey()},
	}
	_, err = pr.readBloomFilterForColumn(0, 0, nil, chunk)
	require.ErrorContains(t, err, "encrypted bloom filter missing file encryption algorithm")

	pr.Footer = &format.FileMetaData{EncryptionAlgorithm: encryptionAlgorithm([]byte("prefix"), []byte("file-unique"))}
	_, err = pr.readBloomFilterForColumn(0, 0, nil, chunk)
	require.ErrorContains(t, err, "decryption key required")

	// The size-only path resolves the same location and reports the same errors.
	_, err = pr.readBloomFilterSizeForColumn(0, 0, nil, nil)
	require.ErrorContains(t, err, "column metadata is nil")

	_, err = pr.readBloomFilterSizeForColumn(0, 0, nil, chunk)
	require.ErrorContains(t, err, "decryption key required")
}

func minimalFileMetaData() *format.FileMetaData {
	return &format.FileMetaData{
		Version: 2,
		Schema: []*format.SchemaElement{
			{Name: "schema", NumChildren: int32Ptr(0)},
		},
		NumRows:   0,
		RowGroups: []*format.RowGroup{},
	}
}

func fileMetaDataWithEncryptedColumnMetadata(t *testing.T, columnKey, aadPrefix, fileUnique []byte) (*format.FileMetaData, *format.ColumnMetaData) {
	t.Helper()

	columnMeta := &format.ColumnMetaData{
		Type:                  format.Type_INT32,
		Encodings:             []format.Encoding{format.Encoding_PLAIN},
		PathInSchema:          []string{"leaf"},
		Codec:                 format.CompressionCodec_UNCOMPRESSED,
		NumValues:             0,
		TotalUncompressedSize: 0,
		TotalCompressedSize:   0,
		DataPageOffset:        4,
	}
	encryptedColumnMeta := encryptGCMModule(
		t,
		columnKey,
		encryption.AAD(aadPrefix, fileUnique, encryption.ModuleColumnMetaData, 0, 0, 0),
		serializeThrift(t, columnMeta),
	)
	return &format.FileMetaData{
		Version: 2,
		Schema: []*format.SchemaElement{
			{Name: "schema", NumChildren: int32Ptr(1)},
			{Name: "leaf", Type: format.TypePtr(format.Type_INT32), RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED)},
		},
		NumRows: 0,
		RowGroups: []*format.RowGroup{
			{
				Columns: []*format.ColumnChunk{
					{
						FileOffset:              4,
						CryptoMetadata:          &format.ColumnCryptoMetaData{ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"leaf"}}},
						EncryptedColumnMetadata: encryptedColumnMeta,
					},
				},
				TotalByteSize: 0,
				NumRows:       0,
				Ordinal:       int16Ptr(0),
			},
		},
	}, columnMeta
}

func fileMetaDataWithFooterKeyEncryptedColumnMetadata(t *testing.T, footerKey, aadPrefix, fileUnique []byte) (*format.FileMetaData, *format.ColumnMetaData) {
	t.Helper()

	columnMeta := &format.ColumnMetaData{
		Type:                  format.Type_INT32,
		Encodings:             []format.Encoding{format.Encoding_PLAIN},
		PathInSchema:          []string{"leaf"},
		Codec:                 format.CompressionCodec_UNCOMPRESSED,
		NumValues:             0,
		TotalUncompressedSize: 0,
		TotalCompressedSize:   0,
		DataPageOffset:        4,
	}
	encryptedColumnMeta := encryptGCMModule(
		t,
		footerKey,
		encryption.AAD(aadPrefix, fileUnique, encryption.ModuleColumnMetaData, 0, 0, 0),
		serializeThrift(t, columnMeta),
	)
	return &format.FileMetaData{
		Version: 2,
		Schema: []*format.SchemaElement{
			{Name: "schema", NumChildren: int32Ptr(1)},
			{Name: "leaf", Type: format.TypePtr(format.Type_INT32), RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED)},
		},
		NumRows: 0,
		RowGroups: []*format.RowGroup{
			{
				Columns: []*format.ColumnChunk{
					{
						FileOffset:              4,
						CryptoMetadata:          &format.ColumnCryptoMetaData{ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey()},
						EncryptedColumnMetadata: encryptedColumnMeta,
					},
				},
				TotalByteSize: 0,
				NumRows:       0,
				Ordinal:       int16Ptr(0),
			},
		},
	}, columnMeta
}

func fileMetaDataWithMixedPlainAndEncryptedColumns(t *testing.T, columnKey, aadPrefix, fileUnique []byte) (*format.FileMetaData, *format.ColumnMetaData, *format.ColumnMetaData, *format.ColumnMetaData) {
	t.Helper()

	plaintextMeta := &format.ColumnMetaData{
		Type:                  format.Type_INT32,
		Encodings:             []format.Encoding{format.Encoding_PLAIN},
		PathInSchema:          []string{"plain_leaf"},
		Codec:                 format.CompressionCodec_UNCOMPRESSED,
		NumValues:             0,
		TotalUncompressedSize: 0,
		TotalCompressedSize:   0,
		DataPageOffset:        4,
	}
	encryptedPlaceholder := &format.ColumnMetaData{
		Type:                  format.Type_INT32,
		Encodings:             []format.Encoding{format.Encoding_PLAIN},
		PathInSchema:          []string{"encrypted_leaf"},
		Codec:                 format.CompressionCodec_UNCOMPRESSED,
		NumValues:             0,
		TotalUncompressedSize: 0,
		TotalCompressedSize:   0,
		DataPageOffset:        4,
	}
	encryptedMeta := &format.ColumnMetaData{
		Type:                  format.Type_INT32,
		Encodings:             []format.Encoding{format.Encoding_PLAIN},
		PathInSchema:          []string{"encrypted_leaf"},
		Codec:                 format.CompressionCodec_UNCOMPRESSED,
		NumValues:             7,
		TotalUncompressedSize: 11,
		TotalCompressedSize:   13,
		DataPageOffset:        4,
		Statistics:            &format.Statistics{NullCount: int64Ptr(1)},
	}
	encryptedColumnMeta := encryptGCMModule(
		t,
		columnKey,
		encryption.AAD(aadPrefix, fileUnique, encryption.ModuleColumnMetaData, 0, 1, 0),
		serializeThrift(t, encryptedMeta),
	)
	footer := &format.FileMetaData{
		Version:             2,
		EncryptionAlgorithm: encryptionAlgorithm(aadPrefix, fileUnique),
		Schema: []*format.SchemaElement{
			{Name: "schema", NumChildren: int32Ptr(2)},
			{Name: "plain_leaf", Type: format.TypePtr(format.Type_INT32), RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED)},
			{Name: "encrypted_leaf", Type: format.TypePtr(format.Type_INT32), RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED)},
		},
		NumRows: 0,
		RowGroups: []*format.RowGroup{
			{
				Columns: []*format.ColumnChunk{
					{FileOffset: 4, MetaData: plaintextMeta},
					{
						FileOffset:              4,
						MetaData:                encryptedPlaceholder,
						CryptoMetadata:          &format.ColumnCryptoMetaData{ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"encrypted_leaf"}}},
						EncryptedColumnMetadata: encryptedColumnMeta,
					},
				},
				TotalByteSize: 0,
				NumRows:       0,
				Ordinal:       int16Ptr(0),
			},
		},
	}
	return footer, plaintextMeta, encryptedPlaceholder, encryptedMeta
}

func fileMetaDataWithFooterKeyEncryptedColumnMetadataAndPlaintextPlaceholder(t *testing.T, footerKey, aadPrefix, fileUnique []byte) (*format.FileMetaData, *format.ColumnMetaData, *format.ColumnMetaData) {
	t.Helper()

	placeholderMeta := &format.ColumnMetaData{
		Type:                  format.Type_INT32,
		Encodings:             []format.Encoding{format.Encoding_PLAIN},
		PathInSchema:          []string{"leaf"},
		Codec:                 format.CompressionCodec_UNCOMPRESSED,
		NumValues:             0,
		TotalUncompressedSize: 0,
		TotalCompressedSize:   0,
		DataPageOffset:        4,
	}
	columnMeta := &format.ColumnMetaData{
		Type:                  format.Type_INT32,
		Encodings:             []format.Encoding{format.Encoding_PLAIN},
		PathInSchema:          []string{"leaf"},
		Codec:                 format.CompressionCodec_UNCOMPRESSED,
		NumValues:             3,
		TotalUncompressedSize: 5,
		TotalCompressedSize:   7,
		DataPageOffset:        4,
		Statistics:            &format.Statistics{NullCount: int64Ptr(1)},
	}
	encryptedColumnMeta := encryptGCMModule(
		t,
		footerKey,
		encryption.AAD(aadPrefix, fileUnique, encryption.ModuleColumnMetaData, 0, 0, 0),
		serializeThrift(t, columnMeta),
	)
	return &format.FileMetaData{
		Version:             2,
		EncryptionAlgorithm: encryptionAlgorithm(aadPrefix, fileUnique),
		Schema: []*format.SchemaElement{
			{Name: "schema", NumChildren: int32Ptr(1)},
			{Name: "leaf", Type: format.TypePtr(format.Type_INT32), RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED)},
		},
		NumRows: 0,
		RowGroups: []*format.RowGroup{
			{
				Columns: []*format.ColumnChunk{
					{
						FileOffset:              4,
						MetaData:                placeholderMeta,
						CryptoMetadata:          &format.ColumnCryptoMetaData{ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey()},
						EncryptedColumnMetadata: encryptedColumnMeta,
					},
				},
				TotalByteSize: 0,
				NumRows:       0,
				Ordinal:       int16Ptr(0),
			},
		},
	}, placeholderMeta, columnMeta
}

func buildPlaintextFooterEncryptedColumnData(t *testing.T, footerKey, nameKey []byte) []byte {
	t.Helper()
	return buildEncryptedColumnData(t, footerKey, nameKey, true)
}

// buildEncryptedColumnData writes two rows with name under its own key, in either footer mode.
func buildEncryptedColumnData(t *testing.T, footerKey, nameKey []byte, plaintextFooter bool) []byte {
	t.Helper()

	var out bytes.Buffer
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(
		context.Background(), &out,
		new(encryptedReaderRecord),
		writer.WithNP(1),
		writer.WithRowGroupSize(128),
		writer.WithPageSize(32),
		writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		writer.WithPlaintextFooter(plaintextFooter),
		writer.WithFooterKey(footerKey, []byte("footer-key")),
		writer.WithColumnEncrypted("name", writer.ColumnKey(nameKey, []byte("name-key"))),
		writer.WithAADPrefix([]byte("reader-test")),
		writer.WithAADFileUnique([]byte("reader-test-001")),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 1, Name: "alpha"}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 2, Name: "beta"}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))
	return out.Bytes()
}

func buildMixedPlaintextFooterSuppliedAADData(t *testing.T, footerKey, nameKey, aadPrefix []byte) []byte {
	t.Helper()

	var out bytes.Buffer
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(
		context.Background(), &out,
		new(encryptedReaderRecord),
		writer.WithNP(1),
		writer.WithRowGroupSize(128),
		writer.WithPageSize(32),
		writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		writer.WithPlaintextFooter(true),
		writer.WithFooterKey(footerKey, []byte("footer-key")),
		writer.WithColumnEncrypted("name", writer.ColumnKey(nameKey, []byte("name-key"))),
		writer.WithAADPrefix(aadPrefix),
		writer.WithSupplyAADPrefix(true),
		writer.WithAADFileUnique([]byte("reader-test-002")),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 1, Name: "alpha"}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), encryptedReaderRecord{ID: 2, Name: "beta"}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))
	return out.Bytes()
}

func encryptedTestColumnChunk(path string) *format.ColumnChunk {
	return &format.ColumnChunk{
		MetaData: &format.ColumnMetaData{
			Type:                  format.Type_INT64,
			Encodings:             []format.Encoding{format.Encoding_PLAIN},
			PathInSchema:          []string{path},
			Codec:                 format.CompressionCodec_UNCOMPRESSED,
			NumValues:             0,
			TotalUncompressedSize: 0,
			TotalCompressedSize:   0,
			DataPageOffset:        0,
		},
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{path}},
		},
	}
}

func encryptedOffsetTestColumn(dictionaryPageOffset, dataPageOffset int64) *format.ColumnChunk {
	return &format.ColumnChunk{
		MetaData: &format.ColumnMetaData{
			Type:                 format.Type_INT32,
			PathInSchema:         []string{"leaf"},
			Codec:                format.CompressionCodec_UNCOMPRESSED,
			DataPageOffset:       dataPageOffset,
			DictionaryPageOffset: int64Ptr(dictionaryPageOffset),
		},
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		},
	}
}

func valueColumnPathWithLeaf(t *testing.T, pr *ParquetReader, leaf string) string {
	t.Helper()

	for _, path := range pr.SchemaHandler.ValueColumns {
		parts := common.StrToPath(path)
		if len(parts) > 0 && strings.EqualFold(parts[len(parts)-1], leaf) {
			return path
		}
	}
	t.Fatalf("value column with leaf %q not found in %v", leaf, pr.SchemaHandler.ValueColumns)
	return ""
}

func buildEncryptedFooterFile(t *testing.T, key, aadPrefix, fileUnique []byte, footer *format.FileMetaData) []byte {
	t.Helper()
	return buildEncryptedFooterFileWithAlgorithm(t, key, aadPrefix, fileUnique, footer, &format.EncryptionAlgorithm{
		AES_GCM_V1: &format.AesGcmV1{
			AadPrefix:     aadPrefix,
			AadFileUnique: fileUnique,
		},
	})
}

func buildPlainFooterFile(t *testing.T, footer *format.FileMetaData) []byte {
	t.Helper()

	footerBytes := serializeThrift(t, footer)
	file := append([]byte(common.MagicBytes), footerBytes...)
	var footerSize [4]byte
	binary.LittleEndian.PutUint32(footerSize[:], uint32(len(footerBytes)))
	file = append(file, footerSize[:]...)
	file = append(file, []byte(common.MagicBytes)...)
	return file
}

func buildEncryptedFooterFileWithKeyMetadata(t *testing.T, key, keyMetadata, aadPrefix, fileUnique []byte, footer *format.FileMetaData) []byte {
	t.Helper()

	footerBytes := serializeThrift(t, footer)
	algorithm := &format.EncryptionAlgorithm{
		AES_GCM_V1: &format.AesGcmV1{
			AadPrefix:     aadPrefix,
			AadFileUnique: fileUnique,
		},
	}
	cryptoMeta := &format.FileCryptoMetaData{EncryptionAlgorithm: algorithm, KeyMetadata: keyMetadata}
	cryptoMetaBytes := serializeThrift(t, cryptoMeta)
	encryptedFooter := encryptGCMModule(t, key, encryption.AAD(aadPrefix, fileUnique, encryption.ModuleFooter, 0, 0, 0), footerBytes)

	section := append(append([]byte{}, cryptoMetaBytes...), encryptedFooter...)
	file := append([]byte(common.MagicBytesEncrypted), section...)
	var footerSize [4]byte
	binary.LittleEndian.PutUint32(footerSize[:], uint32(len(section)))
	file = append(file, footerSize[:]...)
	file = append(file, []byte(common.MagicBytesEncrypted)...)
	return file
}

func buildEncryptedFooterFileWithAlgorithm(t *testing.T, key, aadPrefix, fileUnique []byte, footer *format.FileMetaData, algorithm *format.EncryptionAlgorithm) []byte {
	t.Helper()

	footerBytes := serializeThrift(t, footer)
	cryptoMeta := &format.FileCryptoMetaData{EncryptionAlgorithm: algorithm}
	cryptoMetaBytes := serializeThrift(t, cryptoMeta)
	encryptedFooter := encryptGCMModule(t, key, encryption.AAD(aadPrefix, fileUnique, encryption.ModuleFooter, 0, 0, 0), footerBytes)

	section := append(append([]byte{}, cryptoMetaBytes...), encryptedFooter...)
	file := append([]byte(common.MagicBytesEncrypted), section...)
	var footerSize [4]byte
	binary.LittleEndian.PutUint32(footerSize[:], uint32(len(section)))
	file = append(file, footerSize[:]...)
	file = append(file, []byte(common.MagicBytesEncrypted)...)
	return file
}

func buildPlaintextEncryptedFooterFile(t *testing.T, key, aadPrefix, fileUnique []byte, footer *format.FileMetaData) []byte {
	t.Helper()
	footerBytes := serializeThrift(t, footer)
	signature := signPlaintextFooter(t, key, encryption.AAD(aadPrefix, fileUnique, encryption.ModuleFooter, 0, 0, 0), footerBytes)
	section := append(append([]byte{}, footerBytes...), signature...)
	file := append([]byte(common.MagicBytes), section...)
	var footerSize [4]byte
	binary.LittleEndian.PutUint32(footerSize[:], uint32(len(section)))
	file = append(file, footerSize[:]...)
	file = append(file, []byte(common.MagicBytes)...)
	return file
}

// rewriteEncryptedFooter decrypts an AES-GCM encrypted footer, lets mutate change it, and encrypts it again with the same key and AAD.
func rewriteEncryptedFooter(t *testing.T, data, footerKey []byte, mutate func(*format.FileMetaData)) []byte {
	t.Helper()
	ctx := context.Background()
	size := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	start := len(data) - 8 - size
	section := data[start : len(data)-8]
	fileCrypto, consumed, err := readFileCryptoMetaData(ctx, section)
	require.NoError(t, err)
	module, err := encryption.DecodeModule(section[consumed:])
	require.NoError(t, err)
	algorithm := fileCrypto.GetEncryptionAlgorithm().GetAES_GCM_V1()
	aad := encryption.AAD(algorithm.GetAadPrefix(), algorithm.GetAadFileUnique(), encryption.ModuleFooter, 0, 0, 0)
	plain, err := encryption.DecryptGCM(footerKey, aad, module)
	require.NoError(t, err)
	footer, err := readFileMetaDataFromBytes(ctx, plain)
	require.NoError(t, err)
	mutate(footer)

	section = append(append([]byte(nil), section[:consumed]...), encryptGCMModule(t, footerKey, aad, serializeThrift(t, footer))...)
	out := append(append([]byte(nil), data[:start]...), section...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(section)))
	return append(out, common.MagicBytesEncrypted...)
}

func serializeThrift(t *testing.T, value thrift.TStruct) []byte {
	t.Helper()
	serializer := thrift.NewTSerializer()
	serializer.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(serializer.Transport)
	buf, err := serializer.Write(context.TODO(), value)
	require.NoError(t, err)
	return buf
}

func signPlaintextFooter(t *testing.T, key, aad, plaintext []byte) []byte {
	t.Helper()
	nonce := []byte("123456789012")
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	gcm, err := cipher.NewGCMWithNonceSize(block, len(nonce))
	require.NoError(t, err)
	sealed := gcm.Seal(nil, nonce, plaintext, aad)
	signature := append([]byte{}, nonce...)
	return append(signature, sealed[len(sealed)-16:]...)
}

func encryptGCMModule(t *testing.T, key, aad, plaintext []byte) []byte {
	t.Helper()
	nonce := []byte("123456789012")
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	gcm, err := cipher.NewGCMWithNonceSize(block, len(nonce))
	require.NoError(t, err)
	body := append(append([]byte{}, nonce...), gcm.Seal(nil, nonce, plaintext, aad)...)
	buf := make([]byte, 4, 4+len(body))
	binary.LittleEndian.PutUint32(buf, uint32(len(body)))
	return append(buf, body...)
}

func int32Ptr(v int32) *int32 {
	return &v
}

func boolPtr(v bool) *bool {
	return &v
}

func int16Ptr(v int16) *int16 {
	return &v
}

func int64Ptr(v int64) *int64 {
	return &v
}

func TestOptionalColumnKeyRetriesAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pr := &ParquetReader{}
	key := []byte("0123456789abcdef")
	applyReaderOptionsForTest(t, pr, WithKeyRetriever(func(lookup context.Context, _ []byte) ([]byte, error) {
		if lookup == ctx {
			cancel()
			return nil, fmt.Errorf("lookup: %w", lookup.Err())
		}
		return key, nil
	}))
	chunk := &format.ColumnChunk{CryptoMetadata: &format.ColumnCryptoMetaData{
		ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{KeyMetadata: []byte("kms")},
	}}
	require.NoError(t, pr.setContext(ctx))
	_, err := pr.resolveOptionalColumnKey(chunk)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, pr.setContext(t.Context()))
	got, err := pr.resolveColumnKey(chunk)
	require.NoError(t, err)
	require.Equal(t, key, got)
}
