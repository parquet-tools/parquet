package writer

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/reader"
)

func TestEncryptedWriterKeyRetriever(t *testing.T) {
	t.Parallel()

	keys := map[string][]byte{
		testFooterKeyID: []byte("0123456789abcdef"),
		testNameKeyID:   []byte("abcdef0123456789"),
	}
	keyRetriever := func(_ context.Context, keyMetadata []byte) ([]byte, error) {
		return keys[string(keyMetadata)], nil
	}

	var buf bytes.Buffer
	pw, err := NewParquetWriter(
		context.Background(), &buf,
		new(encryptedWriterRecord),
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(32),
		WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		WithFooterKeyMetadata([]byte(testFooterKeyID)),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKeyByMetadata([]byte(testNameKeyID))),
		WithKeyRetriever(keyRetriever),
		WithAADPrefix([]byte("writer-test")),
		WithAADFileUnique([]byte("file-unique3")),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), encryptedWriterRecord{ID: 1, Name: "alpha"}))
	require.NoError(t, pw.WriteStop(context.Background()))

	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())),
		new(encryptedWriterRecord),
		reader.WithKeyRetriever(keyRetriever),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, pr.ReadStop(context.Background()))
	}()

	rows := make([]encryptedWriterRecord, 1)
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []encryptedWriterRecord{{ID: 1, Name: "alpha"}}, rows)
}

func TestEncryptedWriterFooterKeyPrecedence(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	wrongFooterKey := []byte("abcdef0123456789")
	keyRetriever := func(_ context.Context, keyMetadata []byte) ([]byte, error) {
		return wrongFooterKey, nil
	}

	var buf bytes.Buffer
	pw, err := NewParquetWriter(
		context.Background(), &buf,
		new(encryptedWriterRecord),
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(32),
		WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		WithFooterKey(footerKey),
		WithFooterKeyMetadata([]byte(testFooterKeyID)),
		WithKeyRetriever(keyRetriever),
		WithAADPrefix([]byte("writer-test")),
		WithAADFileUnique([]byte("file-unique4")),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), encryptedWriterRecord{ID: 1, Name: "alpha"}))
	require.NoError(t, pw.WriteStop(context.Background()))

	// WithFooterKey wins: file was encrypted with footerKey, not wrongFooterKey from retriever
	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())),
		new(encryptedWriterRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, pr.ReadStop(context.Background()))
	}()

	rows := make([]encryptedWriterRecord, 1)
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []encryptedWriterRecord{{ID: 1, Name: "alpha"}}, rows)
}

func TestEncryptedWriterColumnKeyPrecedence(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	wrongNameKey := []byte("1234567890abcdef")
	keyRetriever := func(_ context.Context, keyMetadata []byte) ([]byte, error) {
		if string(keyMetadata) == testNameKeyID {
			return wrongNameKey, nil
		}
		return nil, nil
	}

	var buf bytes.Buffer
	pw, err := NewParquetWriter(
		context.Background(), &buf,
		new(encryptedWriterRecord),
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(32),
		WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nameKey, []byte(testNameKeyID))),
		WithKeyRetriever(keyRetriever),
		WithAADPrefix([]byte("writer-test")),
		WithAADFileUnique([]byte("file-unique5")),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), encryptedWriterRecord{ID: 1, Name: "alpha"}))
	require.NoError(t, pw.WriteStop(context.Background()))

	pr, err := reader.NewParquetReader(
		context.Background(), bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())),
		new(encryptedWriterRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey(columnpath.Path{"name"}, nameKey),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, pr.ReadStop(context.Background()))
	}()

	rows := make([]encryptedWriterRecord, 1)
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []encryptedWriterRecord{{ID: 1, Name: "alpha"}}, rows)
}

func TestWithEncryptionValidatesKeys(t *testing.T) {
	t.Parallel()

	t.Run("invalid footer key size", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(new(encryptedWriterRecord), WithFooterKey([]byte("short")))
		require.ErrorContains(t, err, "invalid AES footer key size")
	})

	t.Run("invalid column key size", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey([]byte("short"))),
		)
		require.ErrorContains(t, err, `column name has invalid AES key size`)
	})

	t.Run("invalid column key size from key retriever", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKeyByMetadata([]byte(testNameKeyID))),
			WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return []byte("short"), nil }),
		)
		require.ErrorContains(t, err, `column name resolved key has invalid AES size`)
	})

	t.Run("supply_aad_prefix without aad_prefix", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithSupplyAADPrefix(true),
		)
		require.ErrorContains(t, err, "WithSupplyAADPrefix: AADPrefix must be non-empty")
	})
}

func TestEncryptedWriterKeyRetrieverErrors(t *testing.T) {
	t.Parallel()

	retrieverErr := errors.New("KMS unavailable")

	t.Run("footer key retriever error", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKeyMetadata([]byte(testFooterKeyID)),
			WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, retrieverErr }),
		)
		require.ErrorContains(t, err, "retrieve footer key")
		require.ErrorIs(t, err, retrieverErr)
	})

	t.Run("column key retriever error", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKeyByMetadata([]byte(testNameKeyID))),
			WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, retrieverErr }),
		)
		require.ErrorContains(t, err, "retrieve column key")
		require.ErrorIs(t, err, retrieverErr)
	})
}

func TestWithEncryptionUnsupportedAlgorithm(t *testing.T) {
	t.Parallel()

	_, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithEncryption(EncryptionConfig{
			FooterKey: []byte("0123456789abcdef"),
			Algorithm: EncryptionAlgorithm(99),
		}),
	)
	require.ErrorContains(t, err, "unsupported encryption algorithm")
}

func TestWithColumnEncryptedValidatesPathAgainstSchema(t *testing.T) {
	t.Parallel()

	t.Run("unknown column encryption path is rejected", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{"invalid_name"}, ColumnKey([]byte("abcdef0123456789"))),
		)
		require.ErrorContains(t, err, "WithColumnEncrypted")
		require.ErrorContains(t, err, "invalid_name")
	})

	t.Run("intermediate path is rejected", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRootNamedRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{common.ParGoRootExName}, ColumnKey([]byte("abcdef0123456789"))),
		)
		require.EqualError(t, err, "validate encryption column keys: WithColumnEncrypted: path "+common.ParGoRootExName+" does not match any schema column")
	})

	t.Run("root-prefixed path is rejected", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{common.ParGoRootExName, "name"}, ColumnKey([]byte("abcdef0123456789"))),
		)
		require.ErrorContains(t, err, "WithColumnEncrypted")
		require.ErrorContains(t, err, common.ParGoRootExName+".name")
	})

	t.Run("valid column encryption path is accepted", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey([]byte("abcdef0123456789"))),
		)
		require.NoError(t, err)
	})

	t.Run("column named like root is accepted", func(t *testing.T) {
		t.Parallel()
		_, _, err := createTestParquetWriter(
			new(encryptedWriterRootNamedRecord),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{common.ParGoRootExName, "name"}, ColumnKey([]byte("abcdef0123456789"))),
		)
		require.NoError(t, err)
	})

	t.Run("SetSchemaHandlerFromJSON also validates", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		pw, err := NewParquetWriter(
			context.Background(), &buf,
			nil,
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted(columnpath.Path{"invalid_name"}, ColumnKey([]byte("abcdef0123456789"))),
		)
		require.NoError(t, err) // no schema yet, validation deferred
		err = pw.SetSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=id, type=INT32"}, {"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`)
		require.ErrorContains(t, err, "invalid_name")
	})
}

type encryptedWriterRootNamedRecord struct {
	Root encryptedWriterRootNamedGroup `parquet:"name=parquet_go_root"`
}

type encryptedWriterRootNamedGroup struct {
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func TestWithEncryptionOwnsItsConfig(t *testing.T) {
	t.Parallel()

	// callerConfig gives every slice spare capacity, so an in-place append would show.
	callerConfig := func() EncryptionConfig {
		grow := func(s string) []byte { return append(make([]byte, 0, 64), s...) }
		return EncryptionConfig{
			FooterKey:         grow("0123456789abcdef"),
			FooterKeyMetadata: grow("footer-id"),
			AADPrefix:         grow("prefix"),
			AADFileUnique:     grow("file-unique"),
			ColumnKeys: []EncryptionColumnKey{
				{Path: append(make(columnpath.Path, 0, 4), "name"), Key: grow("fedcba9876543210"), KeyMetadata: grow("name-id")},
			},
		}
	}
	later := []WriterOption{
		WithFooterKey([]byte("ABCDEFGHIJKLMNOP"), []byte("other-footer-id")),
		WithFooterKeyMetadata([]byte("newer-footer-id")),
		WithAADPrefix([]byte("other-prefix")),
		WithAADFileUnique([]byte("other-unique")),
		WithColumnEncrypted(columnpath.Path{"score"}, ColumnKey([]byte("ABCDEFGHIJKLMNOP"))),
	}

	t.Run("later options leave the caller's config alone", func(t *testing.T) {
		t.Parallel()
		config := callerConfig()
		cfg, errs := applyOptionsForTest(append([]WriterOption{WithEncryption(config)}, later...)...)
		require.Empty(t, errs)
		require.Equal(t, []byte("ABCDEFGHIJKLMNOP"), cfg.FooterKey)
		require.Equal(t, columnpath.Path{"score"}, cfg.ColumnKeys[1].Path)
		require.Equal(t, callerConfig(), config)
	})

	t.Run("one option shared by two writers", func(t *testing.T) {
		t.Parallel()
		opt := WithEncryption(callerConfig())
		_, errs := applyOptionsForTest(append([]WriterOption{opt}, later...)...)
		require.Empty(t, errs)
		cfg, errs := applyOptionsForTest(opt)
		require.Empty(t, errs)
		require.Equal(t, callerConfig(), *cfg)
	})

	t.Run("caller changes after the call", func(t *testing.T) {
		t.Parallel()
		config := callerConfig()
		opt := WithEncryption(config)
		config.FooterKey[0] = 'X'
		config.ColumnKeys[0].Path[0] = "X"
		config.ColumnKeys[0].Key[0] = 'X'
		config.ColumnKeys[0] = EncryptionColumnKey{}
		cfg, errs := applyOptionsForTest(opt)
		require.Empty(t, errs)
		require.Equal(t, callerConfig(), *cfg)
	})
}

func TestEncryptionByteOptionsCopyAtCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		option func([]byte) WriterOption
		field  func(*EncryptionConfig) []byte
	}{
		{"WithFooterKey key", func(b []byte) WriterOption { return WithFooterKey(b) }, func(c *EncryptionConfig) []byte { return c.FooterKey }},
		{"WithFooterKey metadata", func(b []byte) WriterOption { return WithFooterKey(nil, b) }, func(c *EncryptionConfig) []byte { return c.FooterKeyMetadata }},
		{"WithFooterKeyMetadata", WithFooterKeyMetadata, func(c *EncryptionConfig) []byte { return c.FooterKeyMetadata }},
		{"WithAADPrefix", WithAADPrefix, func(c *EncryptionConfig) []byte { return c.AADPrefix }},
		{"WithAADFileUnique", WithAADFileUnique, func(c *EncryptionConfig) []byte { return c.AADFileUnique }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := []byte("0123456789abcdef")
			arg := bytes.Clone(want)
			opt := tc.option(arg)
			arg[0] = 'X'

			cfg, errs := applyOptionsForTest(opt)
			require.Empty(t, errs)
			require.Equal(t, want, tc.field(cfg))

			// Each writer gets its own copy, so changing one leaves the option intact.
			tc.field(cfg)[0] = 'Y'
			again, errs := applyOptionsForTest(opt)
			require.Empty(t, errs)
			require.Equal(t, want, tc.field(again))
		})
	}
}

func TestWithEncryptionReplacesEarlierOptions(t *testing.T) {
	t.Parallel()

	first, second := []byte("0123456789abcdef"), []byte("ABCDEFGHIJKLMNOP")
	cfg, errs := applyOptionsForTest(WithFooterKey(first), WithColumnEncrypted(columnpath.Path{"name"}), WithEncryption(EncryptionConfig{FooterKey: second}))
	require.Empty(t, errs)
	require.Equal(t, EncryptionConfig{FooterKey: second}, *cfg)

	cfg, errs = applyOptionsForTest(WithEncryption(EncryptionConfig{FooterKey: second}), WithFooterKey(first))
	require.Empty(t, errs)
	require.Equal(t, EncryptionConfig{FooterKey: first}, *cfg)
}
