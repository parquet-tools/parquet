package writer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/columnpath"
)

// applyOptionsForTest applies options to a fresh ParquetWriter and returns its encryption config
// and option errors, without NewParquetWriter's schema and encryption validation.
func applyOptionsForTest(opts ...WriterOption) (*EncryptionConfig, []error) {
	pw := &ParquetWriter{}
	for _, opt := range opts {
		opt.apply(pw)
	}
	return pw.encryptionConfig, pw.optionErrors
}

// columnKeyEntry returns the entry keys holds for path, failing the test when there is none.
func columnKeyEntry(t *testing.T, keys []EncryptionColumnKey, path ...string) EncryptionColumnKey {
	t.Helper()
	i := slices.IndexFunc(keys, func(entry EncryptionColumnKey) bool { return slices.Equal(entry.Path, path) })
	require.GreaterOrEqual(t, i, 0, "no entry for %q", path)
	return keys[i]
}

func TestColumnFooterKeyOption(t *testing.T) {
	t.Parallel()

	cfg, errs := applyOptionsForTest(
		WithColumnEncrypted(columnpath.Path{"name"}),
		WithColumnEncrypted(columnpath.Path{"score"}, ColumnFooterKey()),
	)
	require.Empty(t, errs)
	require.NotNil(t, cfg)
	require.Equal(t, []EncryptionColumnKey{{Path: columnpath.Path{"name"}}, {Path: columnpath.Path{"score"}}}, cfg.ColumnKeys)
}

func TestWithColumnEncryptedRejectsEmptyPath(t *testing.T) {
	t.Parallel()

	for _, path := range []columnpath.Path{nil, {}} {
		t.Run(fmt.Sprintf("%#v", path), func(t *testing.T) {
			t.Parallel()
			cfg, errs := applyOptionsForTest(WithColumnEncrypted(path))
			require.Nil(t, cfg)
			require.Len(t, errs, 1)
			require.ErrorContains(t, errs[0], "WithColumnEncrypted: path must be non-empty")
		})
	}
}

func TestColumnKeyOption(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	kmd := []byte("name-key")

	t.Run("key only", func(t *testing.T) {
		t.Parallel()
		cfg, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(key)))
		require.Empty(t, errs)
		entry := columnKeyEntry(t, cfg.ColumnKeys, "name")
		require.Equal(t, key, entry.Key)
		require.Empty(t, entry.KeyMetadata)
	})

	t.Run("key with stored metadata", func(t *testing.T) {
		t.Parallel()
		cfg, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(key, kmd)))
		require.Empty(t, errs)
		entry := columnKeyEntry(t, cfg.ColumnKeys, "name")
		require.Equal(t, key, entry.Key)
		require.Equal(t, kmd, entry.KeyMetadata)
	})

	for name, empty := range map[string][]byte{"nil key rejected": nil, "empty key rejected": {}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// An empty key must not fall back to the footer key or the key retriever.
			cfg, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(empty, kmd)))
			require.Len(t, errs, 1)
			require.ErrorContains(t, errs[0], `WithColumnEncrypted name`)
			require.ErrorContains(t, errs[0], `ColumnKey: key must not be empty`)
			require.Empty(t, cfg.ColumnKeys)
		})
	}

	t.Run("two metadata args rejected", func(t *testing.T) {
		t.Parallel()
		_, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(key, kmd, kmd)))
		require.Len(t, errs, 1)
		require.ErrorContains(t, errs[0], `WithColumnEncrypted name`)
		require.ErrorContains(t, errs[0], "at most one keyMetadata argument accepted, got 2")
	})
}

func TestColumnKeyByMetadataOption(t *testing.T) {
	t.Parallel()

	kmd := []byte("name-key")

	t.Run("valid metadata", func(t *testing.T) {
		t.Parallel()
		cfg, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, ColumnKeyByMetadata(kmd)))
		require.Empty(t, errs)
		entry := columnKeyEntry(t, cfg.ColumnKeys, "name")
		require.Empty(t, entry.Key)
		require.Equal(t, kmd, entry.KeyMetadata)
	})

	t.Run("nil metadata rejected", func(t *testing.T) {
		t.Parallel()
		_, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, ColumnKeyByMetadata(nil)))
		require.Len(t, errs, 1)
		require.ErrorContains(t, errs[0], `WithColumnEncrypted name`)
		require.ErrorContains(t, errs[0], "ColumnKeyByMetadata: keyMetadata must be non-empty")
	})

	t.Run("empty metadata rejected", func(t *testing.T) {
		t.Parallel()
		_, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, ColumnKeyByMetadata([]byte{})))
		require.Len(t, errs, 1)
		require.ErrorContains(t, errs[0], "ColumnKeyByMetadata: keyMetadata must be non-empty")
	})
}

func TestWithColumnEncryptedMultipleSubOptions(t *testing.T) {
	t.Parallel()

	_, errs := applyOptionsForTest(
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnFooterKey(), ColumnKey([]byte("0123456789abcdef"))),
	)
	require.Len(t, errs, 1)
	require.ErrorContains(t, errs[0], `WithColumnEncrypted name`)
	require.ErrorContains(t, errs[0], "at most one sub-option allowed, got 2")
}

func TestWithColumnEncryptedNilOption(t *testing.T) {
	t.Parallel()

	cfg, errs := applyOptionsForTest(WithColumnEncrypted(columnpath.Path{"name"}, nil))
	require.Len(t, errs, 1)
	require.EqualError(t, errs[0], "WithColumnEncrypted name: option must not be nil")
	require.Empty(t, cfg.ColumnKeys)
}

func TestWithColumnEncryptedLastCallWins(t *testing.T) {
	t.Parallel()

	key1 := []byte("0123456789abcdef")
	key2 := []byte("abcdef0123456789")

	t.Run("footer-key then column-key", func(t *testing.T) {
		t.Parallel()
		cfg, errs := applyOptionsForTest(
			WithColumnEncrypted(columnpath.Path{"name"}),
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(key2)),
		)
		require.Empty(t, errs)
		entry := columnKeyEntry(t, cfg.ColumnKeys, "name")
		require.Equal(t, key2, entry.Key)
	})

	t.Run("column-key then footer-key", func(t *testing.T) {
		t.Parallel()
		cfg, errs := applyOptionsForTest(
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(key1)),
			WithColumnEncrypted(columnpath.Path{"name"}),
		)
		require.Empty(t, errs)
		require.Equal(t, []EncryptionColumnKey{{Path: columnpath.Path{"name"}}}, cfg.ColumnKeys)
	})

	t.Run("two column-keys", func(t *testing.T) {
		t.Parallel()
		cfg, errs := applyOptionsForTest(
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(key1)),
			WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(key2)),
		)
		require.Empty(t, errs)
		entry := columnKeyEntry(t, cfg.ColumnKeys, "name")
		require.Equal(t, key2, entry.Key)
	})

	t.Run("other paths keep their order", func(t *testing.T) {
		t.Parallel()
		cfg, errs := applyOptionsForTest(
			WithColumnEncrypted(columnpath.Path{"a", "b"}),
			WithColumnEncrypted(columnpath.Path{"a\x01b"}, ColumnKey(key1)),
			WithColumnEncrypted(columnpath.Path{"a", "b"}, ColumnKey(key2)),
		)
		require.Empty(t, errs)
		require.Equal(t, []EncryptionColumnKey{
			{Path: columnpath.Path{"a", "b"}, Key: key2},
			{Path: columnpath.Path{"a\x01b"}, Key: key1},
		}, cfg.ColumnKeys)
	})

	t.Run("caller edits after the call are ignored", func(t *testing.T) {
		t.Parallel()
		path := columnpath.Path{"name"}
		opt := WithColumnEncrypted(path)
		path[0] = "score"
		cfg, errs := applyOptionsForTest(opt)
		require.Empty(t, errs)
		require.Equal(t, []EncryptionColumnKey{{Path: columnpath.Path{"name"}}}, cfg.ColumnKeys)
	})
}

func TestStructLiteralFooterKeySentinel(t *testing.T) {
	t.Parallel()

	// User builds the map literally — the zero EncryptionColumnKey value
	// must produce footer-key encryption, mirroring WithColumnEncrypted(p).
	cfg := EncryptionConfig{
		FooterKey: []byte("0123456789abcdef"),
		ColumnKeys: []EncryptionColumnKey{
			{Path: columnpath.Path{"name"}},
		},
	}
	state, err := newEncryptionState(t.Context(), cfg)
	require.NoError(t, err)
	require.Equal(t, []EncryptionColumnKey{{Path: columnpath.Path{"name"}}}, state.columnKeyOptions)
}

func TestNewEncryptionStateAcceptsFooterKeySentinel(t *testing.T) {
	t.Parallel()

	cfg := EncryptionConfig{
		FooterKey: []byte("0123456789abcdef"),
		ColumnKeys: []EncryptionColumnKey{
			{Path: columnpath.Path{"name"}}, // footer-key sentinel
		},
	}
	state, err := newEncryptionState(t.Context(), cfg)
	require.NoError(t, err)
	require.Equal(t, []EncryptionColumnKey{{Path: columnpath.Path{"name"}}}, state.columnKeyOptions)
}

func TestNewEncryptionStateRejectsDuplicateColumns(t *testing.T) {
	t.Parallel()

	cfg := EncryptionConfig{
		FooterKey: []byte("0123456789abcdef"),
		ColumnKeys: []EncryptionColumnKey{
			{Path: columnpath.Path{"s", "x\x01y"}},
			{Path: columnpath.Path{"s", "x", "y"}},
			{Path: columnpath.Path{"s", "x\x01y"}, Key: []byte("abcdef0123456789")},
		},
	}
	_, err := newEncryptionState(t.Context(), cfg)
	require.EqualError(t, err, `WithEncryption: ColumnKeys lists column s."x\x01y" more than once`)

	cfg.ColumnKeys = []EncryptionColumnKey{{Path: columnpath.Path{"name"}}, {}}
	_, err = newEncryptionState(t.Context(), cfg)
	require.EqualError(t, err, "WithEncryption: ColumnKeys entry 1 has an empty path")
}

// WithColumnEncrypted adjusts the ColumnKeys that an earlier WithEncryption set, and WithEncryption replaces them.
func TestWithColumnEncryptedAfterWithEncryption(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	config := EncryptionConfig{ColumnKeys: []EncryptionColumnKey{{Path: columnpath.Path{"a"}}, {Path: columnpath.Path{"b"}}}}
	cfg, errs := applyOptionsForTest(
		WithColumnEncrypted(columnpath.Path{"c"}),
		WithEncryption(config),
		WithColumnEncrypted(columnpath.Path{"b"}, ColumnKey(key)),
		WithColumnEncrypted(columnpath.Path{"c"}),
		WithColumnEncrypted(columnpath.Path{"a"}, ColumnKey(key)),
	)
	require.Empty(t, errs)
	require.Equal(t, []EncryptionColumnKey{
		{Path: columnpath.Path{"a"}, Key: key},
		{Path: columnpath.Path{"b"}, Key: key},
		{Path: columnpath.Path{"c"}},
	}, cfg.ColumnKeys)
}

func TestNewEncryptionStateRejectsEmptyColumnRetrieverResult(t *testing.T) {
	t.Parallel()

	cfg := EncryptionConfig{
		FooterKey: []byte("0123456789abcdef"),
		ColumnKeys: []EncryptionColumnKey{
			{Path: columnpath.Path{"name"}, KeyMetadata: []byte("name-key")},
		},
		KeyRetriever: func(context.Context, []byte) ([]byte, error) { return nil, nil },
	}
	_, err := newEncryptionState(t.Context(), cfg)
	require.Error(t, err)
	require.ErrorContains(t, err, `column name resolved to empty key`)
}

func TestNewEncryptionStatePropagatesColumnRetrieverError(t *testing.T) {
	t.Parallel()

	want := errors.New("kms unreachable")
	cfg := EncryptionConfig{
		FooterKey: []byte("0123456789abcdef"),
		ColumnKeys: []EncryptionColumnKey{
			{Path: columnpath.Path{"name"}, KeyMetadata: []byte("name-key")},
		},
		KeyRetriever: func(context.Context, []byte) ([]byte, error) { return nil, want },
	}
	_, err := newEncryptionState(t.Context(), cfg)
	require.ErrorIs(t, err, want)
	require.ErrorContains(t, err, `retrieve column key name`)
}

func TestNewEncryptionStateRejectsByMetadataWithoutRetriever(t *testing.T) {
	t.Parallel()

	cfg := EncryptionConfig{
		FooterKey: []byte("0123456789abcdef"),
		ColumnKeys: []EncryptionColumnKey{
			{Path: columnpath.Path{"name"}, KeyMetadata: []byte("name-key")},
		},
		// No KeyRetriever.
	}
	_, err := newEncryptionState(t.Context(), cfg)
	require.Error(t, err)
	require.ErrorContains(t, err, `column name has KeyMetadata but no KeyRetriever`)
}

func TestNewEncryptionStateAcceptsColumnRetrieverSuccess(t *testing.T) {
	t.Parallel()

	resolved := []byte("abcdef0123456789")
	cfg := EncryptionConfig{
		FooterKey: []byte("0123456789abcdef"),
		ColumnKeys: []EncryptionColumnKey{
			{Path: columnpath.Path{"name"}, KeyMetadata: []byte("name-key")},
		},
		KeyRetriever: func(_ context.Context, md []byte) ([]byte, error) {
			require.Equal(t, []byte("name-key"), md)
			return resolved, nil
		},
	}
	state, err := newEncryptionState(t.Context(), cfg)
	require.NoError(t, err)
	entry := columnKeyEntry(t, state.columnKeyOptions, "name")
	require.Equal(t, resolved, entry.Key)
	require.Equal(t, []byte("name-key"), entry.KeyMetadata)
}

func TestColumnKeyByMetadataWritesColumnCryptoMetadata(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	resolved := []byte("abcdef0123456789")
	keyMetadata := []byte("name-key")

	pw, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey(footerKey),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKeyByMetadata(keyMetadata)),
		WithKeyRetriever(func(_ context.Context, md []byte) ([]byte, error) {
			require.Equal(t, keyMetadata, md)
			return resolved, nil
		}),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), encryptedWriterRecord{ID: 1, Name: "alpha"}))
	require.NoError(t, pw.WriteStop(context.Background()))

	// Chunks follow schema order; the encrypted footer holds no metadata for the name column.
	rg := pw.Footer.RowGroups[0]
	require.Len(t, rg.Columns, 2)
	idCol, nameCol := rg.Columns[0], rg.Columns[1]
	require.Equal(t, []string{"id"}, idCol.MetaData.PathInSchema)
	require.Nil(t, nameCol.MetaData)
	require.Nil(t, idCol.CryptoMetadata)
	nameCrypto := nameCol.CryptoMetadata.GetENCRYPTION_WITH_COLUMN_KEY()
	require.NotNil(t, nameCrypto)
	require.Equal(t, keyMetadata, nameCrypto.GetKeyMetadata())
}

func TestOptionErrorsSurfaceFromNewParquetWriter(t *testing.T) {
	t.Parallel()

	_, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nil)),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, `WithColumnEncrypted name`)
	require.ErrorContains(t, err, "key must not be empty")
}

func TestOptionErrorsRenderOnOneLine(t *testing.T) {
	t.Parallel()

	_, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithColumnEncrypted(columnpath.Path{"name"}, ColumnKey(nil)),
		WithColumnEncrypted(columnpath.Path{"a\nb"}, ColumnKey(nil)),
	)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "\n")
	require.Contains(t, err.Error(), "; ")
	require.ErrorContains(t, err, `WithColumnEncrypted name`)
	require.ErrorContains(t, err, `WithColumnEncrypted "a\nb"`)
}
