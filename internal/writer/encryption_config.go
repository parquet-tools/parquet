package writer

import (
	"bytes"
	"context"
	"slices"

	"github.com/parquet-tools/parquet/internal/columnpath"
)

// EncryptionAlgorithm selects the Parquet modular encryption algorithm.
type EncryptionAlgorithm int32

const (
	// EncryptionAESGCMV1 uses AES-GCM for every encrypted module.
	EncryptionAESGCMV1 EncryptionAlgorithm = iota
	// EncryptionAESGCMCTRV1 uses AES-GCM for metadata and AES-CTR for data pages.
	EncryptionAESGCMCTRV1
)

// EncryptionColumnKey configures a column's key and optional key metadata; neither selects
// ENCRYPTION_WITH_FOOTER_KEY.
type EncryptionColumnKey struct {
	// Path names the column by its file field names below the schema root.
	Path columnpath.Path
	// Key is the 16, 24 or 32-byte AES column key. If empty, KeyRetriever resolves it
	// from KeyMetadata, or the footer key is used when both are empty.
	Key []byte
	// KeyMetadata is opaque bytes stored in the file and passed to
	// KeyRetriever when Key is empty.
	KeyMetadata []byte
}

func (k EncryptionColumnKey) clone() EncryptionColumnKey {
	k.Path = slices.Clone(k.Path)
	k.Key = bytes.Clone(k.Key)
	k.KeyMetadata = bytes.Clone(k.KeyMetadata)
	return k
}

// KeyRetriever resolves a Parquet encryption key from key metadata.
type KeyRetriever func(ctx context.Context, keyMetadata []byte) ([]byte, error)

// EncryptionConfig configures modular encryption. FooterKey is required unless KeyRetriever
// resolves one, and columns missing from ColumnKeys are written as plaintext.
type EncryptionConfig struct {
	// Algorithm is EncryptionAESGCMV1 by default, authenticating every module, or EncryptionAESGCMCTRV1,
	// cheaper AES-CTR page bodies that do not detect tampering.
	Algorithm EncryptionAlgorithm
	// FooterKey is the AES footer encryption key (16, 24, or 32 bytes).
	// Required unless KeyRetriever returns a non-empty key for FooterKeyMetadata.
	FooterKey []byte
	// FooterKeyMetadata is opaque bytes stored in the file and passed to
	// KeyRetriever when FooterKey is empty.
	FooterKeyMetadata []byte
	// ColumnKeys lists each encrypted column once; columns not listed are plaintext.
	ColumnKeys []EncryptionColumnKey
	// AADPrefix is the file-identity prefix mixed into every module's AAD.
	// Must be non-empty when SupplyAADPrefix is true.
	AADPrefix []byte
	// AADFileUnique is the per-file part of the AAD, 12 random bytes when empty; set it
	// for deterministic files, such as in content-addressed storage.
	AADFileUnique []byte
	// SupplyAADPrefix omits AADPrefix from the file so readers must supply it
	// via reader.WithAADPrefix. Requires a non-empty AADPrefix.
	SupplyAADPrefix bool
	// PlaintextFooter writes a PAR1 file with a plaintext footer and an
	// AES-GCM signature instead of an encrypted PARE footer.
	PlaintextFooter bool
	// KeyRetriever resolves encryption keys from key metadata at write time.
	// Called for footer and column keys that have no direct key set.
	KeyRetriever KeyRetriever
}

// WithEncryption enables encryption from a copy of config, replacing earlier encryption options;
// later changes to config, or by other options, reach neither the caller nor other writers.
func WithEncryption(config EncryptionConfig) WriterOption {
	snapshot := config.clone()
	return writerOptionFunc(func(pw *ParquetWriter) {
		owned := snapshot.clone()
		pw.encryptionConfig, pw.columnKeyIndex = &owned, nil
	})
}

// clone copies every slice, including ColumnKeys, which options otherwise update in place.
func (c EncryptionConfig) clone() EncryptionConfig {
	c.FooterKey = bytes.Clone(c.FooterKey)
	c.FooterKeyMetadata = bytes.Clone(c.FooterKeyMetadata)
	c.AADPrefix = bytes.Clone(c.AADPrefix)
	c.AADFileUnique = bytes.Clone(c.AADFileUnique)
	c.ColumnKeys = slices.Clone(c.ColumnKeys)
	for i, entry := range c.ColumnKeys {
		c.ColumnKeys[i] = entry.clone()
	}
	return c
}

// WithFooterKey sets the footer encryption key and optional key metadata.
func WithFooterKey(key []byte, keyMetadata ...[]byte) WriterOption {
	key = bytes.Clone(key)
	setMetadata := len(keyMetadata) > 0
	var metadata []byte
	if setMetadata {
		metadata = bytes.Clone(keyMetadata[0])
	}
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.FooterKey = append(config.FooterKey[:0], key...)
		if setMetadata {
			config.FooterKeyMetadata = append(config.FooterKeyMetadata[:0], metadata...)
		}
	})
}

// WithFooterKeyMetadata sets the footer key metadata, stored in the file and passed to the
// WithKeyRetriever callback when no footer key is given.
func WithFooterKeyMetadata(keyMetadata []byte) WriterOption {
	keyMetadata = bytes.Clone(keyMetadata)
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.FooterKeyMetadata = append(config.FooterKeyMetadata[:0], keyMetadata...)
	})
}

// WithKeyRetriever sets the callback resolving keys from key_metadata while writing; it is
// called only where WithFooterKey or ColumnKey gave no key.
func WithKeyRetriever(retriever KeyRetriever) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.KeyRetriever = retriever
	})
}

// WithAADPrefix sets the AAD prefix used for encrypted modules.
func WithAADPrefix(prefix []byte) WriterOption {
	prefix = bytes.Clone(prefix)
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.AADPrefix = append(config.AADPrefix[:0], prefix...)
	})
}

// WithAADFileUnique sets the unique file identifier portion of AAD.
func WithAADFileUnique(fileUnique []byte) WriterOption {
	fileUnique = bytes.Clone(fileUnique)
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.AADFileUnique = append(config.AADFileUnique[:0], fileUnique...)
	})
}

// WithSupplyAADPrefix controls whether the AAD prefix is stored in file
// metadata. When true, readers must supply the prefix with reader.WithAADPrefix.
func WithSupplyAADPrefix(enabled bool) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.SupplyAADPrefix = enabled
	})
}

// WithPlaintextFooter writes an encrypted file with plaintext footer metadata
// and an AES-GCM footer signature.
func WithPlaintextFooter(enabled bool) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.PlaintextFooter = enabled
	})
}

// WithEncryptionAlgorithm sets the modular encryption algorithm.
func WithEncryptionAlgorithm(algorithm EncryptionAlgorithm) WriterOption {
	return writerOptionFunc(func(pw *ParquetWriter) {
		config := pw.ensureEncryptionConfig()
		config.Algorithm = algorithm
	})
}

func (pw *ParquetWriter) ensureEncryptionConfig() *EncryptionConfig {
	if pw.encryptionConfig == nil {
		pw.encryptionConfig = &EncryptionConfig{}
	}
	return pw.encryptionConfig
}

func (pw *ParquetWriter) recordOptionError(err error) {
	pw.optionErrors = append(pw.optionErrors, err)
}
