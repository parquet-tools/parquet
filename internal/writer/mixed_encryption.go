package writer

import (
	"fmt"
	"math"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// columnEncryptionKind is how a column is encrypted: plaintext has no CryptoMetadata or module
// encryption, and footer and column keys set the matching CryptoMetadata.
type columnEncryptionKind int

const (
	columnEncryptionPlaintext columnEncryptionKind = iota
	columnEncryptionFooterKey
	columnEncryptionColumnKey
)

// columnEncryptionClassification is a column's resolved encryption. Key is empty for plaintext,
// and KeyMetadata is set only for column keys stored for readers.
type columnEncryptionClassification struct {
	Kind        columnEncryptionKind
	Key         []byte
	KeyMetadata []byte
}

// classifyColumn looks up a leaf in ColumnKeys: an empty entry means the footer key,
// a key means that column key with its metadata, and an unlisted leaf is plaintext.
func (pw *ParquetWriter) classifyColumn(leaf int) columnEncryptionClassification {
	if pw.encryptionState == nil {
		return columnEncryptionClassification{Kind: columnEncryptionPlaintext}
	}
	entry, ok := pw.lookupConfiguredColumn(leaf)
	if !ok {
		return columnEncryptionClassification{Kind: columnEncryptionPlaintext}
	}
	if len(entry.Key) == 0 {
		return columnEncryptionClassification{
			Kind: columnEncryptionFooterKey,
			Key:  pw.encryptionState.footerKey,
		}
	}
	return columnEncryptionClassification{
		Kind:        columnEncryptionColumnKey,
		Key:         entry.Key,
		KeyMetadata: entry.KeyMetadata,
	}
}

func (pw *ParquetWriter) lookupConfiguredColumn(leaf int) (EncryptionColumnKey, bool) {
	if pw.encryptionState == nil {
		return EncryptionColumnKey{}, false
	}
	entry, ok := pw.encryptionState.columnKeys[leaf]
	if ok && len(entry.Key) > 0 {
		return entry, true
	}
	return EncryptionColumnKey{}, ok
}

// keyForEncryptedColumn returns the key for column, the chunk of leaf in its row group.
func (pw *ParquetWriter) keyForEncryptedColumn(leaf int, column *format.ColumnChunk) ([]byte, error) {
	if column.GetCryptoMetadata().IsSetENCRYPTION_WITH_FOOTER_KEY() {
		return pw.encryptionState.footerKey, nil
	}
	columnKey := column.GetCryptoMetadata().GetENCRYPTION_WITH_COLUMN_KEY()
	if columnKey == nil {
		return nil, perr.Errorf(perr.ErrUnsupported, "unsupported column crypto metadata")
	}
	if entry, ok := pw.lookupConfiguredColumn(leaf); ok && len(entry.Key) > 0 {
		return entry.Key, nil
	}
	return nil, fmt.Errorf("missing encryption key for column %s", pw.leafName(leaf))
}

// validateEncryptionColumnKeys checks every column-key path against the schema's leaves, so a typo
// fails rather than silently leaving a column unencrypted.
func (pw *ParquetWriter) validateEncryptionColumnKeys() error {
	if pw.encryptionState == nil || pw.SchemaHandler == nil {
		return nil
	}
	if last := pw.SchemaHandler.GetColumnNum() - 1; last > math.MaxInt16 {
		return fmt.Errorf("column ordinal %d exceeds encryption limit %d", last, math.MaxInt16)
	}
	// Options name external paths, so they are resolved again for every schema the writer is given.
	if len(pw.encryptionState.columnKeyOptions) == 0 {
		return nil
	}
	normalized := make(map[int]EncryptionColumnKey, len(pw.encryptionState.columnKeyOptions))
	for _, entry := range pw.encryptionState.columnKeyOptions {
		leaf, ok := pw.leafOf(entry.Path)
		if !ok {
			return fmt.Errorf("WithColumnEncrypted: path %s does not match any schema column", entry.Path)
		}
		normalized[leaf] = entry
	}
	pw.encryptionState.columnKeys = normalized
	return nil
}

// leafOf returns the position among the schema's leaves of the column at file path filePath.
func (pw *ParquetWriter) leafOf(filePath columnpath.Path) (int, bool) {
	index, err := schema.LookupLeaf(pw.SchemaHandler, filePath)
	if err != nil {
		return -1, false
	}
	return schema.LeafOrdinal(pw.SchemaHandler, index), true
}

// fileColumnPath returns the file path of the column at leaf, or nil if there is none.
func (pw *ParquetWriter) fileColumnPath(leaf int) []string {
	leaves := schema.Leaves(pw.SchemaHandler)
	if leaf < 0 || leaf >= len(leaves) {
		return nil
	}
	return schema.ColumnPath(pw.SchemaHandler, leaves[leaf])
}

func (pw *ParquetWriter) columnCryptoMetadata(leaf int, classification columnEncryptionClassification) *format.ColumnCryptoMetaData {
	switch classification.Kind {
	case columnEncryptionFooterKey:
		return &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		}
	case columnEncryptionColumnKey:
		return &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
				PathInSchema: pw.fileColumnPath(leaf),
				KeyMetadata:  append([]byte(nil), classification.KeyMetadata...),
			},
		}
	default:
		return nil
	}
}

func (pw *ParquetWriter) encryptColumnMetadata(rowGroupOrdinal, columnOrdinal int16, column *format.ColumnChunk) error {
	if pw.encryptionState == nil || column == nil || column.MetaData == nil {
		return nil
	}
	leaf := int(columnOrdinal)
	classification := pw.classifyColumn(leaf)
	if classification.Kind == columnEncryptionPlaintext {
		// Plaintext columns have no CryptoMetadata and keep their statistics in the
		// clear, as the spec allows.
		return nil
	}
	footerKey := classification.Kind == columnEncryptionFooterKey
	column.CryptoMetadata = pw.columnCryptoMetadata(leaf, classification)
	plaintextFooter := pw.encryptionState.plaintextFooter
	// The encrypted footer protects a footer-key column's metadata, and the spec
	// forbids encrypted_column_metadata here.
	if !plaintextFooter && footerKey {
		return nil
	}
	plain, err := serializeCompact(pw.context(), column.MetaData)
	if err != nil {
		return fmt.Errorf("serialize column metadata: %w", err)
	}
	module, err := encryption.EncryptGCM(classification.Key, pw.moduleAAD(encryption.ModuleColumnMetaData, rowGroupOrdinal, columnOrdinal, 0), plain)
	if err != nil {
		return fmt.Errorf("encrypt column metadata: %w", err)
	}
	encoded, err := encryption.EncodeModule(module)
	if err != nil {
		return fmt.Errorf("encode column metadata module: %w", err)
	}
	column.EncryptedColumnMetadata = encoded
	if !plaintextFooter {
		// Encryption spec 5.4: a column-key column's metadata is not set in an encrypted footer,
		// so readers with only the footer key cannot see it.
		column.MetaData = nil
		return nil
	}
	// A plaintext footer keeps metadata for legacy readers, but every encrypted column's
	// statistics appear only in the authenticated encrypted_column_metadata.
	column.MetaData.Statistics = nil
	column.MetaData.SizeStatistics = nil
	column.MetaData.GeospatialStatistics = nil
	return nil
}
