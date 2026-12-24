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

// classifyColumn looks up a full internal path in ColumnKeys: an empty entry means the footer key,
// a key means that column key with its metadata, and an unlisted path is plaintext.
func (pw *ParquetWriter) classifyColumn(inPath string) columnEncryptionClassification {
	if pw.encryptionState == nil {
		return columnEncryptionClassification{Kind: columnEncryptionPlaintext}
	}
	entry, ok := pw.lookupConfiguredColumn(inPath)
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

func (pw *ParquetWriter) lookupConfiguredColumn(inPath string) (EncryptionColumnKey, bool) {
	if pw.encryptionState == nil {
		return EncryptionColumnKey{}, false
	}
	entry, ok := pw.encryptionState.columnKeys[inPath]
	if ok && len(entry.Key) > 0 {
		return entry, true
	}
	return EncryptionColumnKey{}, ok
}

func (pw *ParquetWriter) keyForEncryptedColumn(column *format.ColumnChunk) ([]byte, error) {
	if column.GetCryptoMetadata().IsSetENCRYPTION_WITH_FOOTER_KEY() {
		return pw.encryptionState.footerKey, nil
	}
	columnKey := column.GetCryptoMetadata().GetENCRYPTION_WITH_COLUMN_KEY()
	if columnKey == nil {
		return nil, perr.Errorf(perr.ErrUnsupported, "unsupported column crypto metadata")
	}
	// Crypto metadata names the column by its file path.
	if inPath, ok := pw.internalColumnPath(columnKey.GetPathInSchema()); ok {
		if entry, ok := pw.lookupConfiguredColumn(inPath); ok && len(entry.Key) > 0 {
			return entry.Key, nil
		}
	}
	return nil, fmt.Errorf(
		"missing encryption key for column %s",
		columnpath.Format(columnKey.GetPathInSchema()),
	)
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
	normalized := make(map[string]EncryptionColumnKey, len(pw.encryptionState.columnKeyOptions))
	for _, entry := range pw.encryptionState.columnKeyOptions {
		inPath, ok := pw.internalColumnPath(entry.Path)
		if !ok {
			return fmt.Errorf("WithColumnEncrypted: path %s does not match any schema column", entry.Path)
		}
		normalized[inPath] = entry
	}
	pw.encryptionState.columnKeys = normalized
	return nil
}

// internalColumnPath maps a leaf column's file path to its full internal path.
func (pw *ParquetWriter) internalColumnPath(filePath columnpath.Path) (string, bool) {
	index, err := schema.LookupLeaf(pw.SchemaHandler, filePath)
	if err != nil {
		return "", false
	}
	return pw.SchemaHandler.IndexMap[index], true
}

// fileColumnPath maps a full internal path to the column's file path, or nil if none matches.
func (pw *ParquetWriter) fileColumnPath(inPath string) []string {
	if pw.SchemaHandler == nil {
		return nil
	}
	index, ok := pw.SchemaHandler.MapIndex[inPath]
	if !ok {
		return nil
	}
	return schema.ColumnPath(pw.SchemaHandler, index)
}

func (pw *ParquetWriter) columnCryptoMetadata(inPath string, classification columnEncryptionClassification) *format.ColumnCryptoMetaData {
	switch classification.Kind {
	case columnEncryptionFooterKey:
		return &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		}
	case columnEncryptionColumnKey:
		return &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
				PathInSchema: pw.fileColumnPath(inPath),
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
	// WriteStop has run RenameSchema, so the chunk names its column by file path.
	filePath := column.MetaData.GetPathInSchema()
	inPath, ok := pw.internalColumnPath(filePath)
	if !ok {
		return fmt.Errorf("path %q is not in the schema", columnpath.Format(filePath))
	}
	classification := pw.classifyColumn(inPath)
	if classification.Kind == columnEncryptionPlaintext {
		// Plaintext columns have no CryptoMetadata and keep their statistics in the
		// clear, as the spec allows.
		return nil
	}
	footerKey := classification.Kind == columnEncryptionFooterKey
	column.CryptoMetadata = pw.columnCryptoMetadata(inPath, classification)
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
