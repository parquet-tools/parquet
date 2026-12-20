package writer

import (
	"fmt"
	"math"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/perr"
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
func (pw *ParquetWriter) classifyColumn(path []string) columnEncryptionClassification {
	if pw.encryptionState == nil {
		return columnEncryptionClassification{Kind: columnEncryptionPlaintext}
	}
	entry, ok := pw.lookupConfiguredColumn(path)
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

func (pw *ParquetWriter) lookupConfiguredColumn(path []string) (EncryptionColumnKey, bool) {
	if pw.encryptionState == nil {
		return EncryptionColumnKey{}, false
	}
	entry, ok := pw.encryptionState.columnKeys[pw.fullInternalColumnPath(path)]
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
	entry, ok := pw.lookupConfiguredColumn(columnKey.GetPathInSchema())
	if ok && len(entry.Key) > 0 {
		return entry.Key, nil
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
	valid := pw.leafColumnFullInternalPaths()
	normalized := make(map[string]EncryptionColumnKey, len(pw.encryptionState.columnKeyOptions))
	for path, entry := range pw.encryptionState.columnKeyOptions {
		fullPath, ok := pw.fullInternalOptionPath(path, valid)
		if !ok {
			return fmt.Errorf("WithColumnEncrypted: path %s does not match any schema column", columnpath.Format(common.StrToPath(path)))
		}
		normalized[fullPath] = entry
	}
	pw.encryptionState.columnKeys = normalized
	return nil
}

// leafColumnFullInternalPaths returns full internal paths for leaf columns.
func (pw *ParquetWriter) leafColumnFullInternalPaths() map[string]struct{} {
	paths := make(map[string]struct{})
	if pw.SchemaHandler == nil {
		return paths
	}
	for _, path := range pw.SchemaHandler.ValueColumns {
		paths[path] = struct{}{}
	}
	return paths
}

func (pw *ParquetWriter) fullInternalOptionPath(path string, valid map[string]struct{}) (string, bool) {
	fullEx := common.PathToStr(append([]string{pw.SchemaHandler.GetRootExName()}, common.StrToPath(path)...))
	inPath, ok := pw.SchemaHandler.ExPathToInPath[fullEx]
	if !ok {
		return "", false
	}
	if _, ok := valid[inPath]; !ok {
		return "", false
	}
	return inPath, true
}

func (pw *ParquetWriter) fullInternalColumnPath(path []string) string {
	if pw.SchemaHandler == nil {
		return common.PathToStr(path)
	}
	pathStr := common.PathToStr(path)

	if _, ok := pw.SchemaHandler.InPathToExPath[pathStr]; ok {
		return pathStr
	}
	fullIn := common.PathToStr(append([]string{pw.SchemaHandler.GetRootInName()}, path...))
	if _, ok := pw.SchemaHandler.InPathToExPath[fullIn]; ok {
		return fullIn
	}
	fullEx := common.PathToStr(append([]string{pw.SchemaHandler.GetRootExName()}, path...))
	if inPath, ok := pw.SchemaHandler.ExPathToInPath[fullEx]; ok {
		return inPath
	}
	if inPath, ok := pw.SchemaHandler.ExPathToInPath[pathStr]; ok {
		return inPath
	}
	return pathStr
}

func (pw *ParquetWriter) columnCryptoMetadata(path []string, classification columnEncryptionClassification) *format.ColumnCryptoMetaData {
	switch classification.Kind {
	case columnEncryptionFooterKey:
		return &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey(),
		}
	case columnEncryptionColumnKey:
		return &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
				PathInSchema: pw.columnExternalPath(path),
				KeyMetadata:  append([]byte(nil), classification.KeyMetadata...),
			},
		}
	default:
		return nil
	}
}

func (pw *ParquetWriter) columnExternalPath(path []string) []string {
	if pw.SchemaHandler == nil {
		return path
	}
	fullIn := pw.fullInternalColumnPath(path)
	if exPath, ok := pw.SchemaHandler.InPathToExPath[fullIn]; ok {
		exPathParts := common.StrToPath(exPath)
		if len(exPathParts) > 1 {
			return exPathParts[1:]
		}
	}
	return path
}

func (pw *ParquetWriter) encryptColumnMetadata(rowGroupOrdinal, columnOrdinal int16, column *format.ColumnChunk) error {
	if pw.encryptionState == nil || column == nil || column.MetaData == nil {
		return nil
	}
	path := column.MetaData.GetPathInSchema()
	classification := pw.classifyColumn(path)
	if classification.Kind == columnEncryptionPlaintext {
		// Plaintext columns have no CryptoMetadata and keep their statistics in the
		// clear, as the spec allows.
		return nil
	}
	footerKey := classification.Kind == columnEncryptionFooterKey
	column.CryptoMetadata = pw.columnCryptoMetadata(path, classification)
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
