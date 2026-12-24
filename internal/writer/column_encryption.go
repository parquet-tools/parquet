package writer

import (
	"errors"
	"fmt"
	"slices"

	"github.com/parquet-tools/parquet/internal/columnpath"
)

// ColumnEncryptionOption selects how WithColumnEncrypted encrypts a column. Only
// ColumnFooterKey, ColumnKey and ColumnKeyByMetadata construct one.
type ColumnEncryptionOption interface {
	columnEncryption() columnEncryptionSpec
}

type columnSubOptionKind int

const (
	columnKindFooterKey columnSubOptionKind = iota
	columnKindLiteralKey
	columnKindByMetadata
)

// columnEncryptionSpec holds one ColumnEncryptionOption, with any validation error for
// WithColumnEncrypted to report with the path attached.
type columnEncryptionSpec struct {
	kind        columnSubOptionKind
	key         []byte
	keyMetadata []byte
	err         error
}

func (c columnEncryptionSpec) columnEncryption() columnEncryptionSpec { return c }

// ColumnFooterKey selects ENCRYPTION_WITH_FOOTER_KEY for the column, which is also what
// WithColumnEncrypted does without options.
func ColumnFooterKey() ColumnEncryptionOption {
	return columnEncryptionSpec{kind: columnKindFooterKey}
}

// ColumnKey selects ENCRYPTION_WITH_COLUMN_KEY with a non-empty key, storing at most one keyMetadata
// for readers' KeyRetriever; the writer does not call its own retriever for it.
func ColumnKey(key []byte, keyMetadata ...[]byte) ColumnEncryptionOption {
	spec := columnEncryptionSpec{kind: columnKindLiteralKey}
	// An empty key would read as the footer-key or retriever entry, so it is refused here.
	if len(key) == 0 {
		spec.err = errors.New("ColumnKey: key must not be empty; use ColumnFooterKey or omit options for footer-key encryption")
		return spec
	}
	if len(keyMetadata) > 1 {
		spec.err = fmt.Errorf("ColumnKey: at most one keyMetadata argument accepted, got %d", len(keyMetadata))
		return spec
	}
	spec.key = append([]byte(nil), key...)
	if len(keyMetadata) == 1 {
		spec.keyMetadata = append([]byte(nil), keyMetadata[0]...)
	}
	return spec
}

// ColumnKeyByMetadata selects ENCRYPTION_WITH_COLUMN_KEY with a key the required KeyRetriever resolves
// from non-empty keyMetadata; an empty result is an error, never a footer-key fallback.
func ColumnKeyByMetadata(keyMetadata []byte) ColumnEncryptionOption {
	spec := columnEncryptionSpec{kind: columnKindByMetadata}
	if len(keyMetadata) == 0 {
		spec.err = errors.New("ColumnKeyByMetadata: keyMetadata must be non-empty")
		return spec
	}
	spec.keyMetadata = append([]byte(nil), keyMetadata...)
	return spec
}

// WithColumnEncrypted encrypts the column at path with at most one option, the footer key by
// default. The last call for a path wins.
func WithColumnEncrypted(path columnpath.Path, opts ...ColumnEncryptionOption) WriterOption {
	path = slices.Clone(path)
	return writerOptionFunc(func(pw *ParquetWriter) {
		if len(path) == 0 {
			pw.recordOptionError(errors.New("WithColumnEncrypted: path must be non-empty"))
			return
		}
		config := pw.ensureEncryptionConfig()
		var spec columnEncryptionSpec
		switch len(opts) {
		case 0:
			spec = columnEncryptionSpec{kind: columnKindFooterKey}
		case 1:
			// Falling back to the footer key would encrypt with a key the caller never chose.
			if opts[0] == nil {
				pw.recordOptionError(fmt.Errorf("WithColumnEncrypted %s: option must not be nil", path))
				return
			}
			spec = opts[0].columnEncryption()
		default:
			pw.recordOptionError(fmt.Errorf("WithColumnEncrypted %s: at most one sub-option allowed, got %d", path, len(opts)))
			return
		}
		if spec.err != nil {
			pw.recordOptionError(fmt.Errorf("WithColumnEncrypted %s: %w", path, spec.err))
			return
		}

		entry := EncryptionColumnKey{Path: slices.Clone(path)}
		switch spec.kind {
		case columnKindFooterKey:
			// zero entry - footer-key sentinel
		case columnKindLiteralKey:
			entry.Key = spec.key
			entry.KeyMetadata = spec.keyMetadata
		case columnKindByMetadata:
			entry.KeyMetadata = spec.keyMetadata
			// Key intentionally nil - signals retrieve via KeyRetriever.
		}
		pw.setColumnKey(config, entry)
	})
}

// setColumnKey records entry in config, replacing an earlier entry for the same path.
func (pw *ParquetWriter) setColumnKey(config *EncryptionConfig, entry EncryptionColumnKey) {
	if pw.columnKeyIndex == nil {
		pw.columnKeyIndex = make(map[string]int, len(config.ColumnKeys))
		for i, prev := range config.ColumnKeys {
			pw.columnKeyIndex[columnpath.Key(prev.Path)] = i
		}
	}
	id := columnpath.Key(entry.Path)
	if i, ok := pw.columnKeyIndex[id]; ok {
		config.ColumnKeys[i] = entry
		return
	}
	pw.columnKeyIndex[id] = len(config.ColumnKeys)
	config.ColumnKeys = append(config.ColumnKeys, entry)
}
