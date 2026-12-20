package reader

import (
	"fmt"
	"sync"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/perr"
)

// ErrColumnKeyRequired reports encrypted data, either a column or the file
// footer, with no configured or retrievable key. Match with errors.Is.
var ErrColumnKeyRequired = perr.ErrMissingKey

func (pr *ParquetReader) resolveFooterKeyFromMetadata(keyMetadata []byte) ([]byte, error) {
	if len(pr.footerKey) > 0 {
		pr.resolvedFooterKey = append(pr.resolvedFooterKey[:0], pr.footerKey...)
		return pr.footerKey, nil
	}
	if pr.keyRetriever != nil {
		key, err := pr.retrieveKeyFromMetadata(keyMetadata)
		if err != nil {
			return nil, fmt.Errorf("retrieve footer key: %w", err)
		}
		if len(key) > 0 {
			pr.resolvedFooterKey = append(pr.resolvedFooterKey[:0], key...)
			return key, nil
		}
	}
	return nil, fmt.Errorf("%w for footer", ErrColumnKeyRequired)
}

// resolveOptionalFooterKeyFromMetadata returns the configured or retrieved footer key, or nil
// without error when there is none.
func (pr *ParquetReader) resolveOptionalFooterKeyFromMetadata(keyMetadata []byte) ([]byte, error) {
	if len(pr.resolvedFooterKey) > 0 {
		return pr.resolvedFooterKey, nil
	}
	if len(pr.footerKey) > 0 {
		pr.resolvedFooterKey = append(pr.resolvedFooterKey[:0], pr.footerKey...)
		return pr.footerKey, nil
	}
	if pr.keyRetriever == nil {
		return nil, nil
	}
	key, err := pr.retrieveKeyFromMetadata(keyMetadata)
	if err != nil {
		return nil, fmt.Errorf("retrieve footer key: %w", err)
	}
	if len(key) == 0 {
		return nil, nil
	}
	pr.resolvedFooterKey = append(pr.resolvedFooterKey[:0], key...)
	return key, nil
}

func (pr *ParquetReader) resolveFooterKey() ([]byte, error) {
	if len(pr.resolvedFooterKey) > 0 {
		return pr.resolvedFooterKey, nil
	}
	return pr.resolveFooterKeyFromMetadata(nil)
}

type keyCacheEntry struct {
	once sync.Once
	key  []byte
	err  error
}

func (pr *ParquetReader) retrieveKeyFromMetadata(keyMetadata []byte) ([]byte, error) {
	if pr.keyRetriever == nil {
		return nil, nil
	}
	// key_metadata is an opaque byte sequence. The string conversion is only
	// for stable map lookup and is not intended to produce printable text.
	cacheKey := string(keyMetadata)

	entryAny, _ := pr.keyCache.LoadOrStore(cacheKey, new(keyCacheEntry))
	entry := entryAny.(*keyCacheEntry)

	// Share each lookup across columns, but let a later operation retry
	// with a fresh context after cancellation.
	entry.once.Do(func() {
		ctx := pr.context()
		key, err := pr.keyRetriever(ctx, keyMetadata)
		if err != nil {
			entry.err = err
			if ctx.Err() != nil {
				pr.keyCache.Delete(cacheKey)
			}
			return
		}
		entry.key = append([]byte(nil), key...)
	})
	if entry.err != nil {
		return nil, fmt.Errorf("retrieve key: %w", entry.err)
	}
	return append([]byte(nil), entry.key...), nil
}

func (pr *ParquetReader) resolveColumnKey(chunk *format.ColumnChunk) ([]byte, error) {
	cryptoMeta := chunk.GetCryptoMetadata()
	if cryptoMeta == nil {
		return nil, perr.Errorf(perr.ErrInvalidFile, "column crypto metadata is required")
	}
	if cryptoMeta.IsSetENCRYPTION_WITH_FOOTER_KEY() {
		return pr.resolveFooterKey()
	}
	columnKeyMeta := cryptoMeta.GetENCRYPTION_WITH_COLUMN_KEY()
	if columnKeyMeta == nil {
		return nil, perr.Errorf(perr.ErrUnsupported, "unsupported column crypto metadata")
	}
	pathInSchema := columnKeyMeta.GetPathInSchema()
	if key, ok := pr.lookupColumnKey(pathInSchema); ok {
		return key, nil
	}
	displayPath := columnpath.Format(pathInSchema)
	if pr.keyRetriever != nil {
		key, err := pr.retrieveKeyFromMetadata(columnKeyMeta.GetKeyMetadata())
		if err != nil {
			return nil, fmt.Errorf("retrieve column key for %s: %w", displayPath, err)
		}
		if len(key) > 0 {
			return key, nil
		}
	}
	return nil, fmt.Errorf("%w for column %s", ErrColumnKeyRequired, displayPath)
}

// hiddenChunkError reports why a hidden chunk has no key: the retriever error open deferred, or ErrColumnKeyRequired.
func (pr *ParquetReader) hiddenChunkError(chunk *format.ColumnChunk) error {
	path := columnpath.Format(hiddenChunkPath(chunk))
	if pr == nil {
		return fmt.Errorf("%w for column %s", ErrColumnKeyRequired, path)
	}
	if _, err := pr.resolveColumnKey(chunk); err != nil {
		return err
	}
	// Open decrypts the metadata of every chunk with a key, so a key found now means that step was skipped.
	return perr.Errorf(perr.ErrDecryption, "column %s metadata was not decrypted", path)
}

func (pr *ParquetReader) resolveOptionalColumnKey(chunk *format.ColumnChunk) ([]byte, error) {
	cryptoMeta := chunk.GetCryptoMetadata()
	if cryptoMeta == nil {
		return nil, perr.Errorf(perr.ErrInvalidFile, "column crypto metadata is required")
	}
	if cryptoMeta.IsSetENCRYPTION_WITH_FOOTER_KEY() {
		return pr.resolveOptionalFooterKeyFromMetadata(nil)
	}
	columnKeyMeta := cryptoMeta.GetENCRYPTION_WITH_COLUMN_KEY()
	if columnKeyMeta == nil {
		return nil, perr.Errorf(perr.ErrUnsupported, "unsupported column crypto metadata")
	}
	if key, ok := pr.lookupColumnKey(columnKeyMeta.GetPathInSchema()); ok {
		return key, nil
	}
	if pr.keyRetriever == nil {
		return nil, nil
	}
	key, err := pr.retrieveKeyFromMetadata(columnKeyMeta.GetKeyMetadata())
	if err != nil {
		// A retriever can have its own deadline. Defer its error until
		// the column is read unless the operation itself was canceled.
		return nil, pr.context().Err()
	}
	return key, nil
}
