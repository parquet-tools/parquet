//go:build example

package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

const (
	footerKeyID = "footer-key"
	nameKeyID   = "name-key"
	scoreKeyID  = "score-key"
)

var (
	footerKey = []byte("0123456789012345")
	nameKey   = []byte("1234567890123450")
	scoreKey  = []byte("1234567890123451")
)

type student struct {
	ID     int32   `parquet:"name=id, type=INT32"`
	Name   string  `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, bloomfilter=true"`
	Score  float32 `parquet:"name=score, type=FLOAT"`
	Active bool    `parquet:"name=active, type=BOOLEAN"`
}

type encryptedFile struct {
	name        string
	writerOpts  []parquet.WriterOption
	readerOpts  []parquet.ReaderOption
	wantRows    []student
	checkBloom  bool
	checkIndex  bool
	description string
}

func main() {
	dir := filepath.Join(os.TempDir(), "parquet-go-encrypt-write")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatal("create output directory: ", err)
	}

	rows := []student{
		{ID: 1, Name: "alice", Score: 98.5, Active: true},
		{ID: 2, Name: "bob", Score: 87.25, Active: false},
		{ID: 3, Name: "carol", Score: 91.75, Active: true},
	}

	examples := []encryptedFile{
		{
			name: "encrypted_footer.parquet",
			writerOpts: []parquet.WriterOption{
				parquet.WithFooterKey(footerKey, []byte(footerKeyID)),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"id"}, parquet.ColumnFooterKey()),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnFooterKey()),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"score"}, parquet.ColumnFooterKey()),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"active"}, parquet.ColumnFooterKey()),
				parquet.WithAADPrefix([]byte("encrypt-write")),
				parquet.WithAADFileUnique([]byte("encrypted01")),
			},
			readerOpts: []parquet.ReaderOption{
				parquet.WithFooterKey(footerKey),
			},
			wantRows:    rows,
			checkBloom:  true,
			checkIndex:  true,
			description: "AES-GCM encrypted footer, footer key for all columns",
		},
		{
			name: "encrypted_footer_column_keys.parquet",
			writerOpts: []parquet.WriterOption{
				parquet.WithFooterKey(footerKey, []byte(footerKeyID)),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKey(nameKey, []byte(nameKeyID))),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"score"}, parquet.ColumnKey(scoreKey, []byte(scoreKeyID))),
				parquet.WithAADPrefix([]byte("encrypt-write")),
				parquet.WithAADFileUnique([]byte("columnkeys1")),
			},
			readerOpts: []parquet.ReaderOption{
				parquet.WithFooterKey(footerKey),
				parquet.WithColumnKey(parquet.ColumnPath{"name"}, nameKey),
				parquet.WithColumnKey(parquet.ColumnPath{"score"}, scoreKey),
			},
			wantRows:    rows,
			checkBloom:  true,
			checkIndex:  true,
			description: "AES-GCM encrypted footer with column-specific keys",
		},
		{
			name: "plaintext_footer_column_keys.parquet",
			writerOpts: []parquet.WriterOption{
				parquet.WithFooterKey(footerKey, []byte(footerKeyID)),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKey(nameKey, []byte(nameKeyID))),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"score"}, parquet.ColumnKey(scoreKey, []byte(scoreKeyID))),
				parquet.WithAADPrefix([]byte("encrypt-write")),
				parquet.WithAADFileUnique([]byte("plaintext1")),
				parquet.WithPlaintextFooter(true),
			},
			readerOpts: []parquet.ReaderOption{
				parquet.WithFooterKey(footerKey),
				parquet.WithColumnKey(parquet.ColumnPath{"name"}, nameKey),
				parquet.WithColumnKey(parquet.ColumnPath{"score"}, scoreKey),
			},
			wantRows:    rows,
			checkBloom:  true,
			checkIndex:  true,
			description: "plaintext footer signature with encrypted columns",
		},
		{
			name: "gcm_ctr_external_aad.parquet",
			writerOpts: []parquet.WriterOption{
				parquet.WithEncryptionAlgorithm(parquet.EncryptionAESGCMCTRV1),
				parquet.WithFooterKey(footerKey, []byte(footerKeyID)),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKey(nameKey, []byte(nameKeyID))),
				parquet.WithAADPrefix([]byte("external-prefix")),
				parquet.WithAADFileUnique([]byte("gcmctrfile1")),
				parquet.WithSupplyAADPrefix(true),
			},
			readerOpts: []parquet.ReaderOption{
				parquet.WithFooterKey(footerKey),
				parquet.WithColumnKey(parquet.ColumnPath{"name"}, nameKey),
				parquet.WithAADPrefix([]byte("external-prefix")),
			},
			wantRows:    rows,
			checkBloom:  true,
			checkIndex:  true,
			description: "AES-GCM-CTR pages with externally supplied AAD prefix",
		},
		{
			name: "key_retriever.parquet",
			writerOpts: []parquet.WriterOption{
				parquet.WithFooterKeyMetadata([]byte(footerKeyID)),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKeyByMetadata([]byte(nameKeyID))),
				parquet.WithKeyRetriever(keyRetriever),
				parquet.WithAADPrefix([]byte("encrypt-write")),
				parquet.WithAADFileUnique([]byte("retriever01")),
			},
			readerOpts: []parquet.ReaderOption{
				parquet.WithKeyRetriever(keyRetriever),
			},
			wantRows:    rows,
			checkBloom:  true,
			checkIndex:  true,
			description: "keys resolved from key metadata while writing and reading",
		},
		{
			// Mixed columns: name encrypted with its own key, score
			// encrypted with the footer key, every other column written as
			// plaintext (the default for unlisted columns).
			name: "mixed_columns.parquet",
			writerOpts: []parquet.WriterOption{
				parquet.WithFooterKey(footerKey, []byte(footerKeyID)),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKey(nameKey, []byte(nameKeyID))),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"score"}, parquet.ColumnFooterKey()),
				parquet.WithAADPrefix([]byte("encrypt-write")),
				parquet.WithAADFileUnique([]byte("mixed-cols1")),
			},
			readerOpts: []parquet.ReaderOption{
				parquet.WithFooterKey(footerKey),
				parquet.WithColumnKey(parquet.ColumnPath{"name"}, nameKey),
			},
			wantRows:    rows,
			checkBloom:  true,
			checkIndex:  true,
			description: "mixed: name=column key, score=footer key, others plaintext",
		},
		{
			// All columns plaintext with an encrypted footer. The footer
			// key is still required to open the file because schema and
			// row-group metadata live inside the encrypted footer.
			name: "encrypted_footer_all_plaintext_columns.parquet",
			writerOpts: []parquet.WriterOption{
				parquet.WithFooterKey(footerKey, []byte(footerKeyID)),
				parquet.WithAADPrefix([]byte("encrypt-write")),
				parquet.WithAADFileUnique([]byte("only-footer1")),
			},
			readerOpts: []parquet.ReaderOption{
				parquet.WithFooterKey(footerKey),
			},
			wantRows:    rows,
			checkBloom:  true,
			checkIndex:  true,
			description: "encrypted footer hides schema, every column body is plaintext",
		},
	}

	for _, example := range examples {
		path := filepath.Join(dir, example.name)
		if err := writeEncrypted(path, example.wantRows, example.writerOpts); err != nil {
			log.Fatalf("%s: write encrypted parquet: %v", example.name, err)
		}
		if err := readBack(path, example); err != nil {
			log.Fatalf("%s: read back encrypted parquet: %v", example.name, err)
		}
		log.Printf("%s ok: %s", path, example.description)
	}
}

func keyRetriever(_ context.Context, keyMetadata []byte) ([]byte, error) {
	keys := map[string][]byte{
		footerKeyID: footerKey,
		nameKeyID:   nameKey,
		scoreKeyID:  scoreKey,
	}
	key, ok := keys[string(keyMetadata)]
	if !ok {
		return nil, fmt.Errorf("unknown key metadata %q", keyMetadata)
	}
	return key, nil
}

func writeEncrypted(path string, rows []student, opts []parquet.WriterOption) error {
	writerOpts := append([]parquet.WriterOption{
		parquet.WithNP(1),
		parquet.WithRowGroupSize(128),
		parquet.WithPageSize(32),
		parquet.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
	}, opts...)
	pw, err := parquet.CreateFile[student](context.Background(), path, writerOpts...)
	if err != nil {
		return fmt.Errorf("create parquet writer: %w", err)
	}

	for _, row := range rows {
		if err := pw.Write(context.Background(), row); err != nil {
			return fmt.Errorf("write row: %w", err)
		}
	}
	if err := pw.Close(); err != nil {
		return fmt.Errorf("close writer: %w", err)
	}
	return nil
}

func readBack(path string, example encryptedFile) error {
	pr, err := parquet.OpenFile[student](context.Background(), path, example.readerOpts...)
	if err != nil {
		return fmt.Errorf("create parquet reader: %w", err)
	}
	defer func() {
		if err := pr.CloseContext(context.Background()); err != nil {
			log.Printf("close parquet reader: %v", err)
		}
	}()

	got := make([]student, len(example.wantRows))
	if _, err := pr.Read(context.Background(), got); err != nil {
		return fmt.Errorf("read rows: %w", err)
	}
	if !reflect.DeepEqual(example.wantRows, got) {
		return fmt.Errorf("rows mismatch: got %+v want %+v", got, example.wantRows)
	}

	if example.checkIndex {
		for rg, rowGroup := range pr.Footer().RowGroups {
			for col := range rowGroup.GetColumns() {
				index, err := pr.ReadColumnIndex(context.Background(), int32(rg), int32(col))
				if err != nil {
					return fmt.Errorf("read column index rg %d col %d: %w", rg, col, err)
				}
				if index == nil {
					return fmt.Errorf("missing column index for rg %d col %d", rg, col)
				}
			}
		}
	}

	if example.checkBloom {
		name, err := pr.Schema().Lookup(parquet.ColumnPath{"name"})
		if err != nil {
			return fmt.Errorf("look up name: %w", err)
		}
		found, err := pr.BloomFilterCheck(context.Background(), 0, name, example.wantRows[0].Name)
		if err != nil {
			return fmt.Errorf("check encrypted bloom filter: %w", err)
		}
		if !found {
			return fmt.Errorf("bloom filter did not find %q", example.wantRows[0].Name)
		}
	}

	return nil
}
