package reader

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/writer"
)

func TestResolveColumnKeyMatchesPathForms(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	tests := []struct {
		name           string
		configuredPath string
		cryptoPath     []string
	}{
		{
			name:           "leaf path",
			configuredPath: "name",
			cryptoPath:     []string{"name"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pr := &ParquetReader{}
			applyReaderOptionsForTest(t, pr, WithColumnKey(tt.configuredPath, key))

			got, err := pr.resolveColumnKey(columnKeyChunk(tt.cryptoPath))
			require.NoError(t, err)
			require.Equal(t, key, got)
		})
	}
}

func TestResolveColumnKeyDoesNotStripRootNames(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")

	t.Run("configured root prefix does not match leaf path", func(t *testing.T) {
		t.Parallel()

		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithColumnKey(common.PathToStr([]string{common.ParGoRootExName, "name"}), key))

		_, err := pr.resolveColumnKey(columnKeyChunk([]string{"name"}))
		require.ErrorIs(t, err, ErrColumnKeyRequired)
	})

	t.Run("metadata root prefix does not match leaf path", func(t *testing.T) {
		t.Parallel()

		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithColumnKey("name", key))

		_, err := pr.resolveColumnKey(columnKeyChunk([]string{common.ParGoRootExName, "name"}))
		require.ErrorIs(t, err, ErrColumnKeyRequired)
		require.ErrorContains(t, err, "for column "+common.ParGoRootExName+".name")
	})
}

func TestResolveColumnKeyRejectsGoFieldName(t *testing.T) {
	t.Parallel()

	pr := &ParquetReader{}
	applyReaderOptionsForTest(t, pr, WithColumnKey("Name", []byte("0123456789abcdef")))

	_, err := pr.resolveColumnKey(columnKeyChunk([]string{"name"}))
	require.ErrorIs(t, err, ErrColumnKeyRequired)
	require.ErrorContains(t, err, "for column name")
}

func TestNewParquetReaderRejectsUnknownColumnKeyPath(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	data := writeColumnKeyTestFile(t, footerKey, nameKey)

	tests := []struct {
		name string
		path string
	}{
		{name: "invalid leaf", path: "invalid_name"},
		{name: "bare root", path: common.ParGoRootExName},
		{name: "root-prefixed leaf", path: common.PathToStr([]string{common.ParGoRootExName, "name"})},
		{name: "go field name", path: "Name"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewParquetReader(
				context.Background(), bytes.NewReader(data), int64(len(data)),
				new(columnKeyTestRecord),
				WithFooterKey(footerKey),
				WithColumnKey(tt.path, nameKey),
			)
			require.Error(t, err)
			require.ErrorContains(t, err, "WithColumnKey")
			// Errors display path components joined by "." for readability.
			require.ErrorContains(t, err, strings.ReplaceAll(tt.path, common.ParGoPathDelimiter, "."))
		})
	}
}

func TestNewParquetColumnReaderRejectsUnknownColumnKeyPath(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	data := writeColumnKeyTestFile(t, footerKey, nameKey)

	_, err := NewParquetColumnReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		WithFooterKey(footerKey),
		WithColumnKey("invalid_name", nameKey),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "WithColumnKey")
	require.ErrorContains(t, err, "invalid_name")
}

func TestNewParquetReaderColumnKeyCaseInsensitiveCombinations(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	data := writeColumnKeyTestFile(t, footerKey, nameKey)

	tests := []struct {
		name    string
		path    string
		opts    []ReaderOption
		wantErr bool
	}{
		{
			name: "exact path default case-sensitive",
			path: "name",
		},
		{
			name:    "case mismatch default case-sensitive",
			path:    "NAME",
			wantErr: true,
		},
		{
			name:    "case mismatch explicitly case-sensitive",
			path:    "NAME",
			opts:    []ReaderOption{WithCaseInsensitive(false)},
			wantErr: true,
		},
		{
			name: "case mismatch case-insensitive",
			path: "NAME",
			opts: []ReaderOption{WithCaseInsensitive(true)},
		},
		{
			name:    "case mismatch last false wins",
			path:    "NAME",
			opts:    []ReaderOption{WithCaseInsensitive(true), WithCaseInsensitive(false)},
			wantErr: true,
		},
		{
			name: "case mismatch last true wins",
			path: "NAME",
			opts: []ReaderOption{WithCaseInsensitive(false), WithCaseInsensitive(true)},
		},
		{
			name:    "nonmatching path rejected",
			path:    "invalid_name",
			opts:    []ReaderOption{WithCaseInsensitive(true)},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := []ReaderOption{
				WithFooterKey(footerKey),
				WithColumnKey(tt.path, nameKey),
			}
			opts = append(opts, tt.opts...)
			pr, err := NewParquetReader(
				context.Background(), bytes.NewReader(data), int64(len(data)),
				new(columnKeyTestRecord),
				opts...,
			)
			if tt.wantErr {
				require.Error(t, err)
				require.ErrorContains(t, err, "WithColumnKey")
				require.ErrorContains(t, err, tt.path)
				return
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			rows := make([]columnKeyTestRecord, 1)
			require.NoError(t, pr.Read(context.Background(), &rows))
			require.Equal(t, []columnKeyTestRecord{{ID: 1, Name: "alpha"}}, rows)
		})
	}
}

func TestNewParquetReaderAcceptsColumnNamedLikeRoot(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	data := writeRootNamedColumnKeyTestFile(t, footerKey, nameKey)

	pr, err := NewParquetReader(
		context.Background(), bytes.NewReader(data), int64(len(data)),
		new(columnKeyRootNamedTestRecord),
		WithFooterKey(footerKey),
		WithColumnKey(common.PathToStr([]string{common.ParGoRootExName, "name"}), nameKey),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

	rows := make([]columnKeyRootNamedTestRecord, 1)
	require.NoError(t, pr.Read(context.Background(), &rows))
	require.Equal(t, []columnKeyRootNamedTestRecord{{ID: 1, Root: columnKeyRootNamedGroup{Name: "alpha"}}}, rows)
}

func TestColumnKeysNameFileColumns(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	goRoot := writeColumnKeyTestFile(t, footerKey, nameKey)
	tests := []struct {
		name      string
		data      []byte
		obj       any
		setSchema string // a JSON reader schema installed after opening, when set
		want      any
	}{
		{"projection without the encrypted column", goRoot, new(columnKeyIDRecord), "", []columnKeyIDRecord{{ID: 1}}},
		{"reader schema with another root", goRoot, nil, columnKeyJSONSchema("other"), []columnKeyTestRecord{{ID: 1, Name: "alpha"}}},
		{"file root other than the reader's", writeJSONColumnKeyTestFile(t, "schema", footerKey, nameKey), new(columnKeyTestRecord), "", []columnKeyTestRecord{{ID: 1, Name: "alpha"}}},
		{"file and reader with an empty root name", writeJSONColumnKeyTestFile(t, "", footerKey, nameKey), nil, columnKeyJSONSchema(""), []columnKeyTestRecord{{ID: 1, Name: "alpha"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			pr, err := NewParquetReader(ctx, bytes.NewReader(tt.data), int64(len(tt.data)), tt.obj,
				WithFooterKey(footerKey), WithColumnKey("name", nameKey))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			if tt.setSchema != "" {
				require.NoError(t, pr.SetSchemaHandlerFromJSON(tt.setSchema))
			}

			rows := reflect.New(reflect.TypeOf(tt.want))
			rows.Elem().Set(reflect.MakeSlice(reflect.TypeOf(tt.want), 1, 1))
			require.NoError(t, pr.Read(ctx, rows.Interface()))
			require.Equal(t, tt.want, rows.Elem().Interface())
		})
	}
}

type columnKeyIDRecord struct {
	ID int32 `parquet:"name=id, type=INT32"`
}

type columnKeyTestRecord struct {
	ID   int32  `parquet:"name=id, type=INT32"`
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

type columnKeyRootNamedTestRecord struct {
	ID   int32                   `parquet:"name=id, type=INT32"`
	Root columnKeyRootNamedGroup `parquet:"name=parquet_go_root"`
}

type columnKeyRootNamedGroup struct {
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func writeColumnKeyTestFile(t *testing.T, footerKey, nameKey []byte) []byte {
	t.Helper()

	var buf bytes.Buffer
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(
		context.Background(), &buf,
		new(columnKeyTestRecord),
		writer.WithFooterKey(footerKey),
		writer.WithColumnEncrypted("name", writer.ColumnKey(nameKey)),
		writer.WithAADFileUnique([]byte("column-key-test")),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), columnKeyTestRecord{ID: 1, Name: "alpha"}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

// columnKeyJSONSchema is columnKeyTestRecord's schema with the given root name.
func columnKeyJSONSchema(root string) string {
	return `{"Tag":"name=` + root + `","Fields":[{"Tag":"name=id, inname=ID, type=INT32"},` +
		`{"Tag":"name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`
}

func writeJSONColumnKeyTestFile(t *testing.T, root string, footerKey, nameKey []byte) []byte {
	t.Helper()

	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewJSONWriter(ctx, columnKeyJSONSchema(root), &buf,
		writer.WithFooterKey(footerKey),
		writer.WithColumnEncrypted("name", writer.ColumnKey(nameKey)),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, `{"ID":1,"Name":"alpha"}`))
	require.NoError(t, pw.WriteStop(ctx))
	return buf.Bytes()
}

func writeRootNamedColumnKeyTestFile(t *testing.T, footerKey, nameKey []byte) []byte {
	t.Helper()

	var buf bytes.Buffer
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(
		context.Background(), &buf,
		new(columnKeyRootNamedTestRecord),
		writer.WithFooterKey(footerKey),
		writer.WithColumnEncrypted(common.PathToStr([]string{common.ParGoRootExName, "name"}), writer.ColumnKey(nameKey)),
		writer.WithAADFileUnique([]byte("root-named-column-key-test")),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), columnKeyRootNamedTestRecord{ID: 1, Root: columnKeyRootNamedGroup{Name: "alpha"}}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

func columnKeyChunk(path []string) *format.ColumnChunk {
	return &format.ColumnChunk{
		CryptoMetadata: &format.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{
				PathInSchema: path,
			},
		},
	}
}

type dotAmbiguityGroup struct {
	B int32 `parquet:"name=b, type=INT32"`
}

// dotAmbiguityRecord has both a column literally named "a.b" and a distinct
// nested path a -> b.
type dotAmbiguityRecord struct {
	Dotted int32             `parquet:"name=a.b, type=INT32"`
	Group  dotAmbiguityGroup `parquet:"name=a"`
}

// TestColumnEncryptionDistinguishesDottedNameFromNestedPath checks that column encryption keys
// never confuse the literal "a.b" column with the nested path a -> b.
func TestColumnEncryptionDistinguishesDottedNameFromNestedPath(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	colKey := []byte("abcdef0123456789")

	literalRootless := common.PathToStr([]string{"a.b"})
	nestedRootless := common.PathToStr([]string{"a", "b"})
	literalFull := common.PathToStr([]string{common.ParGoRootExName, "a.b"})
	nestedFull := common.PathToStr([]string{common.ParGoRootExName, "a", "b"})

	const literalV0, literalV1 = int32(100), int32(101)
	const nestedV0, nestedV1 = int32(200), int32(201)

	// Encrypts exactly the column named by encRootless; a plaintext footer lets a
	// keyless reader still open the file and touch the other, plaintext column.
	writeFile := func(t *testing.T, encRootless string) []byte {
		t.Helper()
		var buf bytes.Buffer
		//nolint:staticcheck
		pw, err := writer.NewParquetWriter(
			context.Background(), &buf,
			new(dotAmbiguityRecord),
			writer.WithNP(1),
			writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
			writer.WithPlaintextFooter(true),
			writer.WithFooterKey(footerKey),
			writer.WithColumnEncrypted(encRootless, writer.ColumnKey(colKey)),
			writer.WithAADFileUnique([]byte("dot-ambiguity")),
		)
		require.NoError(t, err)
		//nolint:staticcheck
		require.NoError(t, pw.Write(context.Background(), dotAmbiguityRecord{Dotted: literalV0, Group: dotAmbiguityGroup{B: nestedV0}}))
		//nolint:staticcheck
		require.NoError(t, pw.Write(context.Background(), dotAmbiguityRecord{Dotted: literalV1, Group: dotAmbiguityGroup{B: nestedV1}}))
		//nolint:staticcheck
		require.NoError(t, pw.WriteStop(context.Background()))
		return buf.Bytes()
	}

	probe := func(t *testing.T, data []byte, fullPath string) error {
		t.Helper()
		pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(dotAmbiguityRecord), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		_, _, _, e := pr.ReadColumnByPath(context.Background(), fullPath, pr.GetNumRows())
		return e
	}

	readWithKey := func(t *testing.T, data []byte, keyRootless, fullPath string) []any {
		t.Helper()
		pr, err := NewParquetReader(
			context.Background(), bytes.NewReader(data), int64(len(data)),
			new(dotAmbiguityRecord),
			WithNP(1),
			WithFooterKey(footerKey),
			WithColumnKey(keyRootless, colKey),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		values, _, _, e := pr.ReadColumnByPath(context.Background(), fullPath, pr.GetNumRows())
		require.NoError(t, e)
		return values
	}

	t.Run("encrypt literal a.b only", func(t *testing.T) {
		t.Parallel()
		data := writeFile(t, literalRootless)

		require.NoError(t, probe(t, data, nestedFull))
		require.ErrorContains(t, probe(t, data, literalFull), `decryption key required for column "a.b"`)
		require.Equal(t, []any{literalV0, literalV1}, readWithKey(t, data, literalRootless, literalFull))
	})

	t.Run("encrypt nested a -> b only", func(t *testing.T) {
		t.Parallel()
		data := writeFile(t, nestedRootless)

		require.NoError(t, probe(t, data, literalFull))
		require.ErrorContains(t, probe(t, data, nestedFull), "decryption key required for column a.b")
		require.Equal(t, []any{nestedV0, nestedV1}, readWithKey(t, data, nestedRootless, nestedFull))
	})
}

func TestDuplicateKeyWithRootNamedGroup(t *testing.T) {
	type group struct {
		Foo int32 `parquet:"name=Foo,type=INT32"`
	}
	type record struct {
		First  int32 `parquet:"name=first,type=INT32"`
		Second int32 `parquet:"name=second,type=INT32"`
		Nested group `parquet:"name=Root"`
	}
	ctx := t.Context()
	footerKey := []byte("0123456789abcdef")
	nestedKey := []byte("abcdef0123456789")
	otherKey := []byte("fedcba9876543210")
	path := common.PathToStr([]string{"Root", "Foo"})
	var buf bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &buf, new(record),
		writer.WithFooterKey(footerKey),
		writer.WithColumnEncrypted("first", writer.ColumnKey(otherKey)),
		writer.WithColumnEncrypted("second", writer.ColumnKey(otherKey)),
		writer.WithColumnEncrypted(path, writer.ColumnKey(nestedKey)))
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, record{1, 2, group{3}}))
	require.NoError(t, w.WriteStop(ctx))

	for _, tc := range []struct {
		name, group string
		fold        bool
	}{
		{"exact", "Root", false},
		{"folded", "root", true},
		{"case sensitive", "root", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := rewriteEncryptedFooter(t, buf.Bytes(), footerKey, func(f *format.FileMetaData) {
				f.Schema[0].Name = "Root"
				f.Schema[1].Name = "Foo"
				f.Schema[2].Name = "Foo"
				f.Schema[3].Name = tc.group
				for i, parts := range [][]string{{"Foo"}, {"Foo"}, {tc.group, "Foo"}} {
					// The encrypted footer holds no metadata for these column-key chunks.
					chunk := f.RowGroups[0].Columns[i]
					require.Nil(t, chunk.MetaData)
					chunk.CryptoMetadata.ENCRYPTION_WITH_COLUMN_KEY.PathInSchema = parts
				}
			})
			cr, err := NewParquetColumnReader(ctx, bytes.NewReader(data), int64(len(data)), WithFooterKey(footerKey), WithCaseInsensitive(tc.fold), WithColumnKey(path, nestedKey))
			if !tc.fold && tc.group != "Root" {
				require.ErrorIs(t, err, perr.ErrSchemaMismatch)
				require.ErrorContains(t, err, "WithColumnKey: ambiguous column path Root.Foo")
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, cr.ReadStop(ctx)) })
			for i := range int64(2) {
				_, _, _, err := cr.ReadColumnByIndex(ctx, i, 1)
				require.ErrorIs(t, err, ErrColumnKeyRequired)
			}
			values, _, _, err := cr.ReadColumnByIndex(ctx, 2, 1)
			require.NoError(t, err)
			require.Equal(t, []any{int32(3)}, values)
		})
	}
}
