package reader

import (
	"bytes"
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/writer"
)

func TestResolveColumnKey(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	fileSchema, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: common.ParGoRootExName, NumChildren: common.ToPtr(int32(3))},
		{Name: "name", Type: common.ToPtr(format.Type_BYTE_ARRAY)},
		{Name: "a\x01b", Type: common.ToPtr(format.Type_INT32)},
		{Name: "a", NumChildren: common.ToPtr(int32(1))},
		{Name: "b", Type: common.ToPtr(format.Type_INT32)},
	})
	require.NoError(t, err)
	tests := []struct {
		name       string
		configured columnpath.Path
		cryptoPath []string
		resolveErr string // from resolving the configured path against the file schema
		found      bool
	}{
		{name: "leaf path", configured: columnpath.Path{"name"}, cryptoPath: []string{"name"}, found: true},
		{name: "delimiter in a name", configured: columnpath.Path{"a\x01b"}, cryptoPath: []string{"a\x01b"}, found: true},
		{name: "nested path beside a delimiter name", configured: columnpath.Path{"a", "b"}, cryptoPath: []string{"a", "b"}, found: true},
		{name: "delimiter name does not match the nested path", configured: columnpath.Path{"a\x01b"}, cryptoPath: []string{"a", "b"}},
		{name: "metadata root prefix does not match leaf path", configured: columnpath.Path{"name"}, cryptoPath: []string{common.ParGoRootExName, "name"}},
		{name: "configured root prefix", configured: columnpath.Path{common.ParGoRootExName, "name"}, resolveErr: "WithColumnKey: path parquet_go_root.name does not match any schema column"},
		{name: "go field name", configured: columnpath.Path{"Name"}, resolveErr: "WithColumnKey: path Name does not match any schema column"},
		{name: "group", configured: columnpath.Path{"a"}, resolveErr: "WithColumnKey: path a does not match any schema column"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pr := &ParquetReader{}
			applyReaderOptionsForTest(t, pr, WithColumnKey(tt.configured, key))
			err := pr.resolveColumnKeyPaths(fileSchema)
			if tt.resolveErr != "" {
				require.ErrorIs(t, err, perr.ErrSchemaMismatch)
				require.EqualError(t, err, tt.resolveErr)
				return
			}
			require.NoError(t, err)
			got, err := pr.resolveColumnKey(columnKeyChunk(tt.cryptoPath))
			if !tt.found {
				require.ErrorIs(t, err, ErrColumnKeyRequired)
				require.ErrorContains(t, err, "for column "+columnpath.Format(tt.cryptoPath))
				return
			}
			require.NoError(t, err)
			require.Equal(t, key, got)
		})
	}
}

// Siblings sharing a name leave the paths below them usable, and a key resolved by case still serves the chunk.
func TestColumnKeySharedParent(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(2))},
		{Name: "g", NumChildren: common.ToPtr(int32(1))},
		{Name: "a", Type: common.ToPtr(format.Type_INT64)},
		{Name: "g", NumChildren: common.ToPtr(int32(1))},
		{Name: "b", Type: common.ToPtr(format.Type_INT64)},
	})
	require.NoError(t, err)
	keyA, keyB := []byte("0123456789abcdef"), []byte("abcdef0123456789")
	for _, tc := range []struct {
		name            string
		caseInsensitive bool
		pathA           columnpath.Path
	}{
		{"exact", false, columnpath.Path{"g", "a"}},
		{"case-folded", true, columnpath.Path{"G", "A"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr := &ParquetReader{}
			applyReaderOptionsForTest(t, pr, WithCaseInsensitive(tc.caseInsensitive),
				WithColumnKey(tc.pathA, keyA), WithColumnKey(columnpath.Path{"g", "b"}, keyB))
			require.NoError(t, pr.resolveColumnKeyPaths(sh))
			for path, want := range map[string][]byte{"a": keyA, "b": keyB} {
				got, err := pr.resolveColumnKey(columnKeyChunk([]string{"g", path}))
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
		})
	}
	pr := &ParquetReader{}
	applyReaderOptionsForTest(t, pr, WithColumnKey(columnpath.Path{"g"}, keyA))
	// Both g elements are groups, so g names no column rather than several.
	require.EqualError(t, pr.resolveColumnKeyPaths(sh), "WithColumnKey: path g does not match any schema column")
}

// A leaf sharing its path with a group keeps its key, both when the key is resolved and when it is looked up.
func TestColumnKeyLeafBesideGroup(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(2))},
		{Name: "c", NumChildren: common.ToPtr(int32(1))},
		{Name: "d", Type: common.ToPtr(format.Type_INT32)},
		{Name: "c", Type: common.ToPtr(format.Type_INT32)},
	})
	require.NoError(t, err)
	key := []byte("0123456789abcdef")
	for _, caseInsensitive := range []bool{false, true} {
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithCaseInsensitive(caseInsensitive), WithColumnKey(columnpath.Path{"c"}, key))
		require.NoError(t, pr.resolveColumnKeyPaths(sh))
		got, err := pr.resolveColumnKey(columnKeyChunk([]string{"c"}))
		require.NoError(t, err)
		require.Equal(t, key, got)
		_, err = pr.resolveColumnKey(columnKeyChunk([]string{"c", "d"}))
		require.ErrorIs(t, err, ErrColumnKeyRequired)
	}
}

// A root without columns is no leaf, so an empty path names no column even when case is ignored.
func TestColumnKeyColumnlessRoot(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{{Name: "root"}})
	require.NoError(t, err)
	for _, caseInsensitive := range []bool{false, true} {
		pr := &ParquetReader{}
		applyReaderOptionsForTest(t, pr, WithCaseInsensitive(caseInsensitive), WithColumnKey(nil, []byte("0123456789abcdef")))
		err := pr.resolveColumnKeyPaths(sh)
		require.ErrorIs(t, err, perr.ErrSchemaMismatch)
		require.EqualError(t, err, "WithColumnKey: path  does not match any schema column")
	}
}

func TestResolveColumnKeyPathsRejectsFoldedDuplicates(t *testing.T) {
	pr := &ParquetReader{}
	applyReaderOptionsForTest(t, pr, WithCaseInsensitive(true),
		WithColumnKey(columnpath.Path{"leaf"}, []byte("0123456789abcdef")), WithColumnKey(columnpath.Path{"LEAF"}, []byte("abcdef0123456789")))
	sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(1))},
		{Name: "leaf", Type: common.ToPtr(format.Type_INT64)},
	})
	require.NoError(t, err)
	err = pr.resolveColumnKeyPaths(sh)
	require.ErrorIs(t, err, perr.ErrSchemaMismatch)
	require.EqualError(t, err, "WithColumnKey: multiple configured paths resolve to schema column leaf")
}

func TestWithColumnKeyLastCallWins(t *testing.T) {
	pr := &ParquetReader{}
	path := columnpath.Path{"a", "b"}
	applyReaderOptionsForTest(t, pr, WithColumnKey(path, []byte("first")), WithColumnKey(columnpath.Path{"a\x01b"}, []byte("other")), WithColumnKey(path, []byte("second")))
	// The option copies its path, so a later change by the caller has no effect.
	path[0] = "z"
	require.Equal(t, []columnKeyOption{
		{path: columnpath.Path{"a", "b"}, key: []byte("second")},
		{path: columnpath.Path{"a\x01b"}, key: []byte("other")},
	}, pr.columnKeys)
}

func TestNewParquetReaderRejectsUnknownColumnKeyPath(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")
	data := writeColumnKeyTestFile(t, footerKey, nameKey)

	tests := []struct {
		name string
		path columnpath.Path
	}{
		{name: "invalid leaf", path: columnpath.Path{"invalid_name"}},
		{name: "bare root", path: columnpath.Path{common.ParGoRootExName}},
		{name: "root-prefixed leaf", path: columnpath.Path{common.ParGoRootExName, "name"}},
		{name: "go field name", path: columnpath.Path{"Name"}},
		{name: "empty path", path: columnpath.Path{}},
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
			require.ErrorContains(t, err, "path "+tt.path.String()+" does not match")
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
		WithColumnKey(columnpath.Path{"invalid_name"}, nameKey),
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
		path    columnpath.Path
		opts    []ReaderOption
		wantErr bool
	}{
		{
			name: "exact path default case-sensitive",
			path: columnpath.Path{"name"},
		},
		{
			name:    "case mismatch default case-sensitive",
			path:    columnpath.Path{"NAME"},
			wantErr: true,
		},
		{
			name:    "case mismatch explicitly case-sensitive",
			path:    columnpath.Path{"NAME"},
			opts:    []ReaderOption{WithCaseInsensitive(false)},
			wantErr: true,
		},
		{
			name: "case mismatch case-insensitive",
			path: columnpath.Path{"NAME"},
			opts: []ReaderOption{WithCaseInsensitive(true)},
		},
		{
			name:    "case mismatch last false wins",
			path:    columnpath.Path{"NAME"},
			opts:    []ReaderOption{WithCaseInsensitive(true), WithCaseInsensitive(false)},
			wantErr: true,
		},
		{
			name: "case mismatch last true wins",
			path: columnpath.Path{"NAME"},
			opts: []ReaderOption{WithCaseInsensitive(false), WithCaseInsensitive(true)},
		},
		{
			name:    "nonmatching path rejected",
			path:    columnpath.Path{"invalid_name"},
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
				require.ErrorContains(t, err, tt.path.String())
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
		WithColumnKey(columnpath.Path{common.ParGoRootExName, "name"}, nameKey),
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
				WithFooterKey(footerKey), WithColumnKey(columnpath.Path{"name"}, nameKey))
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
		writer.WithColumnEncrypted(columnpath.Path{"name"}, writer.ColumnKey(nameKey)),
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
		writer.WithColumnEncrypted(columnpath.Path{"name"}, writer.ColumnKey(nameKey)),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, `{"id":1,"name":"alpha"}`))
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
		writer.WithColumnEncrypted(columnpath.Path{common.ParGoRootExName, "name"}, writer.ColumnKey(nameKey)),
		writer.WithAADFileUnique([]byte("root-named-column-key-test")),
	)
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(context.Background(), columnKeyRootNamedTestRecord{ID: 1, Root: columnKeyRootNamedGroup{Name: "alpha"}}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop(context.Background()))
	return buf.Bytes()
}

// resolveTestColumnKeys resolves pr's configured keys, as ReadFooter does, against a file schema whose root holds the named leaves.
func resolveTestColumnKeys(t *testing.T, pr *ParquetReader, leaves ...string) {
	t.Helper()
	elements := []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(len(leaves)))}}
	for _, name := range leaves {
		elements = append(elements, &format.SchemaElement{Name: name, Type: common.ToPtr(format.Type_INT64)})
	}
	sh, err := schema.NewSchemaHandlerFromSchemaList(elements)
	require.NoError(t, err)
	require.NoError(t, pr.resolveColumnKeyPaths(sh))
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

	literal := columnpath.Path{"a.b"}
	nested := columnpath.Path{"a", "b"}

	const literalV0, literalV1 = int32(100), int32(101)
	const nestedV0, nestedV1 = int32(200), int32(201)

	// Encrypts exactly the column at encrypted; a plaintext footer lets a
	// keyless reader still open the file and touch the other, plaintext column.
	writeFile := func(t *testing.T, encrypted columnpath.Path) []byte {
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
			writer.WithColumnEncrypted(encrypted, writer.ColumnKey(colKey)),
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

	probe := func(t *testing.T, data []byte, path columnpath.Path) error {
		t.Helper()
		pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(dotAmbiguityRecord), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		_, _, _, e := pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, path), pr.GetNumRows())
		return e
	}

	readWithKey := func(t *testing.T, data []byte, path columnpath.Path) []any {
		t.Helper()
		pr, err := NewParquetReader(
			context.Background(), bytes.NewReader(data), int64(len(data)),
			new(dotAmbiguityRecord),
			WithNP(1),
			WithFooterKey(footerKey),
			WithColumnKey(path, colKey),
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		values, _, _, e := pr.ReadColumn(context.Background(), leafIndex(t, pr.SchemaHandler, path), pr.GetNumRows())
		require.NoError(t, e)
		return values
	}

	t.Run("encrypt literal a.b only", func(t *testing.T) {
		t.Parallel()
		data := writeFile(t, literal)

		require.NoError(t, probe(t, data, nested))
		require.ErrorContains(t, probe(t, data, literal), `decryption key required for column "a.b"`)
		require.Equal(t, []any{literalV0, literalV1}, readWithKey(t, data, literal))
	})

	t.Run("encrypt nested a -> b only", func(t *testing.T) {
		t.Parallel()
		data := writeFile(t, nested)

		require.NoError(t, probe(t, data, literal))
		require.ErrorContains(t, probe(t, data, nested), "decryption key required for column a.b")
		require.Equal(t, []any{nestedV0, nestedV1}, readWithKey(t, data, nested))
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
	path := columnpath.Path{"Root", "Foo"}
	var buf bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &buf, new(record),
		writer.WithFooterKey(footerKey),
		writer.WithColumnEncrypted(columnpath.Path{"first"}, writer.ColumnKey(otherKey)),
		writer.WithColumnEncrypted(columnpath.Path{"second"}, writer.ColumnKey(otherKey)),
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
			// The path walks from the root by components, so the two top-level Foo columns never match it.
			if !tc.fold && tc.group != "Root" {
				require.ErrorIs(t, err, perr.ErrSchemaMismatch)
				require.ErrorContains(t, err, "WithColumnKey: path Root.Foo does not match any schema column")
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, cr.ReadStop(ctx)) })
			for i := range int64(2) {
				_, _, _, err := cr.ReadColumn(ctx, leafAt(cr.SchemaHandler, i), 1)
				require.ErrorIs(t, err, ErrColumnKeyRequired)
			}
			values, _, _, err := cr.ReadColumn(ctx, leafAt(cr.SchemaHandler, 2), 1)
			require.NoError(t, err)
			require.Equal(t, []any{int32(3)}, values)
		})
	}
}
