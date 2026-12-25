package reader

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
	"github.com/parquet-tools/parquet/internal/writer"
)

// leafSchemaHandler builds a handler whose root holds one REQUIRED INT64 leaf per tag.
func leafSchemaHandler(root schema.Tag, leaves ...schema.Tag) *schema.SchemaHandler {
	elements := []*format.SchemaElement{{Name: root.InName, NumChildren: common.ToPtr(int32(len(leaves)))}}
	infos := []*schema.Tag{&root}
	for _, leaf := range leaves {
		elements = append(elements, &format.SchemaElement{Name: leaf.InName, Type: common.ToPtr(format.Type_INT64), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)})
		infos = append(infos, &leaf)
	}
	return schema.Snapshot(&schema.SchemaHandler{SchemaElements: elements, Infos: infos})
}

func testPathSchemaHandler() *schema.SchemaHandler {
	return leafSchemaHandler(schema.Tag{InName: common.ParGoRootInName, ExName: common.ParGoRootExName}, schema.Tag{InName: "ColL1", ExName: "col_l1"})
}

// unnamedRootSchemaHandler mirrors a parquet-mr file whose root element carries no name.
func unnamedRootSchemaHandler() *schema.SchemaHandler {
	return leafSchemaHandler(schema.Tag{}, schema.Tag{InName: "C0", ExName: "c0"})
}

func TestSchemaPathsLookup(t *testing.T) {
	handler := testPathSchemaHandler()
	// A name holding the path delimiter is one component, apart from the nested path it would spell joined.
	delimited, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=a\u0001b, type=INT32"},` +
		`{"Tag":"name=a","Fields":[{"Tag":"name=b, type=INT32"}]}]}`)
	require.NoError(t, err)

	tests := []struct {
		name            string
		handler         *schema.SchemaHandler
		path            []string
		caseInsensitive bool
		want            int32
	}{
		{name: "nil_handler", path: []string{"col_l1"}, want: -1},
		{name: "empty_handler_case_insensitive", handler: &schema.SchemaHandler{}, path: []string{"col_l1"}, caseInsensitive: true, want: -1},
		{name: "empty_handler", handler: &schema.SchemaHandler{}, path: []string{"col_l1"}, want: -1},
		{name: "exact_match_case_sensitive", handler: handler, path: []string{"col_l1"}, want: 1},
		{name: "missing_case_sensitive", handler: handler, path: []string{"COL_L1"}, want: -1},
		{name: "case_insensitive_match", handler: handler, path: []string{"COL_L1"}, caseInsensitive: true, want: 1},
		{name: "case_insensitive_missing", handler: handler, path: []string{"missing"}, caseInsensitive: true, want: -1},
		{name: "case_insensitive_ambiguous", handler: crossedNamesSchemaHandler(), path: []string{"dD"}, caseInsensitive: true, want: -1},
		{name: "delimiter_in_name", handler: delimited, path: []string{"a\x01b"}, want: 1},
		{name: "nested_path", handler: delimited, path: []string{"a", "b"}, want: 3},
		{name: "case_insensitive_delimiter_in_name", handler: delimited, path: []string{"A\x01B"}, caseInsensitive: true, want: 1},
		{name: "case_insensitive_nested_path", handler: delimited, path: []string{"A", "B"}, caseInsensitive: true, want: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := (&schemaPaths{sh: tt.handler}).lookup(tt.path, tt.caseInsensitive)
			require.Equal(t, tt.want >= 0, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

// crossedNamesSchemaHandler has fields A and B named B and C in the file, plus fields named dd and DD.
func crossedNamesSchemaHandler() *schema.SchemaHandler {
	return leafSchemaHandler(schema.Tag{InName: common.ParGoRootInName, ExName: common.ParGoRootExName},
		schema.Tag{InName: "A", ExName: "B"}, schema.Tag{InName: "B", ExName: "C"},
		schema.Tag{InName: "Dd", ExName: "dd"}, schema.Tag{InName: "DD", ExName: "DD"})
}

func TestColumnResolverResolve(t *testing.T) {
	handler := crossedNamesSchemaHandler()
	tests := map[string]struct {
		path            string
		caseInsensitive bool
		want            int32
		match           pathMatch
	}{
		"file-name":         {path: "B", want: 1, match: matchPrimary},
		"go-name":           {path: "A", want: -1, match: matchNone},
		"second-file-name":  {path: "C", want: 2, match: matchPrimary},
		"case-folded":       {path: "c", caseInsensitive: true, want: 2, match: matchLoose},
		"case-folded-tie":   {path: "dD", caseInsensitive: true, want: -1, match: matchNone},
		"case-sensitive":    {path: "c", want: -1, match: matchNone},
		"exact-despite-tie": {path: "dd", caseInsensitive: true, want: 3, match: matchPrimary},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, match := newColumnResolver(handler, nil, tt.caseInsensitive).resolve([]string{tt.path})
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.match, match)
		})
	}
}

// A root without columns is no leaf, so no path, not even an empty one, resolves to it.
func TestColumnResolverColumnlessRoot(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{{Name: "root"}})
	require.NoError(t, err)
	for _, caseInsensitive := range []bool{false, true} {
		_, match := newColumnResolver(sh, nil, caseInsensitive).resolve(nil)
		require.Equal(t, matchNone, match)
		require.Empty(t, (&schemaPaths{sh: sh}).foldedMatches(nil, true))
	}
}

func TestColumnResolverSkipsGroups(t *testing.T) {
	type requested struct {
		X struct {
			Child int32 `parquet:"name=Child, type=INT32"`
		} `parquet:"name=G"`
		Y int32 `parquet:"name=X, type=INT32"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(requested))
	require.NoError(t, err)
	// File leaf X is group X by Go name and leaf Y by tag; only the file name can hold it.
	got, match := newColumnResolver(sh, nil, false).resolve([]string{"X"})
	require.Equal(t, schema.Leaves(sh)[1], got)
	require.Equal(t, matchPrimary, match)
	got, match = newColumnResolver(sh, nil, false).resolve([]string{"G"})
	require.Equal(t, int32(-1), got, "a group is no column")
	require.Equal(t, matchNone, match)
}

func TestColumnPathToIndex(t *testing.T) {
	handler := testPathSchemaHandler()
	tests := []struct {
		name            string
		handler         *schema.SchemaHandler
		path            []string
		caseInsensitive bool
		want            int32
	}{
		{name: "nil_handler", path: []string{"leaf"}, want: -1},
		{name: "go_name", handler: handler, path: []string{"ColL1"}, want: -1},
		{name: "file_name", handler: handler, path: []string{"col_l1"}, want: 1},
		{name: "case_mismatch", handler: handler, path: []string{"COL_L1"}, want: -1},
		{name: "case_insensitive", handler: handler, path: []string{"COL_L1"}, caseInsensitive: true, want: 1},
		{name: "no_columns", handler: leafSchemaHandler(schema.Tag{InName: "Root"}), path: []string{"leaf"}, want: -1},
		// parquet-mr leaves the root unnamed, which paths never hold.
		{name: "unnamed_root", handler: unnamedRootSchemaHandler(), path: []string{"c0"}, want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, columnPathToIndex(tt.handler, nil, tt.path, tt.caseInsensitive))
		})
	}
}

type listWrapperItem struct {
	X []int32 `parquet:"name=x, type=LIST, valuetype=INT32"`
}

type listWrapperRecord struct {
	V []int32           `parquet:"name=v, type=LIST, valuetype=INT32"`
	N []listWrapperItem `parquet:"name=n, type=LIST"`
}

// writeListWrapperParquet writes each row as its own row group and applies mutate to the footer.
func writeListWrapperParquet(t *testing.T, rows []listWrapperRecord, mutate func(*format.FileMetaData)) []byte {
	t.Helper()

	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(listWrapperRecord), writer.WithNP(1))
	require.NoError(t, err)
	for _, row := range rows {
		require.NoError(t, pw.Write(context.Background(), row))
		require.NoError(t, pw.Flush(context.Background(), true))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	return rewriteFooter(t, buf.Bytes(), mutate)
}

// renameListWrappers renames every LIST wrapper and element the way Athena names them.
func renameListWrappers(footer *format.FileMetaData) {
	renameFooterNames(footer, map[string]string{"list": "bag", "element": "array_element"}, true)
}

// renameFooterNames renames footer column paths, and schema elements too when withSchema is set.
func renameFooterNames(footer *format.FileMetaData, rename map[string]string, withSchema bool) {
	if withSchema {
		for _, element := range footer.Schema {
			if name, ok := rename[element.Name]; ok {
				element.Name = name
			}
		}
	}
	for _, rowGroup := range footer.RowGroups {
		for _, column := range rowGroup.Columns {
			for i, name := range column.MetaData.PathInSchema {
				if renamed, ok := rename[name]; ok {
					column.MetaData.PathInSchema[i] = renamed
				}
			}
		}
	}
}

// annotateListsByLogicalTypeOnly leaves every LIST group with only its logical type.
func annotateListsByLogicalTypeOnly(footer *format.FileMetaData) {
	for _, element := range footer.Schema {
		if element.GetConvertedType() == format.ConvertedType_LIST {
			element.ConvertedType = nil
			element.LogicalType = &format.LogicalType{LIST: format.NewListType()}
		}
	}
}

func TestReadListWithAlternateWrapperNames(t *testing.T) {
	rows := []listWrapperRecord{
		{V: []int32{4, 5, 6}, N: []listWrapperItem{{X: []int32{1, 2}}, {X: []int32{3}}}},
		{V: []int32{}, N: []listWrapperItem{}},
	}

	mixedCase := func(footer *format.FileMetaData) {
		renameFooterNames(footer, map[string]string{"list": "Bag", "element": "Array_Element"}, true)
	}
	// A footer whose column paths disagree in case with its own schema.
	inconsistentCase := func(footer *format.FileMetaData) {
		renameListWrappers(footer)
		renameFooterNames(footer, map[string]string{"bag": "Bag"}, false)
	}

	tests := []struct {
		name            string
		mutate          func(*format.FileMetaData)
		caseInsensitive bool
	}{
		{name: "alternate_names", mutate: renameListWrappers},
		{name: "mixed_case_names", mutate: mixedCase},
		{name: "mixed_case_names_case_insensitive", mutate: mixedCase, caseInsensitive: true},
		{name: "inconsistent_case_case_insensitive", mutate: inconsistentCase, caseInsensitive: true},
		{name: "logical_type_only", mutate: annotateListsByLogicalTypeOnly},
		{
			name: "alternate_names_logical_type_only",
			mutate: func(footer *format.FileMetaData) {
				renameListWrappers(footer)
				annotateListsByLogicalTypeOnly(footer)
			},
		},
	}

	for _, tt := range tests {
		data := writeListWrapperParquet(t, rows, tt.mutate)

		t.Run(tt.name+"/typed", func(t *testing.T) {
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(listWrapperRecord), WithNP(1), WithCaseInsensitive(tt.caseInsensitive))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			got := make([]listWrapperRecord, len(rows))
			require.NoError(t, pr.Read(context.Background(), &got))
			require.Equal(t, rows, got)
		})

		t.Run(tt.name+"/inferred", func(t *testing.T) {
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1), WithCaseInsensitive(tt.caseInsensitive))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			got, err := pr.ReadByNumber(context.Background(), len(rows))
			require.NoError(t, err)
			jsonBytes, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, `[{"v":[4,5,6],"n":[{"x":[1,2]},{"x":[3]}]},{"v":[],"n":[]}]`, string(jsonBytes))
		})
	}
}

// legacyArrayList renames v's wrapper to array, which the spec's legacy rules read as a list of {x} structs.
func legacyArrayList(footer *format.FileMetaData) {
	footer.Schema[2].Name, footer.Schema[3].Name = "array", "x"
	for _, rowGroup := range footer.RowGroups {
		path := rowGroup.Columns[0].MetaData.PathInSchema
		path[1], path[2] = "array", "x"
	}
}

// footerSchemaHandler returns a schema handler for the footer of data.
func footerSchemaHandler(t *testing.T, data []byte) *schema.SchemaHandler {
	t.Helper()
	pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pr.ReadStop(context.Background()))
	return pr.fileSchemaHandler()
}

type mapNamesItem struct {
	M map[string]int32 `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
}

type mapNamesRecord struct {
	M map[string]*int32 `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, valuerepetitiontype=OPTIONAL"`
	L []mapNamesItem    `parquet:"name=l, type=LIST"`
}

// writeMapNamesParquet writes rows and applies mutate to the footer.
func writeMapNamesParquet(t *testing.T, rows []mapNamesRecord, mutate func(*format.FileMetaData)) []byte {
	t.Helper()

	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(context.Background(), &buf, new(mapNamesRecord), writer.WithNP(1))
	require.NoError(t, err)
	for _, row := range rows {
		require.NoError(t, pw.Write(context.Background(), row))
	}
	require.NoError(t, pw.WriteStop(context.Background()))
	return rewriteFooter(t, buf.Bytes(), mutate)
}

// legacyMaps annotates every MAP the way some old writers did, with MAP_KEY_VALUE on the outer group only.
func legacyMaps(footer *format.FileMetaData) {
	for _, element := range footer.Schema {
		switch element.GetConvertedType() {
		case format.ConvertedType_MAP:
			element.ConvertedType, element.LogicalType = common.ToPtr(format.ConvertedType_MAP_KEY_VALUE), nil
		case format.ConvertedType_MAP_KEY_VALUE:
			element.ConvertedType = nil
		}
	}
}

func TestReadMapWithAlternateNames(t *testing.T) {
	rows := []mapNamesRecord{
		{M: map[string]*int32{"a": common.ToPtr(int32(1)), "b": nil}, L: []mapNamesItem{{M: map[string]int32{"x": 2}}, {M: map[string]int32{}}}},
		{M: map[string]*int32{}, L: []mapNamesItem{}},
	}
	rename := func(names map[string]string) func(*format.FileMetaData) {
		return func(footer *format.FileMetaData) { renameFooterNames(footer, names, true) }
	}

	tests := []struct {
		name            string
		mutate          func(*format.FileMetaData)
		caseInsensitive bool
	}{
		{name: "impala_names", mutate: rename(map[string]string{"key_value": "map"})},
		{name: "custom_names", mutate: rename(map[string]string{"key_value": "entries", "key": "k", "value": "v"})},
		{name: "swapped_names", mutate: rename(map[string]string{"key": "value", "value": "key"})},
		{name: "custom_names_case_insensitive", mutate: rename(map[string]string{"key_value": "Entries", "key": "K", "value": "V", "m": "M"}), caseInsensitive: true},
		{
			name: "legacy_map_key_value",
			mutate: func(footer *format.FileMetaData) {
				renameFooterNames(footer, map[string]string{"key_value": "map"}, true)
				legacyMaps(footer)
			},
		},
	}

	for _, tt := range tests {
		data := writeMapNamesParquet(t, rows, tt.mutate)

		t.Run(tt.name+"/typed", func(t *testing.T) {
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(mapNamesRecord), WithNP(1), WithCaseInsensitive(tt.caseInsensitive))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			got := make([]mapNamesRecord, len(rows))
			require.NoError(t, pr.Read(context.Background(), &got))
			require.Equal(t, rows, got)
		})

		t.Run(tt.name+"/inferred", func(t *testing.T) {
			pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), nil, WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

			got, err := pr.ReadByNumber(context.Background(), len(rows))
			require.NoError(t, err)
			jsonBytes, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, `[{"m":{"a":1,"b":null},"l":[{"m":{"x":2}},{"m":{}}]},{"m":{},"l":[]}]`, strings.ToLower(string(jsonBytes)))
		})
	}
}

// TestReadLegacyListElementGroup covers a legacy layout whose repeated group is the element itself.
func TestReadLegacyListElementGroup(t *testing.T) {
	rows := []listWrapperRecord{{V: []int32{4, 5}, N: []listWrapperItem{}}}
	data := writeListWrapperParquet(t, rows, legacyArrayList)

	type legacyItem struct {
		X int32 `parquet:"name=x, type=INT32"`
	}
	type structList struct {
		V []legacyItem `parquet:"name=v, type=LIST"`
	}
	type mirrored struct {
		V struct {
			Array []legacyItem `parquet:"name=array, repetitiontype=REPEATED"`
		} `parquet:"name=v"`
	}

	t.Run("typed_value_list", func(t *testing.T) {
		_, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(listWrapperRecord), WithNP(1))
		require.ErrorContains(t, err, "column not found")
	})

	t.Run("typed_struct_list", func(t *testing.T) {
		// The struct layer must not be skipped as a wrapper to fit the four-level destination.
		_, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(structList), WithNP(1))
		require.ErrorContains(t, err, "column not found")
	})

	t.Run("mirrored_layout", func(t *testing.T) {
		pr, err := NewParquetReader(context.Background(), bytes.NewReader(data), int64(len(data)), new(mirrored), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

		got := make([]mirrored, len(rows))
		require.NoError(t, pr.Read(context.Background(), &got))
		require.Equal(t, []legacyItem{{X: 4}, {X: 5}}, got[0].V.Array)
	})
}

func TestColumnResolverListAlias(t *testing.T) {
	handler, err := schema.NewSchemaHandlerFromStruct(new(listWrapperRecord))
	require.NoError(t, err)
	listType := format.ConvertedType_LIST
	// A LIST-annotated group without List and Element children must not consume wrapper names.
	bareList := schema.Snapshot(&schema.SchemaHandler{
		Infos: []*schema.Tag{{InName: "Root", ExName: "root"}, {InName: "V", ExName: "v"}, {InName: "Other", ExName: "other"}},
		SchemaElements: []*format.SchemaElement{
			{Name: "Root", NumChildren: common.ToPtr(int32(1))},
			{Name: "V", ConvertedType: &listType, NumChildren: common.ToPtr(int32(1))},
			{Name: "Other", Type: common.ToPtr(format.Type_INT32)},
		},
	})

	// A destination built from footer elements may carry only the logical LIST annotation.
	one := int32(1)
	required, repeated := format.FieldRepetitionType_REQUIRED, format.FieldRepetitionType_REPEATED
	int32Type := format.Type_INT32
	logicalOnly, logicalOnlyErr := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: common.ParGoRootExName, NumChildren: &one},
		{Name: "v", RepetitionType: &required, LogicalType: &format.LogicalType{LIST: format.NewListType()}, NumChildren: &one},
		{Name: "list", RepetitionType: &repeated, NumChildren: &one},
		{Name: "element", RepetitionType: &required, Type: &int32Type},
	})
	require.NoError(t, logicalOnlyErr)

	rows := []listWrapperRecord{{V: []int32{1}, N: []listWrapperItem{{X: []int32{2}}}}}
	altFile := footerSchemaHandler(t, writeListWrapperParquet(t, rows, renameListWrappers))
	upperFile := footerSchemaHandler(t, writeListWrapperParquet(t, rows, func(footer *format.FileMetaData) {
		renameListWrappers(footer)
		upper := map[string]string{"n": "N", "x": "X"}
		for _, element := range footer.Schema {
			if name, ok := upper[element.Name]; ok {
				element.Name = name
			}
		}
		for _, rowGroup := range footer.RowGroups {
			for _, column := range rowGroup.Columns {
				for i, name := range column.MetaData.PathInSchema {
					if renamed, ok := upper[name]; ok {
						column.MetaData.PathInSchema[i] = renamed
					}
				}
			}
		}
	}))
	legacyFile := footerSchemaHandler(t, writeListWrapperParquet(t, rows, legacyArrayList))

	tests := []struct {
		name            string
		handler         *schema.SchemaHandler
		fileSH          *schema.SchemaHandler
		path            []string
		caseInsensitive bool
		want            []string
		wantOK          bool
	}{
		{name: "nil_maps", handler: &schema.SchemaHandler{}, fileSH: altFile, path: []string{"v"}},
		{name: "nil_file_schema", handler: handler, path: []string{"v", "bag", "array_element"}},
		{name: "file_element_group", handler: handler, fileSH: legacyFile, path: []string{"v", "array", "x"}},
		{name: "alternate_names", handler: handler, fileSH: altFile, path: []string{"v", "bag", "array_element"}, want: []string{"v", "list", "element"}, wantOK: true},
		{name: "nested_alternate_names", handler: handler, fileSH: altFile, path: []string{"n", "bag", "array_element", "x", "bag", "array_element"}, want: []string{"n", "list", "element", "x", "list", "element"}, wantOK: true},
		{name: "case_insensitive", handler: handler, fileSH: upperFile, path: []string{"N", "bag", "array_element", "X", "bag", "array_element"}, caseInsensitive: true, want: []string{"n", "list", "element", "x", "list", "element"}, wantOK: true},
		{name: "case_sensitive_mismatch", handler: handler, fileSH: upperFile, path: []string{"N", "bag", "array_element", "X", "bag", "array_element"}},
		{name: "missing_element", handler: handler, fileSH: altFile, path: []string{"v", "bag"}},
		{name: "unknown_column", handler: handler, fileSH: altFile, path: []string{"w", "bag", "array_element"}},
		{name: "list_without_wrappers", handler: bareList, fileSH: altFile, path: []string{"v", "bag"}},
		{name: "logical_type_only_destination", handler: logicalOnly, fileSH: altFile, path: []string{"v", "bag", "array_element"}, want: []string{"v", "list", "element"}, wantOK: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resolver := newColumnResolver(tt.handler, func() *schema.SchemaHandler { return tt.fileSH }, tt.caseInsensitive)
			got, ok := resolver.collectionAlias(tt.path)
			require.Equal(t, tt.wantOK, ok)
			if ok {
				require.Equal(t, tt.want, []string(schema.ColumnPath(tt.handler, got)))
			}
		})
	}
}

func TestColumnResolverLegacyListAlias(t *testing.T) {
	optional, repeated := format.FieldRepetitionType_OPTIONAL, format.FieldRepetitionType_REPEATED
	list := common.ToPtr(format.ConvertedType_LIST)
	element := func(name string, repetition format.FieldRepetitionType, converted *format.ConvertedType, numChildren int32) *format.SchemaElement {
		elem := &format.SchemaElement{Name: name, RepetitionType: common.ToPtr(repetition), ConvertedType: converted}
		if numChildren > 0 {
			elem.NumChildren = common.ToPtr(numChildren)
		} else {
			elem.Type = common.ToPtr(format.Type_INT32)
		}
		return elem
	}
	handler := func(wrapper string) *schema.SchemaHandler {
		sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
			{Name: common.ParGoRootExName, NumChildren: common.ToPtr(int32(1))},
			element("l", optional, list, 1), element(wrapper, repeated, nil, 1), element("x", optional, nil, 0),
		})
		require.NoError(t, err)
		return sh
	}
	// Each case resolves the file's column path l.<file wrapper>.x, so the two sides name the repeated group differently.
	tests := map[string]struct {
		reader, file string
		path         []string // when not the file's own column path
		want         []string
	}{
		// The repeated group is the element itself on both sides, so it matches by position and keeps its struct layer.
		"tuple_and_array": {reader: "l_tuple", file: "array", want: []string{"l", "l_tuple", "x"}},
		"array_and_tuple": {reader: "array", file: "l_tuple", want: []string{"l", "array", "x"}},
		"not_in_file":     {reader: "l_tuple", file: "array", path: []string{"l", "bogus", "x"}},
		// A three-level wrapper on one side only is a different layout.
		"legacy_reader": {reader: "array", file: "bag"},
		"legacy_file":   {reader: "bag", file: "array"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fileSH := handler(tt.file)
			reader := handler(tt.reader)
			resolver := newColumnResolver(reader, func() *schema.SchemaHandler { return fileSH }, false)
			path := tt.path
			if path == nil {
				path = []string{"l", tt.file, "x"}
			}
			got, match := resolver.resolve(path)
			if tt.want == nil {
				require.Equal(t, matchNone, match)
				return
			}
			require.Equal(t, matchLoose, match)
			require.Equal(t, tt.want, []string(schema.ColumnPath(reader, got)))
		})
	}
}

func TestColumnResolverMapAlias(t *testing.T) {
	handler, err := schema.NewSchemaHandlerFromStruct(new(mapNamesRecord))
	require.NoError(t, err)
	type mirroredEntry struct {
		K string `parquet:"name=k, type=BYTE_ARRAY, convertedtype=UTF8"`
		V *int32 `parquet:"name=v, type=INT32"`
	}
	type mirrored struct {
		M struct {
			Entries []mirroredEntry `parquet:"name=entries, repetitiontype=REPEATED"`
		} `parquet:"name=m"`
	}
	mirroredHandler, err := schema.NewSchemaHandlerFromStruct(new(mirrored))
	require.NoError(t, err)
	type other struct {
		X int32 `parquet:"name=x, type=INT32"`
	}
	otherHandler, err := schema.NewSchemaHandlerFromStruct(new(other))
	require.NoError(t, err)

	rows := []mapNamesRecord{{M: map[string]*int32{"a": nil}}}
	fileOf := func(names map[string]string) *schema.SchemaHandler {
		return footerSchemaHandler(t, writeMapNamesParquet(t, rows, func(footer *format.FileMetaData) { renameFooterNames(footer, names, true) }))
	}
	specFile := fileOf(nil)
	customFile := fileOf(map[string]string{"key_value": "entries", "key": "k", "value": "v"})
	swappedFile := fileOf(map[string]string{"key": "value", "value": "key"})
	keyOnly := func(middle, key string) *schema.SchemaHandler {
		sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
			{Name: common.ParGoRootExName, NumChildren: common.ToPtr(int32(1))},
			{Name: "m", RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED), NumChildren: common.ToPtr(int32(1)), ConvertedType: common.ToPtr(format.ConvertedType_MAP)},
			{Name: middle, RepetitionType: common.ToPtr(format.FieldRepetitionType_REPEATED), NumChildren: common.ToPtr(int32(1))},
			{Name: key, Type: common.ToPtr(format.Type_INT32), RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
		})
		require.NoError(t, err)
		return sh
	}

	tests := []struct {
		name      string
		handler   *schema.SchemaHandler
		fileSH    *schema.SchemaHandler
		path      []string
		want      []string
		wantMatch pathMatch
	}{
		{name: "spec_names", handler: handler, fileSH: specFile, path: []string{"m", "key_value", "key"}, want: []string{"m", "key_value", "key"}, wantMatch: matchPrimary},
		{name: "custom_names", handler: handler, fileSH: customFile, path: []string{"m", "entries", "v"}, want: []string{"m", "key_value", "value"}, wantMatch: matchLoose},
		{name: "swapped_names", handler: handler, fileSH: swappedFile, path: []string{"m", "key_value", "key"}, want: []string{"m", "key_value", "value"}, wantMatch: matchLoose},
		{name: "mirrored_layout", handler: mirroredHandler, fileSH: customFile, path: []string{"m", "entries", "k"}, want: []string{"m", "entries", "k"}, wantMatch: matchPrimary},
		{name: "missing_map_field", handler: handler, fileSH: customFile, path: []string{"m", "entries", "w"}, wantMatch: matchNone},
		{name: "missing_map", handler: otherHandler, fileSH: customFile, path: []string{"m", "entries", "k"}, wantMatch: matchNone},
		{name: "key_only", handler: keyOnly("key_value", "key"), fileSH: keyOnly("entries", "k"), path: []string{"m", "entries", "k"}, want: []string{"m", "key_value", "key"}, wantMatch: matchLoose},
		{name: "no_file_schema", handler: handler, path: []string{"m", "key_value", "key"}, want: []string{"m", "key_value", "key"}, wantMatch: matchPrimary},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var fileSchema func() *schema.SchemaHandler
			if tt.fileSH != nil {
				fileSchema = func() *schema.SchemaHandler { return tt.fileSH }
			}
			got, match := newColumnResolver(tt.handler, fileSchema, false).resolve(tt.path)
			require.Equal(t, tt.wantMatch, match)
			if tt.want == nil {
				require.Equal(t, int32(-1), got)
				return
			}
			require.Equal(t, tt.want, []string(schema.ColumnPath(tt.handler, got)))
		})
	}
}
