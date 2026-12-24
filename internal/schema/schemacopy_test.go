package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestNewSchemaHandlerFromSchemaHandlerWithError(t *testing.T) {
	tests := []struct {
		name    string
		handler *SchemaHandler
		errMsg  string
	}{
		{name: "nil", errMsg: "schema handler is nil"},
		{name: "empty", handler: &SchemaHandler{}, errMsg: "empty schema"},
		{name: "nil-element", handler: &SchemaHandler{SchemaElements: []*format.SchemaElement{nil}}, errMsg: "element 0 is nil"},
		{name: "missing-child", handler: &SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}}}, errMsg: "unfulfilled child"},
		{name: "trailing-element", handler: &SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root"}, {Name: "extra"}}}, errMsg: "outside the root subtree"},
		{name: "missing-infos", handler: &SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root"}}}, errMsg: "schema info count"},
		{name: "nil-info", handler: &SchemaHandler{SchemaElements: []*format.SchemaElement{{Name: "root"}}, Infos: []*Tag{nil}}, errMsg: "schema info 0 is nil"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromSchemaHandler(tt.handler)
			require.ErrorContains(t, err, tt.errMsg)
			require.Nil(t, sh)
		})
	}
	original, err := NewSchemaHandlerFromStruct(new(struct {
		Value int32 `parquet:"name=value, type=INT32"`
	}))
	require.NoError(t, err)
	copied, err := NewSchemaHandlerFromSchemaHandler(original)
	require.NoError(t, err)
	require.Equal(t, newSchemaHandlerFromSchemaHandler(original), copied)
	require.NotSame(t, original.Infos[1], copied.Infos[1])
}

func TestNewSchemaHandlerFromSchemaHandler(t *testing.T) {
	// Create an original schema using NewSchemaHandlerFromStruct for simplicity
	originalSchema, err := NewSchemaHandlerFromStruct(new(struct {
		Field1 int32  `parquet:"name=field1, type=INT32"`
		Field2 string `parquet:"name=field2, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	}))
	require.NoError(t, err)

	// Test NewSchemaHandlerFromSchemaHandler
	schema2, err := NewSchemaHandlerFromSchemaHandler(originalSchema)
	require.NoError(t, err)

	// Verify that the schema was copied correctly
	require.Equal(t, len(originalSchema.SchemaElements), len(schema2.SchemaElements))
	require.Equal(t, common.ParGoRootInName, schema2.SchemaElements[0].Name)
	require.Equal(t, "Field1", schema2.SchemaElements[1].Name)
	require.Equal(t, "Field2", schema2.SchemaElements[2].Name)

	// Verify the schema elements were deep copied
	require.Equal(t, "REQUIRED", schema2.SchemaElements[1].RepetitionType.String())
	require.Equal(t, "INT32", schema2.SchemaElements[1].Type.String())

	require.Equal(t, "OPTIONAL", schema2.SchemaElements[2].RepetitionType.String())
	require.Equal(t, "BYTE_ARRAY", schema2.SchemaElements[2].Type.String())
	require.Equal(t, "UTF8", schema2.SchemaElements[2].ConvertedType.String())

	// Verify it's a separate copy, not the same reference
	require.NotSame(t, originalSchema, schema2)
	require.NotSame(t, &originalSchema.SchemaElements, &schema2.SchemaElements)
}

func TestNewSchemaHandlerFromSchemaHandlerWithErrorNames(t *testing.T) {
	tests := []struct {
		name   string
		infos  []*Tag
		errMsg string
	}{
		{name: "empty-column-names", infos: []*Tag{{InName: "Root", ExName: "root"}, {}, {InName: "Other", ExName: "other"}}, errMsg: "schema info 1 has empty InName"},
		{name: "empty-column-internal", infos: []*Tag{{InName: "Root", ExName: "root"}, {ExName: "value"}, {InName: "Other", ExName: "other"}}, errMsg: "schema info 1 has empty InName"},
		{name: "empty-column-external", infos: []*Tag{{InName: "Root", ExName: "root"}, {InName: "Value"}, {InName: "Other", ExName: "other"}}, errMsg: "schema info 1 has empty ExName"},
		{name: "empty-root-internal", infos: []*Tag{{ExName: "root"}, {InName: "Value", ExName: "value"}, {InName: "Other", ExName: "other"}}, errMsg: "schema info 0 has empty InName"},
		{name: "empty-root-external", infos: []*Tag{{InName: "Root"}, {InName: "Value", ExName: "value"}, {InName: "Other", ExName: "other"}}, errMsg: "schema info 0 has empty ExName"},
		{name: "duplicate-internal", infos: []*Tag{{InName: "Root", ExName: "root"}, {InName: "Value", ExName: "value"}, {InName: "Value", ExName: "other"}}, errMsg: "duplicate column name"},
		{name: "duplicate-external", infos: []*Tag{{InName: "Root", ExName: "root"}, {InName: "Value", ExName: "value"}, {InName: "Other", ExName: "value"}}, errMsg: "duplicate column name"},
		{name: "delimiter-internal", infos: []*Tag{{InName: "Root", ExName: "root"}, {InName: "A\x01b", ExName: "value"}, {InName: "Other", ExName: "other"}}, errMsg: `schema info 1 InName "A\x01b" contains the path delimiter \x01`},
		{name: "delimiter-external", infos: []*Tag{{InName: "Root", ExName: "root"}, {InName: "Value", ExName: "a\x01b"}, {InName: "Other", ExName: "other"}}},
		{name: "valid", infos: []*Tag{{InName: "Root", ExName: "root"}, {InName: "Value", ExName: "value"}, {InName: "Other", ExName: "other"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			original := &SchemaHandler{
				SchemaElements: []*format.SchemaElement{
					{Name: "root", NumChildren: common.ToPtr(int32(2))},
					{Name: "value", Type: common.ToPtr(format.Type_INT32)},
					{Name: "other", Type: common.ToPtr(format.Type_INT32)},
				},
				Infos: tt.infos,
			}
			rebuilt, err := NewSchemaHandlerFromSchemaHandler(original)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				require.Nil(t, rebuilt)
				return
			}
			require.NoError(t, err)
			require.Equal(t, int32(1), rebuilt.MapIndex[common.PathToStr([]string{"Root", "Value"})])
			require.Equal(t, int32(2), rebuilt.MapIndex[common.PathToStr([]string{"Root", "Other"})])
		})
	}
}

func TestNewSchemaHandlerFromSchemaHandlerWithErrorNamesAcrossGroups(t *testing.T) {
	original, err := NewSchemaHandlerFromStruct(new(struct {
		Left struct {
			Value int32 `parquet:"name=value, type=INT32"`
		} `parquet:"name=left"`
		Right struct {
			Value int32 `parquet:"name=value, type=INT32"`
		} `parquet:"name=right"`
	}))
	require.NoError(t, err)
	rebuilt, err := NewSchemaHandlerFromSchemaHandler(original)
	require.NoError(t, err)
	require.Len(t, rebuilt.ValueColumns, 2)
	require.NotEqual(t, rebuilt.ValueColumns[0], rebuilt.ValueColumns[1])
}

func TestWriterSnapshot(t *testing.T) {
	require.Nil(t, Snapshot(nil))
	sh, err := NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32,compression=GZIP:1,omitstats=true"}]}`)
	require.NoError(t, err)
	snap := Snapshot(sh)
	require.True(t, snap.Infos[1].OmitStats)
	require.NotSame(t, sh.Infos[1].CompressionLevel, snap.Infos[1].CompressionLevel)
	require.NotSame(t, sh.Infos[1].CompressionCodec, snap.Infos[1].CompressionCodec)
	require.NotSame(t, sh.SchemaElements[1].Type, snap.SchemaElements[1].Type)
	require.Equal(t, sh.MapIndex, snap.MapIndex)
	require.Equal(t, sh.PathMap, snap.PathMap)
}
