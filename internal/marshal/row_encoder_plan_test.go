package marshal

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/schema"
)

func TestRowEncoderPlanHelpers(t *testing.T) {
	_, err := NewRowEncoder(nil)
	require.Error(t, err)
	_, err = NewRowEncoder(&schema.SchemaHandler{})
	require.Error(t, err)

	tFLBA := format.Type_FIXED_LEN_BYTE_ARRAY
	tInt96 := format.Type_INT96
	tInt32 := format.Type_INT32
	tInt64 := format.Type_INT64
	tBool := format.Type_BOOLEAN
	flbaLen := int32(16)
	require.Equal(t, 0, leafFixedWidth(nil))
	require.Equal(t, 0, leafFixedWidth(&format.SchemaElement{}))
	require.Equal(t, 16, leafFixedWidth(&format.SchemaElement{Type: &tFLBA, TypeLength: &flbaLen}))
	require.Equal(t, 12, leafFixedWidth(&format.SchemaElement{Type: &tInt96}))
	require.Equal(t, 0, leafFixedWidth(&format.SchemaElement{Type: &tInt32}))

	ctInt8 := format.ConvertedType_INT_8
	ctUint32 := format.ConvertedType_UINT_32
	require.False(t, isPlainDirectInt(nil))
	require.False(t, isPlainDirectInt(&format.SchemaElement{Type: &tBool}))
	require.True(t, isPlainDirectInt(&format.SchemaElement{Type: &tInt32}))
	require.True(t, isPlainDirectInt(&format.SchemaElement{Type: &tInt64}))
	require.False(t, isPlainDirectInt(&format.SchemaElement{Type: &tInt32, ConvertedType: &ctInt8}))
	require.False(t, isPlainDirectInt(&format.SchemaElement{Type: &tInt32, ConvertedType: &ctUint32}))
	require.False(t, isPlainDirectInt(&format.SchemaElement{
		Type:        &tInt32,
		LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 16, IsSigned: true}},
	}))
	require.False(t, isPlainDirectInt(&format.SchemaElement{
		Type:        &tInt64,
		LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: true}},
	}))

	// classifyFastField falls back when the type, or a pointer for the repetition, doesn't match.
	cn := &compiledNode{elem: &format.SchemaElement{Type: &tInt32}, plainDirectInt: true, isRequired: true}
	require.Equal(t, fkGeneric, classifyFastField(cn, reflect.TypeFor[int64]()))
	require.Equal(t, fkInt32, classifyFastField(cn, reflect.TypeFor[int32]()))
	require.Equal(t, fkGeneric, classifyFastField(cn, reflect.TypeFor[*int32]()))
	cn.isRequired = false
	require.Equal(t, fkPtrInt32, classifyFastField(cn, reflect.TypeFor[*int32]()))
	require.Equal(t, fkGeneric, classifyFastField(cn, reflect.TypeFor[int32]()))
	cn.isRepeated = true
	require.Equal(t, fkGeneric, classifyFastField(cn, reflect.TypeFor[*int32]()))
}

func TestRowEncoderRejectsInconsistentSchema(t *testing.T) {
	type group struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	type row struct {
		G group `parquet:"name=g"`
	}
	// Each damage leaves the handler's indexes describing a schema it no longer has.
	for _, tc := range []struct {
		name   string
		damage func(*schema.SchemaHandler)
		want   string
	}{
		{"nil-element", func(sh *schema.SchemaHandler) { sh.SchemaElements[1] = nil }, "no schema element at index 1"},
		{"nil-info", func(sh *schema.SchemaHandler) { sh.Infos[1] = nil }, "no schema element at index 1"},
		{"group-turned-leaf", func(sh *schema.SchemaHandler) { sh.SchemaElements[1].NumChildren = nil }, "missing leaf table for g"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(new(row))
			require.NoError(t, err)
			tc.damage(sh)
			_, err = NewRowEncoder(sh)
			require.EqualError(t, err, tc.want)
		})
	}
}

func TestRowEncoderListWithoutElement(t *testing.T) {
	type row struct {
		List []int32 `parquet:"name=list, type=LIST, valuetype=INT32"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	// A LIST whose level holding the elements is no longer repeated has nowhere to put a slice's elements.
	wrapper, err := schema.Lookup(sh, []string{"list", "list"})
	require.NoError(t, err)
	sh.SchemaElements[wrapper].RepetitionType = common.ToPtr(format.FieldRepetitionType_REQUIRED)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)
	require.EqualError(t, re.Append(row{List: []int32{1, 2}}), "unexpected slice for column list")
}
