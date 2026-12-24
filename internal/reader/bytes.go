package reader

import (
	"reflect"

	"github.com/parquet-tools/parquet/internal/types"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/schema"
)

// inferredType returns the Go type of the whole row.
func (pr *ParquetReader) inferredType() (reflect.Type, error) {
	t, err := pr.SchemaHandler.GetType(0)
	if err == nil && pr.byteSlices {
		t = byteSliceType(t)
	}
	return t, err
}

// In inferred Go types the byte-slice option also converts text fields.
func byteSliceType(t reflect.Type) reflect.Type {
	switch t.Kind() {
	case reflect.String:
		return reflect.TypeFor[[]byte]()
	case reflect.Pointer:
		return reflect.PointerTo(byteSliceType(t.Elem()))
	case reflect.Slice:
		return reflect.SliceOf(byteSliceType(t.Elem()))
	case reflect.Map:
		return reflect.MapOf(t.Key(), byteSliceType(t.Elem()))
	case reflect.Struct:
		fields := make([]reflect.StructField, t.NumField())
		for i := range fields {
			fields[i] = t.Field(i)
			fields[i].Type = byteSliceType(fields[i].Type)
		}
		return reflect.StructOf(fields)
	default:
		return t
	}
}

func (pr *ParquetReader) inspectionValue(v any) any {
	if s, ok := v.(string); ok && pr.byteSlices {
		return []byte(s)
	}
	return v
}

func (pr *ParquetReader) inspectionValues(values []any, se *format.SchemaElement) ([]any, error) {
	if pr.enforceUTF8 {
		if err := types.ValidateTextValues(se, values); err != nil {
			return nil, err
		}
	}
	if schema.IsByteBacked(se.GetType()) && (pr.byteSlices || !schema.IsText(se)) {
		for i, v := range values {
			if s, ok := v.(string); ok {
				values[i] = []byte(s)
			}
		}
	}
	return values, nil
}

// Check raw bounds before the decoder drops malformed values.
func (pr *ParquetReader) validateBoundsUTF8(se *format.SchemaElement, stats *format.Statistics) error {
	if pr.enforceUTF8 && stats != nil && schema.IsText(se) {
		return types.ValidateTextValues(se, []any{stats.MinValue, stats.MaxValue})
	}
	return nil
}

// DecodeStatisticsMinMax decodes bounds using the reader's text and byte-slice options.
func (pr *ParquetReader) DecodeStatisticsMinMax(se *format.SchemaElement, stats *format.Statistics) (min, max any, err error) {
	if err := pr.validateBoundsUTF8(se, stats); err != nil {
		return nil, nil, err
	}
	min, max, err = schema.DecodeStatisticsMinMax(se, stats)
	return pr.inspectionValue(min), pr.inspectionValue(max), err
}
