package writer

import (
	"fmt"
	"reflect"
	"slices"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/schema"
)

// validateSchemaForWrite rejects columns no value can be written into.
func (pw *ParquetWriter) validateSchemaForWrite() error {
	if pw.SchemaHandler == nil {
		return nil
	}
	if err := schema.ValidatePhysicalTypes(pw.SchemaHandler.SchemaElements); err != nil {
		return err
	}
	if err := pw.SchemaHandler.ValidateUniqueNames(); err != nil {
		return err
	}
	if err := pw.validateValueEncodings(); err != nil {
		return err
	}
	return pw.validateColumnTypes(pw.SchemaHandler.SchemaElements)
}

func (pw *ParquetWriter) validateColumnTypes(elements []*format.SchemaElement) error {
	for idx, se := range elements {
		if err := schema.ValidateAnnotation(se); err != nil {
			return fmt.Errorf("column [%s]: %w", pw.columnPath(idx), err)
		}
		if se.Type == nil || *se.Type != format.Type_FIXED_LEN_BYTE_ARRAY {
			continue
		}
		// A zero-width column reads back every value empty, so the declaration is a
		// mistake.
		if se.GetTypeLength() <= 0 {
			return fmt.Errorf("column [%s]: FIXED_LEN_BYTE_ARRAY requires a positive length, got %d",
				pw.columnPath(idx), se.GetTypeLength())
		}
	}
	return nil
}

// columnPath names a schema element for an error message, preferring its full path.
func (pw *ParquetWriter) columnPath(idx int) string {
	if path, ok := pw.SchemaHandler.IndexMap[int32(idx)]; ok {
		return columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, path)
	}
	return pw.SchemaHandler.SchemaElements[idx].Name
}

// validateValueEncodings rejects value encodings that Arrow, DuckDB and other readers cannot decode.
func (pw *ParquetWriter) validateValueEncodings() error {
	// Readers still accept these tags so files written before this check stay readable.
	for idx, se := range pw.SchemaHandler.SchemaElements {
		if se == nil || se.Type == nil || idx >= len(pw.SchemaHandler.Infos) {
			continue
		}
		info := pw.SchemaHandler.Infos[idx]
		if info == nil {
			continue
		}
		switch info.Encoding {
		case format.Encoding_BIT_PACKED:
			// The spec allows it only for V1 levels; the page writer would stamp it on PLAIN values.
			return fmt.Errorf("column [%s]: BIT_PACKED encoding is not supported for writes; use PLAIN, or RLE for BOOLEAN", pw.columnPath(idx))
		case format.Encoding_PLAIN_DICTIONARY, format.Encoding_RLE_DICTIONARY:
			if *se.Type == format.Type_BOOLEAN {
				return fmt.Errorf("column [%s]: dictionary encoding is not supported for BOOLEAN", pw.columnPath(idx))
			}
		}
	}
	return nil
}

// validateOptionalFields rejects OPTIONAL struct fields that cannot hold a null.
func validateOptionalFields(t reflect.Type, path []string) error {
	// Room for typical nesting, so sibling fields reuse one array instead of each growing a copy.
	return validateOptionalFieldsWithin(t, path, make([]reflect.Type, 0, 16))
}

func validateOptionalFieldsWithin(t reflect.Type, path []string, enclosing []reflect.Type) error {
	// Marshal raises the definition level only through a pointer, or an interface for VARIANT,
	// so other OPTIONAL fields would always write null; readers need no check.
	for {
		// The schema rejects any other recursion, so a type met again is written whole, as a VARIANT.
		if slices.Contains(enclosing, t) {
			return nil
		}
		// The walk is depth first and each call reads only its own length, so siblings may share the array.
		enclosing = append(enclosing, t)
		if t.Kind() != reflect.Pointer {
			break
		}
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array, reflect.Map:
		return validateOptionalFieldsWithin(t.Elem(), path, enclosing)
	case reflect.Struct:
	default:
		return nil
	}
	for i := range t.NumField() {
		f := t.Field(i)
		tagStr := f.Tag.Get("parquet")
		if tagStr == "" {
			continue
		}
		tag, err := schema.StringToTag(tagStr)
		if err != nil {
			return fmt.Errorf("parse tag for field %s: %w", f.Name, err)
		}
		fieldPath := append(path[:len(path):len(path)], tag.ExName)
		if tag.RepetitionType == format.FieldRepetitionType_OPTIONAL &&
			f.Type.Kind() != reflect.Pointer &&
			(f.Type.Kind() != reflect.Interface || tag.Type != "VARIANT") {
			return fmt.Errorf("field [%s]: OPTIONAL requires a pointer, got %s",
				columnpath.Format(fieldPath), f.Type)
		}
		if err := validateOptionalFieldsWithin(f.Type, fieldPath, enclosing); err != nil {
			return err
		}
	}
	return nil
}
