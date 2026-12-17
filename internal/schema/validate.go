package schema

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/internal/perr"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
)

// ValidateUniqueNames rejects sibling fields sharing an external or internal name, which leaves one unaddressable.
func (sh *SchemaHandler) ValidateUniqueNames() error {
	type group struct {
		remaining int32
		path      string
		exNames   map[string]bool
		inNames   map[string]bool
	}
	var stack []*group
	for i, se := range sh.SchemaElements {
		if se == nil {
			return fmt.Errorf("schema element %d is nil", i)
		}
		exName, inName := se.Name, se.Name
		if i < len(sh.Infos) && sh.Infos[i] != nil {
			exName, inName = sh.Infos[i].ExName, sh.Infos[i].InName
		}
		for len(stack) > 0 && stack[len(stack)-1].remaining == 0 {
			stack = stack[:len(stack)-1]
		}
		path := exName
		if len(stack) > 0 {
			parent := stack[len(stack)-1]
			parent.remaining--
			if parent.exNames[exName] || parent.inNames[inName] {
				return fmt.Errorf("duplicate column name %q under %s", exName, columnpath.Format(common.StrToPath(parent.path)))
			}
			parent.exNames[exName], parent.inNames[inName] = true, true
			if len(stack) > 1 {
				path = parent.path + common.ParGoPathDelimiter + exName
			}
		}
		if n := se.GetNumChildren(); n > 0 {
			stack = append(stack, &group{remaining: n, path: path, exNames: map[string]bool{}, inNames: map[string]bool{}})
		}
	}
	return nil
}

// ValidateGroupTypes reports a physical type on the root or an element with a positive child count.
func ValidateGroupTypes(elements []*format.SchemaElement) error {
	for i, element := range elements {
		if element == nil {
			return fmt.Errorf("malformed schema: element %d is nil", i)
		}
		if children := element.GetNumChildren(); (i == 0 || children > 0) && element.IsSetType() {
			return fmt.Errorf("malformed schema: element %d (%q) has physical type %s and num_children %d", i, element.Name, element.GetType(), children)
		}
	}
	return nil
}

// ValidatePhysicalTypes requires known physical types on leaves and none on groups.
func ValidatePhysicalTypes(elements []*format.SchemaElement) error {
	if err := ValidateGroupTypes(elements); err != nil {
		return err
	}
	for i, se := range elements {
		if i == 0 || se.GetNumChildren() > 0 {
			continue
		}
		if err := validateLeafType(se.Type); err != nil {
			return fmt.Errorf("field [%s]: %w", se.Name, err)
		}
	}
	return nil
}

func validateLeafType(physical *format.Type) error {
	if physical == nil {
		return fmt.Errorf("missing physical type")
	}
	if *physical < format.Type_BOOLEAN || *physical > format.Type_FIXED_LEN_BYTE_ARRAY {
		return fmt.Errorf("unknown physical type %d", *physical)
	}
	return nil
}

// ValidateLeaf checks a column's annotation and physical type before encoding.
func ValidateLeaf(se *format.SchemaElement) error {
	if err := ValidateSchemaElement(se); err != nil {
		return err
	}
	return validateLeafType(se.Type)
}

// builder drops incompatible annotations only when constructing a reader projection.
type builder struct{ forRead bool }

// ValidateSchema checks a schema without opening a file or converting any rows.
func ValidateSchema(obj any) error {
	if t := reflect.TypeOf(obj); t != nil && t.Kind() == reflect.Struct {
		obj = reflect.New(t).Interface()
	}
	sh, err := builder{}.build(obj)
	if err != nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "build schema: %w", err)
	}
	if err := ValidatePhysicalTypes(sh.SchemaElements); err != nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "validate physical types: %w", err)
	}
	if err := sh.ValidateUniqueNames(); err != nil {
		return perr.Errorf(perr.ErrSchemaMismatch, "validate column names: %w", err)
	}
	for _, se := range sh.SchemaElements {
		if err := ValidateSchemaElement(se); err != nil {
			return perr.Errorf(perr.ErrSchemaMismatch, "field [%s]: %w", se.Name, err)
		}
	}
	return nil
}

// NewReadSchema builds a projection that can recover physical values from conflicting annotations.
func NewReadSchema(obj any) (*SchemaHandler, error) {
	return builder{forRead: true}.build(obj)
}

func (b builder) build(obj any) (*SchemaHandler, error) {
	switch v := obj.(type) {
	case string:
		return b.fromJSON(v)
	case []string:
		return b.fromMetadata(v)
	case []*format.SchemaElement:
		if b.forRead {
			v = readElements(v)
		}
		return NewSchemaHandlerFromSchemaList(v)
	case *SchemaHandler:
		if b.forRead && v != nil {
			clone := *v
			clone.SchemaElements = readElements(v.SchemaElements)
			v = &clone
		}
		return NewSchemaHandlerFromSchemaHandler(v)
	default:
		return b.fromStruct(obj)
	}
}

func readElements(src []*format.SchemaElement) []*format.SchemaElement {
	elements := make([]*format.SchemaElement, len(src))
	for i, se := range src {
		if se == nil {
			continue
		}
		clone := *se
		if clone.GetNumChildren() > 0 {
			clone.Type = nil
		}
		discardIncompatibleAnnotation(&clone)
		elements[i] = &clone
	}
	return elements
}

func discardIncompatibleAnnotation(se *format.SchemaElement) {
	// An unsupported logical type still shadows the converted type.
	if ValidateAnnotation(se) != nil {
		se.LogicalType = nil
		se.ConvertedType = nil
	}
}
