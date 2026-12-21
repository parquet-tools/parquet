package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/types"
)

func processVariantReconstruction(variantReconstructors map[string]*variantReconstructor, root reflect.Value, tableBgn, tableEnd map[string]int, sliceRecords map[any]*SliceRecord) error {
	for variantPath, reconstructor := range variantReconstructors {
		rowLevels := variantDefinitionLevels(reconstructor, tableBgn, tableEnd)
		if len(rowLevels) == 0 {
			continue
		}
		path := common.StrToPath(variantPath)
		ctx, err := buildTableContext(path, reconstructor.SchemaHandler)
		if err != nil {
			return err
		}
		last := len(path) - 1
		expandRootForVariants(root, len(rowLevels), sliceRecords)

		for rowIdx, dl := range rowLevels {
			if dl < ctx.definitionLevels[last] {
				handled, err := leaveVariantAbsent(root, path, ctx.definitionLevels, dl, rowIdx, sliceRecords)
				if err != nil {
					return fmt.Errorf("set variant at %s row %d: %w", columnpath.FromInternal(reconstructor.SchemaHandler.InPathToExPath, variantPath), rowIdx, err)
				}
				if handled {
					continue
				}
			}
			variant, err := reconstructor.Reconstruct(rowIdx, tableBgn, tableEnd)
			if err != nil {
				return fmt.Errorf("reconstruct variant at %s row %d: %w", columnpath.FromInternal(reconstructor.SchemaHandler.InPathToExPath, variantPath), rowIdx, err)
			}
			if err := setVariantValue(root, path, variant, rowIdx, sliceRecords); err != nil {
				return fmt.Errorf("set variant at %s row %d: %w", columnpath.FromInternal(reconstructor.SchemaHandler.InPathToExPath, variantPath), rowIdx, err)
			}
		}
	}
	return nil
}

// leaveVariantAbsent allocates present parents and keeps an absent pointer nil.
func leaveVariantAbsent(root reflect.Value, path []string, pathLevels []int32, dl int32, rowIdx int, sliceRecords map[any]*SliceRecord) (bool, error) {
	i := 0
	// The caller checked that the leaf level exceeds dl, so at least one field is absent.
	for pathLevels[i] <= dl {
		i++
	}
	target, err := navigateToVariantTarget(root, path[:i+1], types.Variant{}, rowIdx, sliceRecords, true)
	if err != nil {
		return false, fmt.Errorf("navigate variant target: %w", err)
	}
	// A nil embedded pointer stays nil when the field promoted through it is absent.
	if !target.IsValid() {
		return true, nil
	}
	if i < len(path)-1 || isVariantPointer(target) || target.Kind() == reflect.Interface {
		target.SetZero()
		return true, nil
	}
	// A non-pointer types.Variant retains its encoded representation of null.
	return false, nil
}

func variantDefinitionLevels(reconstructor *variantReconstructor, tableBgn, tableEnd map[string]int) []int32 {
	if reconstructor.MetadataTable == nil {
		return nil
	}
	metaPath := common.PathToStr(reconstructor.MetadataTable.Path)
	metaBgn, metaEnd := tableBgn[metaPath], tableEnd[metaPath]
	if metaBgn < 0 || metaEnd <= metaBgn {
		return nil
	}
	return reconstructor.MetadataTable.DefinitionLevels[metaBgn:metaEnd]
}

func expandRootForVariants(root reflect.Value, numRows int, sliceRecords map[any]*SliceRecord) {
	if sliceRec, ok := sliceRecords[valueIdentity(root)]; ok && len(sliceRec.Values) >= numRows {
		return
	}
	if root.Kind() == reflect.Slice && root.Len() < numRows {
		newSlice := reflect.MakeSlice(root.Type(), numRows, numRows)
		reflect.Copy(newSlice, root)
		root.Set(newSlice)
	}
}

func isVariantNull(variant types.Variant) bool {
	return len(variant.Value) == 0 || (len(variant.Value) == 1 && variant.Value[0] == 0 && len(variant.Metadata) == 0)
}

func setDecodedOrFallback(target reflect.Value, variant types.Variant) error {
	value := reflect.Zero(target.Type())
	if decoded, err := types.ConvertVariantValue(variant); err != nil {
		value = reflect.ValueOf(variant)
	} else if decoded != nil {
		value = reflect.ValueOf(decoded)
	}
	// An interface with methods takes only a value that has them, which decoded values do not.
	if !value.Type().AssignableTo(target.Type()) {
		return fmt.Errorf("VARIANT value of type %v does not implement %v", value.Type(), target.Type())
	}
	target.Set(value)
	return nil
}

var variantType = reflect.TypeOf(types.Variant{})

func assignVariantDirect(po reflect.Value, variant types.Variant) error {
	if isVariantNull(variant) && po.Kind() == reflect.Interface {
		po.Set(reflect.Zero(po.Type()))
		return nil
	}
	if po.Kind() == reflect.Interface && po.Type() != variantType {
		return setDecodedOrFallback(po, variant)
	}
	po.Set(reflect.ValueOf(variant))
	return nil
}

func assignVariantPtr(po reflect.Value, variant types.Variant) error {
	if isVariantNull(variant) {
		po.Set(reflect.Zero(po.Type()))
		return nil
	}
	if po.IsNil() {
		po.Set(reflect.New(po.Type().Elem()))
	}
	if po.Type().Elem().Kind() == reflect.Interface && po.Type().Elem() != variantType {
		return setDecodedOrFallback(po.Elem(), variant)
	}
	po.Elem().Set(reflect.ValueOf(variant))
	return nil
}

func isVariantPointer(target reflect.Value) bool {
	return target.Kind() == reflect.Pointer && (target.Type().Elem() == variantType || target.Type().Elem().Kind() == reflect.Interface)
}

func assignVariantToTarget(po reflect.Value, variant types.Variant) error {
	if po.Type() == variantType || po.Kind() == reflect.Interface {
		return assignVariantDirect(po, variant)
	}
	if isVariantPointer(po) {
		return assignVariantPtr(po, variant)
	}
	return fmt.Errorf("could not set variant value at path end")
}

func variantSliceRow(rows reflect.Value, rowIdx, pathIndex int, sliceRecords map[any]*SliceRecord) (reflect.Value, error) {
	if rows.Type().Elem().Kind() == reflect.Uint8 {
		return rows, fmt.Errorf("unexpected []byte at path index %d", pathIndex)
	}
	if rec := sliceRecords[valueIdentity(rows)]; rec != nil && rowIdx < len(rec.Values) {
		return rec.Values[rowIdx], nil
	}
	if rowIdx < rows.Len() {
		return rows.Index(rowIdx), nil
	}
	return rows, fmt.Errorf("row index %d out of bounds for slice at path index %d", rowIdx, pathIndex)
}

// navigateToVariantTarget walks to the field at the end of path; when absent, it returns an invalid value instead of allocating an embedded pointer to that field.
func navigateToVariantTarget(root reflect.Value, path []string, variant types.Variant, rowIdx int, sliceRecords map[any]*SliceRecord, absent bool) (reflect.Value, error) {
	po := root
	for i := 1; i < len(path); i++ {
		if !po.IsValid() {
			return po, fmt.Errorf("invalid reflect value at path index %d", i)
		}

		switch po.Kind() {
		case reflect.Pointer:
			if po.IsNil() {
				po.Set(reflect.New(po.Type().Elem()))
			}
			po = po.Elem()
			i--
			continue

		case reflect.Slice:
			row, err := variantSliceRow(po, rowIdx, i, sliceRecords)
			if err != nil {
				return po, err
			}
			po = row
			i--
			continue

		case reflect.Struct:
			field, err := variantStructField(po, path, i, absent)
			if err != nil || !field.IsValid() {
				return field, err
			}
			po = field

		case reflect.Interface:
			if po.IsNil() {
				if i == len(path)-1 {
					// The VARIANT goes into this interface whole, so the interface must take a types.Variant.
					if !variantType.AssignableTo(po.Type()) {
						return po, fmt.Errorf("VARIANT value of type %v does not implement %v at path index %d", variantType, po.Type(), i)
					}
					po.Set(reflect.ValueOf(variant))
					return po, nil
				}
				return po, fmt.Errorf("cannot navigate through nil interface at path index %d", i)
			}
			po = po.Elem()
			i--
			continue

		default:
			return po, fmt.Errorf("unexpected kind %v at path index %d", po.Kind(), i)
		}
	}
	return po, nil
}

// variantStructField returns the field of po named path[i], or an invalid value for an absent last field behind a nil embedded pointer.
func variantStructField(po reflect.Value, path []string, i int, absent bool) (reflect.Value, error) {
	f, ok := po.Type().FieldByName(path[i])
	if !ok {
		return po, fmt.Errorf("field %q not found at path index %d", path[i], i)
	}
	field, err := fieldByIndex(po, f.Index, !absent || i < len(path)-1)
	if err != nil {
		return po, fmt.Errorf("field %q: %w", path[i], err)
	}
	return field, nil
}

// setVariantValue navigates the struct path and sets a variant value at the specified location.
func setVariantValue(root reflect.Value, path []string, variant types.Variant, rowIdx int, sliceRecords map[any]*SliceRecord) error {
	po, err := navigateToVariantTarget(root, path, variant, rowIdx, sliceRecords, false)
	if err != nil {
		return fmt.Errorf("navigate variant target: %w", err)
	}

	return assignVariantToTarget(po, variant)
}
