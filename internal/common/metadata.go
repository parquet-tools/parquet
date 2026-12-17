package common

import "reflect"

// CloneMetadata copies acyclic Parquet metadata made of exported fields, pointers, slices and scalars.
func CloneMetadata[T any](src T) T {
	dst := src
	detachMetadata(reflect.ValueOf(&dst).Elem())
	return dst
}

// Thrift metadata has bounded nesting even for deeply nested schemas, which are flat lists.
func detachMetadata(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		p := reflect.New(v.Type().Elem())
		p.Elem().Set(v.Elem())
		detachMetadata(p.Elem())
		v.Set(p)
	case reflect.Slice:
		if v.IsNil() {
			return
		}
		s := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		reflect.Copy(s, v)
		switch v.Type().Elem().Kind() {
		case reflect.Pointer, reflect.Struct, reflect.Slice:
			for i := range s.Len() {
				detachMetadata(s.Index(i))
			}
		}
		v.Set(s)
	case reflect.Struct:
		for i := range v.NumField() {
			detachMetadata(v.Field(i))
		}
	}
}
