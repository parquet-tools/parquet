package common

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestToPtr(t *testing.T) {
	testCases := map[string]struct {
		val any
	}{
		"bool":    {true},
		"int32":   {int32(1)},
		"int64":   {int64(1)},
		"string":  {"012345678901"},
		"float32": {float32(0.1)},
		"float64": {float64(0.1)},
		"slice":   {[]int32{1, 2, 3}},
		"map":     {map[string]int32{"a": 1, "b": 2, "c": 3}},
		"struct": {
			struct {
				id   uint64
				name string
			}{123, "abc"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ptr := ToPtr(tc.val)
			require.NotNil(t, ptr)
			require.Equal(t, tc.val, *ptr)
		})
	}
}

func TestIsNil(t *testing.T) {
	var nilPtr *strings.Builder
	var nilMap map[string]int
	var nilSlice []byte
	var nilFunc func()
	var nilChan chan int
	var nilIface error
	testCases := map[string]struct {
		value any
		want  bool
	}{
		"untyped-nil":   {value: nil, want: true},
		"nil-pointer":   {value: nilPtr, want: true},
		"nil-map":       {value: nilMap, want: true},
		"nil-slice":     {value: nilSlice, want: true},
		"nil-func":      {value: nilFunc, want: true},
		"nil-chan":      {value: nilChan, want: true},
		"nil-interface": {value: nilIface, want: true},
		"pointer":       {value: &strings.Builder{}, want: false},
		"empty-slice":   {value: []byte{}, want: false},
		"struct":        {value: struct{}{}, want: false},
		"int":           {value: 0, want: false},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, IsNil(tc.value))
		})
	}
}
