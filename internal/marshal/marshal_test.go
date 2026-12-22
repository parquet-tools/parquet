package marshal

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/internal/schema"
)

func TestNodePool(t *testing.T) {
	pool := newNodePool(1)
	first := pool.get()
	first.Val = reflect.ValueOf("row")
	// A pool grows past its initial size, and a reset hands out the same nodes again, emptied.
	second := pool.get()
	require.NotSame(t, first, second)
	pool.reset()
	require.Same(t, first, pool.get())
	require.Same(t, second, pool.get())
	require.Equal(t, jsonNode{}, *first)
}

func TestIsGroup(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=g, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=x, type=INT32"}]}]}`)
	require.NoError(t, err)
	empty, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[]}`)
	require.NoError(t, err)
	require.True(t, isGroup(sh, 0))
	require.True(t, isGroup(sh, 1))
	require.False(t, isGroup(sh, 2))
	// The root is a group even with no columns.
	require.True(t, isGroup(empty, 0))
}
