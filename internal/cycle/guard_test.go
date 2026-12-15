package cycle

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGuardDetectsCycles(t *testing.T) {
	t.Run("map", func(t *testing.T) {
		m := map[string]any{}
		m["self"] = m
		var g Guard
		mv := reflect.ValueOf(m)
		var err error
		for range trackingThreshold + 2 {
			if err = g.Enter(mv); err != nil {
				break
			}
		}
		require.True(t, IsCycle(err))
		require.Contains(t, err.Error(), "encountered a cycle via")
	})

	t.Run("slice", func(t *testing.T) {
		s := make([]any, 1)
		s[0] = s
		var g Guard
		sv := reflect.ValueOf(s)
		var err error
		for range trackingThreshold + 2 {
			if err = g.Enter(sv); err != nil {
				break
			}
		}
		require.True(t, IsCycle(err))
	})

	t.Run("pointer_and_leave", func(t *testing.T) {
		var x int
		pv := reflect.ValueOf(&x)
		var g Guard
		for range trackingThreshold {
			require.NoError(t, g.Enter(pv))
		}
		require.NoError(t, g.Enter(pv))
		err := g.Enter(pv)
		require.True(t, IsCycle(err))
		require.True(t, IsCycle(fmt.Errorf("wrapped: %w", err)))
		require.False(t, IsCycle(fmt.Errorf("other")))

		g.Leave(pv)
		// After leaving, re-entering succeeds cleanly.
		require.NoError(t, g.Enter(pv))
		g.Leave(pv)
		for range trackingThreshold {
			g.Leave(pv)
		}
	})
}
