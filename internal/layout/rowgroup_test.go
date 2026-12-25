package layout

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewRowGroup(t *testing.T) {
	rowGroup := NewRowGroup()
	require.NotNil(t, rowGroup)
	// Chunks slice is not initialized by NewRowGroup - it's nil initially
	require.NotNil(t, rowGroup.RowGroupHeader)
}
