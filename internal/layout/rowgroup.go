package layout

import (
	"github.com/parquet-tools/parquet/format"
)

// RowGroup stores the RowGroup in parquet file
type RowGroup struct {
	Chunks         []*Chunk
	RowGroupHeader *format.RowGroup
}

// Create a RowGroup
func NewRowGroup() *RowGroup {
	rowGroup := new(RowGroup)
	rowGroup.RowGroupHeader = format.NewRowGroup()
	return rowGroup
}
