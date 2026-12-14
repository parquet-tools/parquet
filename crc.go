package parquet

import (
	ireader "github.com/parquet-tools/parquet/internal/reader"
)

// CRCMode controls page CRC32 validation when reading Parquet files.
type CRCMode int

const (
	// CRCIgnore skips CRC validation (default).
	CRCIgnore CRCMode = CRCMode(ireader.CRCIgnore)
	// CRCAuto validates CRC when present in the page header and skips when absent.
	CRCAuto CRCMode = CRCMode(ireader.CRCAuto)
	// CRCStrict requires a valid CRC on every page.
	CRCStrict CRCMode = CRCMode(ireader.CRCStrict)
)
