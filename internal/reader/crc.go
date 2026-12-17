package reader

// CRCMode controls CRC validation behavior when reading pages.
type CRCMode int32

const (
	// CRCIgnore skips all CRC validation (default, backward compatible).
	CRCIgnore CRCMode = iota
	// CRCAuto validates CRC when present in page header, passes when absent.
	CRCAuto
	// CRCStrict requires CRC on every page and validates it.
	CRCStrict
)
