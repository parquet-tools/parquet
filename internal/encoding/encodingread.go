package encoding

import (
	"fmt"
)

// maxAllowedCount caps slice allocations at the spec's i32 num_values, which also holds on 32-bit
// builds and defends against corrupt counts such as CVE-2021-41561.
const maxAllowedCount = uint64(2147483647) // 2^31 - 1 (max int32)

// validateCount checks if a count value is reasonable for slice allocation
func validateCount(cnt uint64) error {
	// Check if cnt is larger than maxAllowedCount (max int32 per Parquet spec)
	// This prevents panics from makeslice and defends against corrupted/malicious files
	if cnt > maxAllowedCount {
		return fmt.Errorf("invalid count: %d (exceeds maximum allowed: %d)", cnt, maxAllowedCount)
	}
	return nil
}
