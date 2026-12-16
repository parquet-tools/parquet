package types

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/parquet-tools/parquet/format"
)

// timestampTime preserves the wall-clock fields of an unadjusted timestamp in UTC.
func timestampTime(t time.Time, adjustedToUTC bool) time.Time {
	if adjustedToUTC {
		return t
	}
	// Shifting by the offset avoids narrowing very large years to int on 32-bit systems.
	_, offset := t.Zone()
	const maxOffsetSeconds = math.MaxInt64 / int64(time.Second)
	if int64(offset) < -maxOffsetSeconds || int64(offset) > maxOffsetSeconds {
		// FixedZone accepts offsets wider than a Duration on 64-bit systems.
		year, month, day := t.Date()
		hour, minute, second := t.Clock()
		return time.Date(year, month, day, hour, minute, second, t.Nanosecond(), time.UTC)
	}
	return t.UTC().Add(time.Duration(offset) * time.Second)
}

const localTimestampLayout = "2006-01-02T15:04:05"

func formatTimestamp(t time.Time, layout string, adjustedToUTC bool) string {
	if adjustedToUTC {
		layout += "Z"
	}
	return t.Format(layout)
}

// The last tick includes every fraction that rounds down to MaxInt64.
var (
	minMillisecondTime = time.UnixMilli(math.MinInt64)
	maxMillisecondTime = time.UnixMilli(math.MaxInt64).Add(time.Millisecond - time.Nanosecond)
	minMicrosecondTime = time.UnixMicro(math.MinInt64)
	maxMicrosecondTime = time.UnixMicro(math.MaxInt64).Add(time.Microsecond - time.Nanosecond)
	minNanosecondTime  = time.Unix(0, math.MinInt64)
	maxNanosecondTime  = time.Unix(0, math.MaxInt64)
)

// TimeToTIMESTAMP_MILLIS encodes the instant if adjustedToUTC or the wall clock otherwise, wrapping strconv.ErrRange on overflow.
func TimeToTIMESTAMP_MILLIS(t time.Time, adjustedToUTC bool) (int64, error) {
	t = timestampTime(t, adjustedToUTC)
	if t.Before(minMillisecondTime) || t.After(maxMillisecondTime) {
		return 0, fmt.Errorf("TIMESTAMP_MILLIS %s: %w", t, strconv.ErrRange)
	}
	return t.UnixMilli(), nil
}

// TIMESTAMP_MILLISToTime returns the instant or local wall-clock fields using time.UTC for both.
func TIMESTAMP_MILLISToTime(millis int64, _ bool) time.Time {
	return time.UnixMilli(millis).UTC()
}

// TIMESTAMP_MILLISToISO8601 formats the timestamp with a Z suffix only when adjustedToUTC is true.
func TIMESTAMP_MILLISToISO8601(millis int64, adjustedToUTC bool) string {
	return formatTimestamp(TIMESTAMP_MILLISToTime(millis, adjustedToUTC), localTimestampLayout+".000", adjustedToUTC)
}

// TimeToTIMESTAMP_MICROS encodes the instant if adjustedToUTC or the wall clock otherwise, wrapping strconv.ErrRange on overflow.
func TimeToTIMESTAMP_MICROS(t time.Time, adjustedToUTC bool) (int64, error) {
	t = timestampTime(t, adjustedToUTC)
	if t.Before(minMicrosecondTime) || t.After(maxMicrosecondTime) {
		return 0, fmt.Errorf("TIMESTAMP_MICROS %s: %w", t, strconv.ErrRange)
	}
	return t.UnixMicro(), nil
}

// TIMESTAMP_MICROSToTime returns the instant or local wall-clock fields using time.UTC for both.
func TIMESTAMP_MICROSToTime(micros int64, _ bool) time.Time {
	return time.UnixMicro(micros).UTC()
}

// TIMESTAMP_MICROSToISO8601 formats the timestamp with a Z suffix only when adjustedToUTC is true.
func TIMESTAMP_MICROSToISO8601(micros int64, adjustedToUTC bool) string {
	return formatTimestamp(TIMESTAMP_MICROSToTime(micros, adjustedToUTC), localTimestampLayout+".000000", adjustedToUTC)
}

// TimeToTIMESTAMP_NANOS encodes the instant if adjustedToUTC or the wall clock otherwise, wrapping strconv.ErrRange on overflow.
func TimeToTIMESTAMP_NANOS(t time.Time, adjustedToUTC bool) (int64, error) {
	t = timestampTime(t, adjustedToUTC)
	if t.Before(minNanosecondTime) || t.After(maxNanosecondTime) {
		return 0, fmt.Errorf("TIMESTAMP_NANOS %s: %w", t, strconv.ErrRange)
	}
	return t.UnixNano(), nil
}

// TIMESTAMP_NANOSToTime returns the instant or local wall-clock fields using time.UTC for both.
func TIMESTAMP_NANOSToTime(nanos int64, _ bool) time.Time {
	return time.Unix(0, nanos).UTC()
}

// TIMESTAMP_NANOSToISO8601 formats the timestamp with a Z suffix only when adjustedToUTC is true.
func TIMESTAMP_NANOSToISO8601(nanos int64, adjustedToUTC bool) string {
	return formatTimestamp(TIMESTAMP_NANOSToTime(nanos, adjustedToUTC), localTimestampLayout+".000000000", adjustedToUTC)
}

// ConvertTimestampValue handles timestamp conversion to ISO8601 format.
func ConvertTimestampValue(val any, convertedType format.ConvertedType) any {
	if val == nil {
		return nil
	}

	switch convertedType {
	case format.ConvertedType_TIMESTAMP_MILLIS:
		if v, ok := valueInt64(val); ok {
			return TIMESTAMP_MILLISToISO8601(v, true)
		}
	case format.ConvertedType_TIMESTAMP_MICROS:
		if v, ok := valueInt64(val); ok {
			return TIMESTAMP_MICROSToISO8601(v, true)
		}
	}

	return val
}

func convertTimestampLogicalValue(val any, timestamp *format.TimestampType) any {
	if val == nil || timestamp == nil {
		return nil
	}

	v, ok := valueInt64(val)
	if !ok {
		return val
	}

	adjustedToUTC := timestamp.IsAdjustedToUTC
	if timestamp.Unit != nil {
		if timestamp.Unit.IsSetMILLIS() {
			return TIMESTAMP_MILLISToISO8601(v, adjustedToUTC)
		}
		if timestamp.Unit.IsSetMICROS() {
			return TIMESTAMP_MICROSToISO8601(v, adjustedToUTC)
		}
		if timestamp.Unit.IsSetNANOS() {
			return TIMESTAMP_NANOSToISO8601(v, adjustedToUTC)
		}
	}

	return TIMESTAMP_MILLISToISO8601(v, adjustedToUTC)
}

// hasTimestampUnit reports whether the annotation names a unit this package can read. A
// thrift union naming an unknown member decodes with no field set, saying as little as nil.
func hasTimestampUnit(ts *format.TimestampType) bool {
	return ts != nil && ts.Unit != nil &&
		(ts.Unit.IsSetMILLIS() || ts.Unit.IsSetMICROS() || ts.Unit.IsSetNANOS())
}

// timestampLabel names a TIMESTAMP by its unit, so both spellings report alike.
func timestampLabel(ts *format.TimestampType) string {
	switch {
	case ts.Unit.IsSetNANOS():
		return "TIMESTAMP_NANOS"
	case ts.Unit.IsSetMICROS():
		return "TIMESTAMP_MICROS"
	case ts.Unit.IsSetMILLIS():
		return "TIMESTAMP_MILLIS"
	}
	return "TIMESTAMP"
}

func strToTimestampLogical(s string, ts *format.TimestampType) (any, error) {
	if hasTimestampUnit(ts) {
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			// A zone-less text has no offset to apply, so a UTC-adjusted column takes it as UTC.
			t, err = time.Parse(localTimestampLayout, s)
		}
		if err == nil {
			switch {
			case ts.Unit.IsSetNANOS():
				nanos, err := TimeToTIMESTAMP_NANOS(t, ts.IsAdjustedToUTC)
				if err != nil {
					return nil, fmt.Errorf("TIMESTAMP_NANOS %q is outside the range a nanosecond count can hold: %w", s, err)
				}
				return nanos, nil
			case ts.Unit.IsSetMICROS():
				return TimeToTIMESTAMP_MICROS(t, ts.IsAdjustedToUTC)
			case ts.Unit.IsSetMILLIS():
				return TimeToTIMESTAMP_MILLIS(t, ts.IsAdjustedToUTC)
			}
		}
		return strToTickCount(s, timestampLabel(ts))
	}
	return nil, fmt.Errorf("timestamp unit not set")
}
