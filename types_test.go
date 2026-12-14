package parquet_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
)

func TestReexportedTypeHelpers(t *testing.T) {
	ts := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	raw := parquet.TimeToINT96(ts)
	got, err := parquet.DecodeINT96(raw)
	require.NoError(t, err)
	require.True(t, ts.Equal(got))

	dec := parquet.StrIntToBinary("12345", "BigEndian", 4, true)
	require.Equal(t, "123.45", parquet.FormatDecimalBytes(dec, 9, 2))

	iv := parquet.StrIntToBinary("1", "LittleEndian", 12, false)
	require.NotEmpty(t, parquet.FormatInterval(iv))
}
