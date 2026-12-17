package writer

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/parquet-tools/parquet/internal/perr"

	"github.com/stretchr/testify/require"
)

func TestWriterOptionIsOpaque(t *testing.T) {
	t.Parallel()

	optionType := reflect.TypeOf((*WriterOption)(nil)).Elem()
	require.NotEqual(t, reflect.Func, optionType.Kind())
}

func TestWithCreatedBy(t *testing.T) {
	for _, tc := range []struct {
		value   string
		wantErr error
	}{
		{"app version 1.0", nil}, {"", perr.ErrInvalidOption}, {"\xff", perr.ErrInvalidOption},
	} {
		var out bytes.Buffer
		var pw ParquetWriter
		err := pw.initBase(t.Context(), &out, WithCreatedBy(tc.value))
		require.ErrorIs(t, err, tc.wantErr)
		if err == nil {
			require.Equal(t, tc.value, pw.createdBy)
		}
	}
}
