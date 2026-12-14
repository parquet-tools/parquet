package perr

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTaggedErrors(t *testing.T) {
	require.Nil(t, Wrap(ErrInvalidFile, nil))

	cause := context.Canceled
	wrapped := Wrap(ErrInvalidFile, cause)
	require.Equal(t, cause.Error(), wrapped.Error())
	require.ErrorIs(t, wrapped, ErrInvalidFile)
	require.ErrorIs(t, wrapped, context.Canceled)
	require.NotErrorIs(t, wrapped, ErrUnsupported)

	formatted := Errorf(ErrSchemaMismatch, "bad col %s: %w", "id", cause)
	require.Equal(t, "bad col id: context canceled", formatted.Error())
	require.ErrorIs(t, formatted, ErrSchemaMismatch)
	require.ErrorIs(t, formatted, context.Canceled)

	re := &RowError{Row: 7, Err: cause}
	require.Equal(t, "row 7: context canceled", re.Error())
	require.ErrorIs(t, re, context.Canceled)
}
