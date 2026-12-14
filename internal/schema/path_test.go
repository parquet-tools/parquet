package schema

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPathToStrAndStrToPath(t *testing.T) {
	path := []string{"root", "nested", "col"}
	joined := PathToStr(path)
	require.Equal(t, "root"+PathDelimiter+"nested"+PathDelimiter+"col", joined)
	require.Equal(t, path, StrToPath(joined))
}
