package columnpath

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPathString(t *testing.T) {
	for _, tc := range []struct {
		path Path
		want string
	}{
		{nil, ""},
		{Path{"a", "b"}, "a.b"},
		{Path{"a.b"}, `"a.b"`},
		{Path{"a\x01b"}, `"a\x01b"`},
	} {
		require.Equal(t, tc.want, tc.path.String())
	}
}

func TestKey(t *testing.T) {
	// Paths that a joined or dotted spelling would merge keep distinct keys.
	paths := []Path{nil, {""}, {"", ""}, {"a"}, {"a", "b"}, {"a.b"}, {"a\x01b"}, {"a:b"}, {"1:a"}, {"1:a", "b"}, {"1:a1:b"}}
	keys := make(map[string]Path, len(paths))
	for _, path := range paths {
		key := Key(path)
		require.NotContains(t, keys, key, "%q shares a key with %q", path, keys[key])
		keys[key] = path
	}
	require.Equal(t, "1:a1:b", Key(Path{"a", "b"}))
	require.Equal(t, Key(Path{}), Key(nil))
}

func TestFormat(t *testing.T) {
	for _, tc := range []struct {
		parts []string
		want  string
	}{
		{nil, ""},
		{[]string{""}, `""`},
		{[]string{"first name"}, `"first name"`},
		{[]string{" x\tid "}, `" x\tid "`},
		{[]string{"a\nb"}, `"a\nb"`},
		{[]string{"a\x00b"}, `"a\x00b"`},
		{[]string{"a\u2028b"}, `"a\u2028b"`},
		{[]string{"a\xffb"}, `"a\xffb"`},
		{[]string{"部門", "café", "�"}, "部門.café.�"},
		{[]string{"", "a.b", "", ""}, `""."a.b"."".""`},
		{[]string{"customer", "field.id", "value"}, `customer."field.id".value`},
		{[]string{`"a.b"`}, `"\"a.b\""`},
		{[]string{`a\b`}, `"a\\b"`},
		{[]string{"root", "column"}, "root.column"},
	} {
		require.Equal(t, tc.want, Format(tc.parts))
	}
}
