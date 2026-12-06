package store

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEscapeKeySegment(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"":            "",
		"plain":       "plain",
		"a:b":         "a%3Ab",
		"100%":        "100%25",
		"%3A":         "%253A",
		"::":          "%3A%3A",
		"mail/<id@x>": "mail/<id@x>",
		"über:straße": "über%3Astraße",
	}
	for in, want := range cases {
		got := EscapeKeySegment(in)
		assert.Equal(t, want, got, "escape %q", in)
		assert.NotContains(t, got, ":")
		back, err := UnescapeKeySegment(got)
		require.NoError(t, err)
		assert.Equal(t, in, back)
	}
}

func TestUnescapeKeySegmentRejectsMalformed(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"%", "%3", "%zz", "a:b", "x%3"} {
		_, err := UnescapeKeySegment(s)
		assert.Error(t, err, "unescape %q", s)
	}
	// Lower-case hex is accepted even though Escape writes upper case.
	s, err := UnescapeKeySegment("a%3ab")
	require.NoError(t, err)
	assert.Equal(t, "a:b", s)
}

func TestJoinAndSplitKey(t *testing.T) {
	t.Parallel()
	key := JoinKey("acct", "kg_tag", "work:urgent", "doc-1")
	assert.Equal(t, "acct:kg_tag:work%3Aurgent:doc-1", key)
	parts, err := SplitKey(key)
	require.NoError(t, err)
	assert.Equal(t, []string{"acct", "kg_tag", "work:urgent", "doc-1"}, parts)

	// A segment with ':' cannot make one key the prefix of another's segment.
	a := JoinKey("p", "x:y") + ":"
	b := JoinKey("p", "x", "y")
	assert.False(t, strings.HasPrefix(b, a))

	_, err = SplitKey("p:bad%")
	assert.Error(t, err)
}

func TestScopedKeyWithEscapedSegment(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	ext := EscapeKeySegment("notes/inbox:2026.md")
	require.NoError(t, store.PutScoped("acct", "kg_docsrc", ext, "doc-1"))
	var id string
	require.NoError(t, store.GetScoped("acct", "kg_docsrc", ext, &id))
	assert.Equal(t, "doc-1", id)
}
