package store

import (
	"fmt"
	"strings"
)

// Key segments are separated by ':'. A segment that comes from outside the
// program (an external id, a tag, a file name) may itself contain ':', which
// would shift every segment after it and could make one key a prefix of an
// unrelated one. EscapeKeySegment makes any string safe to use as one
// segment, and JoinKey and SplitKey build and read keys made of such
// segments.
//
// The escape is '%' followed by two upper-case hex digits, applied to '%'
// and ':' only, so a segment without either is unchanged and existing keys
// keep their layout. Escaping does not keep the sort order of segments
// that contain '%' or ':' relative to others; order-sensitive segments
// (timestamps, sequence numbers) should be fixed-width digits, which never
// need escaping.

const keySeparator = ':'

// EscapeKeySegment returns s with '%' and ':' escaped, so the result
// contains no ':'.
func EscapeKeySegment(s string) string {
	if !strings.ContainsAny(s, "%:") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 8)
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '%':
			b.WriteString("%25")
		case ':':
			b.WriteString("%3A")
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// UnescapeKeySegment reverses EscapeKeySegment. It fails on a '%' not
// followed by two hex digits and on a bare ':', which an escaped segment
// cannot contain.
func UnescapeKeySegment(s string) (string, error) {
	if !strings.ContainsAny(s, "%:") {
		return s, nil
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '%':
			if i+2 >= len(s) {
				return "", fmt.Errorf("store: truncated escape in key segment %q", s)
			}
			hi, ok1 := unhex(s[i+1])
			lo, ok2 := unhex(s[i+2])
			if !ok1 || !ok2 {
				return "", fmt.Errorf("store: invalid escape in key segment %q", s)
			}
			b.WriteByte(hi<<4 | lo)
			i += 2
		case keySeparator:
			return "", fmt.Errorf("store: unescaped ':' in key segment %q", s)
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}

// JoinKey escapes each segment and joins them with ':'.
// JoinKey("acct", "tag", "a:b") is "acct:tag:a%3Ab".
func JoinKey(segments ...string) string {
	var b strings.Builder
	for i, s := range segments {
		if i > 0 {
			b.WriteByte(keySeparator)
		}
		b.WriteString(EscapeKeySegment(s))
	}
	return b.String()
}

// SplitKey splits key on ':' and unescapes each segment; it reverses
// JoinKey.
func SplitKey(key string) ([]string, error) {
	parts := strings.Split(key, string(keySeparator))
	for i, p := range parts {
		s, err := UnescapeKeySegment(p)
		if err != nil {
			return nil, err
		}
		parts[i] = s
	}
	return parts, nil
}

func unhex(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	case 'A' <= c && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}
