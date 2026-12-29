package corpus

import (
	"testing"
	"unicode/utf8"
)

func TestDocument(t *testing.T) {
	seen := map[string]bool{}
	total := 0
	for i := range 1000 {
		s := Document(0, i, 1000)
		if seen[s] || s != Document(0, i, 1000) || s == Document(1, i, 1000) || !utf8.ValidString(s) {
			t.Fatalf("invalid or repeated document %d", i)
		}
		total += utf8.RuneCountInString(s)
		seen[s] = true
	}
	if total != 1000000 {
		t.Fatalf("unexpected corpus length %d", total)
	}
}
