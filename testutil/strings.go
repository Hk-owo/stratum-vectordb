package testutil

import (
	"slices"
	"testing"
)

// EqualStrings ignores order but checks multiplicity and leaves inputs intact.
func EqualStrings(t testing.TB, got, want []string) {
	t.Helper()
	g, w := slices.Clone(got), slices.Clone(want)
	slices.Sort(g)
	slices.Sort(w)
	if !slices.Equal(g, w) {
		t.Fatalf("got %q, want %q (any order)", g, w)
	}
}
