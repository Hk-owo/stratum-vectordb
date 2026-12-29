// Package testutil contains fixtures shared by Stratum test packages.
package testutil

import (
	"testing"

	"go.uber.org/zap/zaptest/observer"
)

// LogFields returns the first matching structured log, with the observed
// messages in the failure report if the event never occurred.
func LogFields(t testing.TB, logs *observer.ObservedLogs, message string) map[string]any {
	t.Helper()
	var seen []string
	for _, entry := range logs.All() {
		if entry.Message == message {
			return entry.ContextMap()
		}
		seen = append(seen, entry.Message)
	}
	t.Fatalf("missing log %q, got %v", message, seen)
	return nil
}
