package integration_test

import (
	"testing"
	"time"
)

// waitUntil polls cond every 50ms until it holds or the timeout passes.
func waitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Check the same document digest as the sync path, independently of index readiness.
func waitForVersionData(t *testing.T, n *realNode, kbID string, versionID int64, timeout time.Duration) {
	t.Helper()
	if !waitUntil(timeout, func() bool { return verifyFollowerPull(t.Context(), n, kbID, versionID) }) {
		docs, err := n.versionDoc.ListDocIDs(t.Context(), kbID, versionID)
		t.Fatalf("node %d never received %s v%d: %d docs, err %v", n.nodeID, kbID, versionID, len(docs), err)
	}
}
