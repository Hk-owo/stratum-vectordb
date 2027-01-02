package plane

import (
	"context"
	"fmt"
)

// WALCompactor is the pure local crash-recovery compaction capability a WAL
// exposes: drop already-committed transactions and completed delete flows while
// retaining all uncommitted/in-flight records.
type WALCompactor interface {
	Compact(ctx context.Context) error
}

// ReclaimChanges compacts this node's local WAL by dropping already-committed
// transactions. Because peer replication uses content-addressed manifest/diff
// pull rather than cross-node WAL delta replay, compaction is strictly local
// and never blocked by slow or unreachable peers.
func (d *LocalDataPlane) ReclaimChanges(ctx context.Context) error {
	compactor, ok := d.wal.(WALCompactor)
	if !ok {
		return nil
	}
	if err := compactor.Compact(ctx); err != nil {
		return fmt.Errorf("plane: compact local WAL: %w", err)
	}
	return nil
}
