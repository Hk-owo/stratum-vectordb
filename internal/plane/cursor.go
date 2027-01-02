// Local version landing notifications and in-memory state projection.
//
// Durable version possession lives atomically in PebbleDB (versiondoc.CommitStore).
// This file keeps only the lightweight in-memory notifications that inform
// nodestate and the reverse-deletion dirty flag when versions land or are dropped.

package plane

import (
	"go.uber.org/zap"
)

func (d *LocalDataPlane) advanceLocalVersion(kbID string, versionID int64) {
	d.noteHoldingsChanged()
	d.state.Advance(kbID, versionID)
}

func (d *LocalDataPlane) noteHoldingsChanged() {
	d.versionMu.Lock()
	d.deletedReconcileDirty = true
	d.versionMu.Unlock()
}

func (d *LocalDataPlane) dataLanded(kbID string, versionID int64) {
	d.noteDataLanded(kbID, versionID)
	d.advanceLocalVersion(kbID, versionID)
}

func (d *LocalDataPlane) cursorStepsPast(kbID string, versionID int64) {
	d.noteVersionDropped(kbID, versionID)
	d.advanceLocalVersion(kbID, versionID)
}

func (d *LocalDataPlane) noteDataLanded(kbID string, versionID int64) {
	if err := d.state.DataLanded(kbID, versionID); err != nil {
		d.logger.Warn("plane: node state: landing not recorded",
			zap.String("kb_id", kbID), zap.Int64("version_id", versionID), zap.Error(err))
	}
}

func (d *LocalDataPlane) noteVersionDropped(kbID string, versionID int64) {
	d.state.VersionDropped(kbID, versionID)
}

func (d *LocalDataPlane) AnnounceVersion(kbID string, versionID int64) {
	d.state.Announce(kbID, versionID)
}

func (d *LocalDataPlane) markVersionsHandled(kbID string, from, to int64) {
	d.state.MarkHandled(kbID, from, to)
}

// MarkVersionContiguous implements sync.LocalVersionAdvancer: notifies the
// in-memory state machine that versionID's data landed on this node.
func (d *LocalDataPlane) MarkVersionContiguous(kbID string, versionID int64) {
	d.dataLanded(kbID, versionID)
}

// LocalVersionOf reports this node's highest locally known version for kbID.
func (d *LocalDataPlane) LocalVersionOf(kbID string) int64 {
	return d.localVersionOf(kbID)
}

func (d *LocalDataPlane) localVersionOf(kbID string) int64 {
	return d.state.Cursor(kbID)
}

// DataVersionsSnapshot returns a snapshot of the highest locally known version
// per knowledge base for LagCatchup's tail comparison.
func (d *LocalDataPlane) DataVersionsSnapshot() map[string]int64 {
	return d.state.Cursors()
}
