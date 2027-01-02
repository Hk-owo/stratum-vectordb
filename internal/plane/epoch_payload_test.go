package plane

import (
	"context"
	"testing"

	"stratum/internal/types"
)

// A knowledge base absent from the report is left alone entirely,
// rather than promoted up to some implied boundary.
func TestLocalControlPlane_ReportEpoch_UnreportedKBIsUntouched(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {{KBID: "kb-1", VersionID: 7, DataStatus: types.DataStatusPending}},
		"kb-2": {{KBID: "kb-2", VersionID: 1, DataStatus: types.DataStatusPending}},
	}}
	cp := NewLocalControlPlane(meta)

	// Only kb-2 reports a cursor; kb-1 is absent, so its PENDING version must stay put.
	if err := cp.ReportEpoch(context.Background(), 0, map[string]int64{"kb-2": 1}); err != nil {
		t.Fatalf("ReportEpoch: %v", err)
	}
	if len(meta.dataDurableCalls) != 1 || meta.dataDurableCalls[0] != 1 {
		t.Fatalf("data-side promotions = %v, want only v1 (kb-2)", meta.dataDurableCalls)
	}
}

// §10.1b/§7.9: the data cursor promotes the DATA side for every PENDING version
// at or below the reported cursor. Reading a cursor as a range is safe because
// the chain is linear, and the storage layer reports the quorum MINIMUM of its
// replicas' cursors (§7.8) — so the failure mode is under-reporting, never a
// version promoted before its data really sits on a quorum.
func TestLocalControlPlane_ReportEpoch_DataCursorPromotesTheDataSide(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {
			{KBID: "kb-1", VersionID: 1},
			{KBID: "kb-1", VersionID: 2},
			{KBID: "kb-1", VersionID: 3},
		},
	}}
	cp := NewLocalControlPlane(meta)

	if err := cp.ReportEpoch(context.Background(), 0, map[string]int64{"kb-1": 2}); err != nil {
		t.Fatalf("ReportEpoch: %v", err)
	}
	if len(meta.dataDurableCalls) != 2 {
		t.Fatalf("data-side promotions = %v, want exactly v1 and v2 (the cursor reaches 2)", meta.dataDurableCalls)
	}
	for _, v := range meta.dataDurableCalls {
		if v > 2 {
			t.Errorf("promoted v%d, which is past the reported cursor", v)
		}
	}
}

// A version being deleted is skipped even when the cursor covers it. A delete
// flow reclaims the data BEFORE it removes the metadata (§10.6), so inside that
// window a cursor can sit above a version whose bytes are already gone — calling
// that durable would tell the cleanup path a version is alive when it is not.
func TestLocalControlPlane_ReportEpoch_DeletingVersionIsNotPromoted(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {
			{KBID: "kb-1", VersionID: 1},
			{KBID: "kb-1", VersionID: 2, Deleting: true},
			{KBID: "kb-1", VersionID: 3},
		},
	}}
	cp := NewLocalControlPlane(meta)

	if err := cp.ReportEpoch(context.Background(), 0, map[string]int64{"kb-1": 3}); err != nil {
		t.Fatalf("ReportEpoch: %v", err)
	}
	for _, v := range meta.dataDurableCalls {
		if v == 2 {
			t.Fatal("v2 is being deleted: its data is (or is about to be) gone, so it must not be recorded durable")
		}
	}
	if len(meta.dataDurableCalls) != 2 {
		t.Errorf("data-side promotions = %v, want v1 and v3 only", meta.dataDurableCalls)
	}
}

// A version the control layer already settled on the data side is not reported
// again: the startup report is a snapshot, and a version already DURABLE — or
// carrying a terminal data verdict — has nothing to learn from it.
func TestLocalControlPlane_ReportEpoch_SettledDataSideIsLeftAlone(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {
			{KBID: "kb-1", VersionID: 1, DataStatus: types.DataStatusDurable},
			{KBID: "kb-1", VersionID: 2, DataStatus: types.DataStatusFailedPermanent},
			{KBID: "kb-1", VersionID: 3}, // still PENDING: the only one to promote
		},
	}}
	cp := NewLocalControlPlane(meta)

	if err := cp.ReportEpoch(context.Background(), 0, map[string]int64{"kb-1": 3}); err != nil {
		t.Fatalf("ReportEpoch: %v", err)
	}
	if len(meta.dataDurableCalls) != 1 || meta.dataDurableCalls[0] != 3 {
		t.Fatalf("data-side promotions = %v, want only v3: the others are already settled", meta.dataDurableCalls)
	}
}
