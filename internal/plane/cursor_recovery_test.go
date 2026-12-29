package plane

import (
	"context"
	"errors"
	"fmt"
	"testing"

	stratinternalsync "stratum/internal/sync"
	"stratum/internal/types"
)

// TestLocalDataPlane_RecoverLocalCursors pins the fix for the restart hole the
// 3+3 stress run found (TestT4_QueryLatency): the contiguous cursor lives in
// memory (§7.8), so a restarted storage node answers "0" for every knowledge
// base while its disk still holds the data — and the station's freshness check
// (§9.3(2)) then refuses every query routed to it with "local history reaches
// version 0, below the required N".
//
// The knowledge base here is the ordinary shape: an initial version with no
// document set (and therefore no artifact — the index manager answers "version
// has no chunks; nothing to build"), followed by versions whose artifacts are
// on this node. The recovery must walk past the empty version, not stop at it.
func TestLocalDataPlane_RecoverLocalCursors(t *testing.T) {
	empty := stratinternalsync.ComputeDocIDSetHash(nil)
	const kbID = "kb-restart"

	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		IndexManager: &stubIndexStore{exists: map[int64]bool{11: true, 12: true, 13: true}},
	})
	meta := &stubMeta{
		kbs: []types.KnowledgeBaseMeta{{KBID: kbID}},
		versions: map[string][]types.VersionMeta{kbID: {
			{KBID: kbID, VersionID: 10, DocIDSetHash: empty},
			{KBID: kbID, VersionID: 11, DocIDSetHash: "h11"},
			{KBID: kbID, VersionID: 12, DocIDSetHash: "h12"},
			{KBID: kbID, VersionID: 13, DocIDSetHash: "h13"},
		}},
	}

	if err := dp.RecoverLocalCursors(context.Background(), meta); err != nil {
		t.Fatalf("RecoverLocalCursors: %v", err)
	}
	if got := dp.LocalVersionOf(kbID); got != 13 {
		t.Fatalf("cursor = %d, want 13 — every version's data is on this node", got)
	}
}

// Recovery may advance only across a contiguous prefix of local evidence.
// A committed empty digest is evidence; a missing digest or index status alone is not.
func TestLocalDataPlane_CursorEvidence(t *testing.T) {
	empty := func(id int64) types.VersionMeta {
		return types.VersionMeta{VersionID: id, DocIDSetHash: types.EmptyDocIDSetHash, DataStatus: types.DataStatusDurable}
	}
	docs := func(id int64) types.VersionMeta {
		return types.VersionMeta{VersionID: id, DocIDSetHash: fmt.Sprintf("h%d", id)}
	}
	for _, tc := range []struct {
		name          string
		versions      []types.VersionMeta
		artifacts     []int64
		initial, want int64
	}{
		{"gap_before_local_artifact", []types.VersionMeta{empty(20), docs(21), docs(22), docs(23)}, []int64{21, 23}, 0, 21},
		{"no_evidence", []types.VersionMeta{docs(31)}, nil, 0, 0},
		{"never_rewind", []types.VersionMeta{docs(41), docs(42)}, []int64{41}, 44, 44},
		{"empty_root", []types.VersionMeta{empty(60), docs(61), docs(62)}, []int64{61, 62}, 0, 62},
		{"empty_kb", []types.VersionMeta{empty(71), empty(72)}, nil, 0, 72},
		{"missing_digest", []types.VersionMeta{empty(10), {VersionID: 11, DataStatus: types.DataStatusDurable}}, []int64{10}, 0, 10},
		{"ready_without_data", []types.VersionMeta{{VersionID: 80, IndexStatus: types.IndexStatusReady}, {VersionID: 81, IndexStatus: types.IndexStatusReady}}, nil, 0, 0},
		{"pending", []types.VersionMeta{{VersionID: 71, IndexStatus: types.IndexStatusPending}, {VersionID: 72, IndexStatus: types.IndexStatusPending}}, nil, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const kb = "kb"
			index := &stubIndexStore{exists: map[int64]bool{}}
			for _, id := range tc.artifacts {
				index.exists[id] = true
			}
			for i := range tc.versions {
				tc.versions[i].KBID = kb
			}
			dp := NewLocalDataPlane(LocalDataPlaneConfig{IndexManager: index})
			if tc.initial > 0 {
				dp.MarkVersionContiguous(kb, tc.initial)
			}
			meta := &stubMeta{kbs: []types.KnowledgeBaseMeta{{KBID: kb}}, versions: map[string][]types.VersionMeta{kb: tc.versions}}
			if err := dp.RecoverLocalCursors(t.Context(), meta); err != nil {
				t.Fatal(err)
			}
			if got := dp.LocalVersionOf(kb); got != tc.want {
				t.Fatalf("cursor = %d, want %d, artifacts %v", got, tc.want, tc.artifacts)
			}
		})
	}
}

// TestLocalDataPlane_RecoverLocalCursors_SurvivesMetadataFailures pins the
// startup-path contract: a control layer that cannot be reached must not take
// the node down, and a per-KB failure must not stop the other knowledge bases
// from being recovered.
func TestLocalDataPlane_RecoverLocalCursors_SurvivesMetadataFailures(t *testing.T) {
	const kbID = "kb-ok"

	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		IndexManager: &stubIndexStore{exists: map[int64]bool{51: true}},
	})

	if err := dp.RecoverLocalCursors(context.Background(), nil); err != nil {
		t.Fatalf("nil metadata must be a no-op, got %v", err)
	}

	errMeta := &stubMeta{listErr: errors.New("control layer unreachable")}
	if err := dp.RecoverLocalCursors(context.Background(), errMeta); err == nil {
		t.Fatal("listing knowledge bases failing must surface as an error the caller can log")
	}
	if got := dp.LocalVersionOf(kbID); got != 0 {
		t.Fatalf("cursor = %d, want 0 — a failed list must not be read as a successful recovery", got)
	}
}

type partialMetadata struct{ *stubMeta }

func (m partialMetadata) ListVersions(ctx context.Context, kb string) ([]types.VersionMeta, error) {
	if kb == "unavailable" {
		return nil, errors.New("metadata unavailable")
	}
	return m.stubMeta.ListVersions(ctx, kb)
}

func TestLocalDataPlane_CursorRecoveryIsolatesMetadataFailure(t *testing.T) {
	meta := partialMetadata{&stubMeta{
		kbs: []types.KnowledgeBaseMeta{{KBID: "unavailable"}, {KBID: "healthy"}},
		versions: map[string][]types.VersionMeta{"healthy": {
			{KBID: "healthy", VersionID: 9, DocIDSetHash: "nine"},
			{KBID: "healthy", VersionID: 4, DocIDSetHash: "four"},
		}},
	}}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{IndexManager: &stubIndexStore{exists: map[int64]bool{4: true, 9: true}}})
	if err := dp.RecoverLocalCursors(t.Context(), meta); err != nil {
		t.Fatal(err)
	}
	if failed, healthy := dp.LocalVersionOf("unavailable"), dp.LocalVersionOf("healthy"); failed != 0 || healthy != 9 {
		t.Fatalf("unavailable/healthy cursors = %d/%d, want 0/9", failed, healthy)
	}
}
