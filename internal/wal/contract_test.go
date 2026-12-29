package wal

import (
	"context"
	"reflect"
	"slices"
	"testing"

	"stratum/internal/types"
)

func changesFixture(docID string) []types.DocChange {
	return []types.DocChange{{Op: types.ChangeOpAdd, DocID: docID, Content: docID + "-content"}}
}

// writeCommittedVersion appends a complete BEGIN/VERSION_ID/COMMIT triple, the
// shape a successful CreateVersion leaves behind.
func writeCommittedVersion(t *testing.T, w WAL, kbID string, parentVersionID, versionID int64) {
	t.Helper()
	ctx := context.Background()
	if err := w.WriteBegin(ctx, kbID, parentVersionID, changesFixture("doc")); err != nil {
		t.Fatalf("WriteBegin(v%d): %v", versionID, err)
	}
	if err := w.WriteVersionID(ctx, kbID, versionID); err != nil {
		t.Fatalf("WriteVersionID(v%d): %v", versionID, err)
	}
	if err := w.WriteCommit(ctx, versionID); err != nil {
		t.Fatalf("WriteCommit(v%d): %v", versionID, err)
	}
}

// Every case runs against both implementations. Reopen rebuilds the file
// index from disk. The mock has no persistent backing, so it keeps its state.
func TestWAL(t *testing.T) {
	for _, backend := range []string{"mock", "file"} {
		t.Run(backend, func(t *testing.T) {
			run := func(name string, check func(*testing.T, WAL, func() WAL)) {
				t.Helper()
				t.Run(name, func(t *testing.T) {
					if backend == "mock" {
						w := NewMockWAL()
						check(t, w, func() WAL { return w })
						return
					}
					path := tempWALPath(t)
					w := mustOpenFileWAL(t, path)
					t.Cleanup(func() { mustCloseFileWAL(t, w) })
					check(t, w, func() WAL {
						mustCloseFileWAL(t, w)
						w = mustOpenFileWAL(t, path)
						return w
					})
				})
			}
			run("DeleteByKB", testDeleteByKB)
			run("Recover", testRecovery)
			run("CrashBeforeCommit", func(t *testing.T, w WAL, reopen func() WAL) {
				if err := w.WriteBegin(t.Context(), "", 0, nil); err != nil {
					t.Fatal(err)
				}
				requirePending(t, w)
				if err := w.WriteVersionID(t.Context(), "", 5); err != nil {
					t.Fatal(err)
				}
				// Empty BEGIN input can decode as a zero-length slice.
				pending, err := reopen().Recover(t.Context())
				if err != nil || len(pending) != 1 || pending[0].Type != types.PendingRecordTypeVersionWrite || pending[0].VersionID != 5 || len(pending[0].Changes) != 0 {
					t.Fatalf("pending=%+v err=%v, want v5 with no changes", pending, err)
				}
			})
			run("InterleavedVersions", testInterleavedVersions)
			run("ReplayCounter", func(t *testing.T, w WAL, reopen func() WAL) {
				rec := types.PendingRecord{Type: types.PendingRecordTypeDeleteMark, KBID: "kb"}
				for range 3 {
					w.IncrementReplayCounter(rec)
				}
				if got := w.GetReplayCounters(); len(got) != 1 || got[0].RetryCount != 3 {
					t.Fatalf("counters = %v, want 3 retries", got)
				}
				if mock, ok := w.(*MockWAL); ok {
					mock.Reset()
				}
				if got := reopen().GetReplayCounters(); len(got) != 0 {
					t.Fatalf("counters after restart = %v", got)
				}
			})
			run("VersionIDWithoutBegin", func(t *testing.T, w WAL, reopen func() WAL) {
				for range 2 {
					if err := w.WriteVersionID(t.Context(), "kb", 5); err != nil {
						t.Fatal(err)
					}
				}
				requirePending(t, reopen(), types.PendingRecord{Type: types.PendingRecordTypeVersionWrite, VersionID: 5})
			})
		})
	}
}

func requirePending(t *testing.T, w WAL, want ...types.PendingRecord) {
	t.Helper()
	got, err := w.Recover(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("pending = %+v, want %+v", got, want)
	}
	for _, rec := range want {
		if !slices.ContainsFunc(got, func(g types.PendingRecord) bool { return reflect.DeepEqual(g, rec) }) {
			t.Fatalf("missing %+v in %+v", rec, got)
		}
	}
}

func testRecovery(t *testing.T, w WAL, reopen func() WAL) {
	ctx := t.Context()
	changes := []types.DocChange{
		{Op: types.ChangeOpAdd, DocID: "one", Content: "hello world"},
		{Op: types.ChangeOpUpdate, DocID: "two", Content: "更新后的文档内容"},
		{Op: types.ChangeOpDelete, DocID: "three"},
	}
	write := types.PendingRecord{Type: types.PendingRecordTypeVersionWrite, KBID: "kb", ParentVersionID: 4, VersionID: 5, Changes: changes}
	drop := types.PendingRecord{Type: types.PendingRecordTypeDeleteMark, KBID: "other"}
	remove := types.PendingRecord{Type: types.PendingRecordTypeVersionDelete, KBID: "kb", VersionID: 4}
	step := func(name string, err error, want ...types.PendingRecord) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		requirePending(t, w, want...)
		w = reopen()
		requirePending(t, w, want...)
	}
	// BEGIN alone has no Raft version to replay.
	step("begin", w.WriteBegin(ctx, "", 0, nil))
	if err := w.WriteBegin(ctx, "kb", 4, changes); err != nil {
		t.Fatal(err)
	}
	requirePending(t, w)
	step("version", w.WriteVersionID(ctx, "kb", 5), write)
	step("mark KB", w.WriteDeleteMark(ctx, "other"), write, drop)
	step("commit", w.WriteCommit(ctx, 5), drop)
	step("delete KB", w.WriteDeleteComplete(ctx, "other"))
	step("mark version", w.WriteVersionDeleteMark(ctx, "kb", 4), remove)
	step("retry mark", w.WriteVersionDeleteMark(ctx, "kb", 4), remove)
	step("delete version", w.WriteVersionDeleteComplete(ctx, "kb", 4))
}

func testInterleavedVersions(t *testing.T, w WAL, reopen func() WAL) {
	ctx := t.Context()
	a := types.PendingRecord{Type: types.PendingRecordTypeVersionWrite, KBID: "a", VersionID: 1, ParentVersionID: 0, Changes: changesFixture("doc-a")}
	b := types.PendingRecord{Type: types.PendingRecordTypeVersionWrite, KBID: "b", VersionID: 2, ParentVersionID: 0, Changes: changesFixture("doc-b")}
	for _, r := range []types.PendingRecord{a, b} {
		if err := w.WriteVersionID(ctx, r.KBID, r.VersionID); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []types.PendingRecord{a, b} {
		if err := w.WriteBegin(ctx, r.KBID, r.ParentVersionID, r.Changes); err != nil {
			t.Fatal(err)
		}
	}
	requirePending(t, w, a, b)
	requirePending(t, reopen(), a, b)
}
