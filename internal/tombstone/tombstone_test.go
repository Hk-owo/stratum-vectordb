package tombstone

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
)

// stores runs the same contract against both implementations: a durable one and
// the in-process one. The table is only useful if they agree, and the durable one
// is the one that has to survive a restart.
func stores(t *testing.T) map[string]func(t *testing.T) Store {
	t.Helper()
	return map[string]func(t *testing.T) Store{
		"memory": func(t *testing.T) Store {
			t.Helper()
			return NewMemoryStore()
		},
		"pebble": func(t *testing.T) Store {
			t.Helper()
			store, err := NewPebbleStore(filepath.Join(t.TempDir(), "tombstone"))
			if err != nil {
				t.Fatalf("NewPebbleStore: %v", err)
			}
			t.Cleanup(func() { _ = store.Close() })
			return store
		},
	}
}

func mustContains(t *testing.T, s Store, kbID string, versionID int64, want bool) {
	t.Helper()
	got, err := s.Contains(context.Background(), kbID, versionID)
	if err != nil {
		t.Fatalf("Contains(%s, %d): %v", kbID, versionID, err)
	}
	if got != want {
		t.Fatalf("Contains(%s, %d) = %v, want %v", kbID, versionID, got, want)
	}
}

// A notification makes the version refused from the moment it arrives — before the
// reclaim runs, because "told, not cleaned up yet" is not a reason to accept more
// of its data.
func TestStore_NoteRefusesDataImmediately(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			now := time.Now()
			mustContains(t, s, "kb-1", 7, false)

			if err := s.Note(context.Background(), "kb-1", 7, now); err != nil {
				t.Fatalf("Note: %v", err)
			}
			mustContains(t, s, "kb-1", 7, true)
			// Another version of the same knowledge base is untouched.
			mustContains(t, s, "kb-1", 8, false)
			mustContains(t, s, "kb-2", 7, false)
		})
	}
}

// The coordinator retries, so Note arrives more than once. A repeat must not reset
// a finished reclaim back to PENDING: the retry would then leave work that is
// already done sitting in the retry list forever.
func TestStore_RepeatedNoteDoesNotUndoAFinishedReclaim(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			ctx := context.Background()
			now := time.Now()

			if err := s.Note(ctx, "kb-1", 7, now); err != nil {
				t.Fatalf("Note: %v", err)
			}
			if err := s.MarkDone(ctx, "kb-1", 7, now); err != nil {
				t.Fatalf("MarkDone: %v", err)
			}
			if pending, err := s.Pending(ctx); err != nil || len(pending) != 0 {
				t.Fatalf("Pending after MarkDone = %v (err %v), want none", pending, err)
			}

			if err := s.Note(ctx, "kb-1", 7, now.Add(time.Second)); err != nil {
				t.Fatalf("Note (retry): %v", err)
			}
			pending, err := s.Pending(ctx)
			if err != nil {
				t.Fatalf("Pending: %v", err)
			}
			if len(pending) != 0 {
				t.Fatalf("Pending after a retried Note = %v, want none — the reclaim is still finished", pending)
			}
			mustContains(t, s, "kb-1", 7, true)
		})
	}
}

// Only unfinished entries come back for retry, and in a deterministic order.
func TestStore_PendingListsUnfinishedEntriesInOrder(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			ctx := context.Background()
			now := time.Now()

			for _, v := range []int64{9, 3} {
				if err := s.Note(ctx, "kb-1", v, now); err != nil {
					t.Fatalf("Note: %v", err)
				}
			}
			if err := s.Note(ctx, "kb-2", 1, now); err != nil {
				t.Fatalf("Note: %v", err)
			}
			if err := s.MarkDone(ctx, "kb-1", 9, now); err != nil {
				t.Fatalf("MarkDone: %v", err)
			}

			pending, err := s.Pending(ctx)
			if err != nil {
				t.Fatalf("Pending: %v", err)
			}
			if len(pending) != 2 {
				t.Fatalf("Pending = %+v, want 2 entries", pending)
			}
			if name == "memory" || name == "pebble" {
				// Both implementations promise the same order.
				if pending[0].KBID != "kb-1" || pending[0].VersionID != 3 || pending[1].KBID != "kb-2" || pending[1].VersionID != 1 {
					t.Fatalf("Pending = %+v, want kb-1/v3 then kb-2/v1", pending)
				}
			}
		})
	}
}

// MarkDone for a version nobody noted is not an error: the reverse reconciliation
// reclaims those, and inventing a tombstone here would record a notification that
// never arrived.
func TestStore_MarkDoneWithoutANoteIsANoOp(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			if err := s.MarkDone(context.Background(), "kb-1", 5, time.Now()); err != nil {
				t.Fatalf("MarkDone: %v", err)
			}
			mustContains(t, s, "kb-1", 5, false)
		})
	}
}

// Finished entries outlive their usefulness after the grace window and must go, or
// the table grows with the cluster's whole deletion history. Unfinished ones are
// never pruned: they are still work.
func TestStore_PruneDropsOnlyOldFinishedEntries(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			ctx := context.Background()
			base := time.Now()

			// old-done, fresh-done, pending (old and fresh, both kept)
			if err := s.Note(ctx, "kb-1", 1, base.Add(-3*time.Hour)); err != nil {
				t.Fatalf("Note: %v", err)
			}
			if err := s.MarkDone(ctx, "kb-1", 1, base.Add(-2*time.Hour)); err != nil {
				t.Fatalf("MarkDone: %v", err)
			}
			if err := s.Note(ctx, "kb-1", 2, base); err != nil {
				t.Fatalf("Note: %v", err)
			}
			if err := s.MarkDone(ctx, "kb-1", 2, base); err != nil {
				t.Fatalf("MarkDone: %v", err)
			}
			if err := s.Note(ctx, "kb-1", 3, base.Add(-2*time.Hour)); err != nil {
				t.Fatalf("Note: %v", err)
			}

			dropped, err := s.Prune(ctx, base, time.Hour)
			if err != nil {
				t.Fatalf("Prune: %v", err)
			}
			if dropped != 1 {
				t.Fatalf("Prune dropped %d entries, want 1 (only the old finished one)", dropped)
			}
			mustContains(t, s, "kb-1", 1, false)
			mustContains(t, s, "kb-1", 2, true)
			mustContains(t, s, "kb-1", 3, true)
		})
	}
}

// The whole reason for a DURABLE table: the fact has to survive the process. A node
// that restarts between "told" and "cleaned up" resumes from here.
func TestPebbleStore_TombstonesSurviveAReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tombstone")

	first, err := NewPebbleStore(path)
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	ctx := context.Background()
	now := time.Now()
	if err := first.Note(ctx, "kb-1", 7, now); err != nil {
		t.Fatalf("Note: %v", err)
	}
	if err := first.Note(ctx, "kb-1", 8, now); err != nil {
		t.Fatalf("Note: %v", err)
	}
	if err := first.MarkDone(ctx, "kb-1", 8, now); err != nil {
		t.Fatalf("MarkDone: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second, err := NewPebbleStore(path)
	if err != nil {
		t.Fatalf("NewPebbleStore (reopen): %v", err)
	}
	defer second.Close()

	mustContains(t, second, "kb-1", 7, true)
	mustContains(t, second, "kb-1", 8, true)

	// And the states are the ones that were written: only v7 is still work.
	pending, err := second.Pending(ctx)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(pending) != 1 || pending[0].VersionID != 7 {
		t.Fatalf("Pending after reopen = %+v, want only v7", pending)
	}
}

// The watermark and the entries it describes move together. Entries without a moved
// watermark cost a re-read; a MOVED watermark without its entries loses those
// deletions permanently, because the control layer only serves a range once.
func TestStore_NoteBatchRecordsThePageAndTheWatermark(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			ctx := context.Background()

			if _, ok, err := s.SyncSeq(ctx); err != nil || ok {
				t.Fatalf("SyncSeq on a fresh table = (%v, %v), want none", ok, err)
			}

			page := []DeletedVersion{
				{Seq: 1, KBID: "kb-1", VersionID: 7},
				{Seq: 2, KBID: "kb-2", VersionID: 0}, // the whole knowledge base
			}
			if err := s.NoteBatch(ctx, SyncState{Epoch: "e1", Seq: 2}, page); err != nil {
				t.Fatalf("NoteBatch: %v", err)
			}

			state, ok, err := s.SyncSeq(ctx)
			if err != nil || !ok {
				t.Fatalf("SyncSeq = (%v, %v), want the watermark", ok, err)
			}
			if state.Epoch != "e1" || state.Seq != 2 {
				t.Fatalf("watermark = %+v, want {e1 2}", state)
			}
			mustContains(t, s, "kb-1", 7, true)
			if gone, err := s.ContainsKB(ctx, "kb-2"); err != nil || !gone {
				t.Fatalf("ContainsKB(kb-2) = (%v, %v), want true — version 0 names the KB itself", gone, err)
			}
			pending, err := s.Pending(ctx)
			if err != nil {
				t.Fatalf("Pending: %v", err)
			}
			if len(pending) != 2 {
				t.Fatalf("Pending = %+v, want both entries owed", pending)
			}
		})
	}
}

// A KB-level entry must not be mistaken for a version: Contains(kb, 0) is not the
// question anyone asks, ContainsKB is.
func TestStore_KBEntryIsNotAVersionTombstone(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			ctx := context.Background()
			if err := s.NoteBatch(ctx, SyncState{Epoch: "e", Seq: 1}, []DeletedVersion{{Seq: 1, KBID: "kb-1", VersionID: 0}}); err != nil {
				t.Fatalf("NoteBatch: %v", err)
			}
			if gone, err := s.Contains(ctx, "kb-1", 5); err != nil || gone {
				t.Fatalf("Contains(kb-1, 5) = (%v, %v), want false — the KB-level entry is a different question", gone, err)
			}
			if gone, err := s.ContainsKB(ctx, "kb-1"); err != nil || !gone {
				t.Fatalf("ContainsKB(kb-1) = (%v, %v), want true", gone, err)
			}
		})
	}
}

// The watermark is what makes the incremental read possible across a restart.
func TestPebbleStore_SyncWatermarkSurvivesAReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tombstone")
	first, err := NewPebbleStore(path)
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	ctx := context.Background()
	if err := first.NoteBatch(ctx, SyncState{Epoch: "epoch-1", Seq: 42}, nil); err != nil {
		t.Fatalf("NoteBatch: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second, err := NewPebbleStore(path)
	if err != nil {
		t.Fatalf("NewPebbleStore (reopen): %v", err)
	}
	defer second.Close()
	state, ok, err := second.SyncSeq(ctx)
	if err != nil || !ok {
		t.Fatalf("SyncSeq after reopen = (%v, %v), want the watermark", ok, err)
	}
	if state.Epoch != "epoch-1" || state.Seq != 42 {
		t.Fatalf("watermark = %+v, want {epoch-1 42}", state)
	}
}

// The shared-handle constructor exists so the table can live inside a database this
// package does not own; closing then must NOT close the caller's database.
func TestPebbleStoreInSharesAHandleItDoesNotClose(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "shared")
	owner, err := NewPebbleStore(dir)
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	ctx := context.Background()
	if err := owner.NoteBatch(ctx, SyncState{Epoch: "e", Seq: 1}, []DeletedVersion{{Seq: 1, KBID: "kb-1", VersionID: 3}}); err != nil {
		t.Fatalf("NoteBatch: %v", err)
	}

	// A second view over the same database: it sees what the first wrote, and closing
	// it leaves the owner usable.
	view := NewPebbleStoreIn(owner.db)
	if gone, err := view.Contains(ctx, "kb-1", 3); err != nil || !gone {
		t.Fatalf("shared view Contains = (%v, %v), want true", gone, err)
	}
	if err := view.Close(); err != nil {
		t.Fatalf("Close on a shared view: %v", err)
	}
	if state, ok, err := owner.SyncSeq(ctx); err != nil || !ok || state.Seq != 1 {
		t.Fatalf("owner after the shared view closed: (%+v, %v, %v), want it still usable", state, ok, err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("Close owner: %v", err)
	}
}

// A fresh notification must not undo a reclaim that already finished, and the whole
// page has to land in one write — the property the watermark's atomicity depends on.
func TestStore_NoteBatchIsIdempotentPerEntry(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			ctx := context.Background()

			page := []DeletedVersion{{Seq: 1, KBID: "kb-1", VersionID: 4}}
			if err := s.NoteBatch(ctx, SyncState{Epoch: "e", Seq: 1}, page); err != nil {
				t.Fatalf("NoteBatch: %v", err)
			}
			if err := s.MarkDone(ctx, "kb-1", 4, time.Now()); err != nil {
				t.Fatalf("MarkDone: %v", err)
			}

			// The same page arrives again (a retried read after a crash).
			if err := s.NoteBatch(ctx, SyncState{Epoch: "e", Seq: 1}, page); err != nil {
				t.Fatalf("NoteBatch (retry): %v", err)
			}
			pending, err := s.Pending(ctx)
			if err != nil {
				t.Fatalf("Pending: %v", err)
			}
			if len(pending) != 0 {
				t.Fatalf("Pending = %+v, want none — the retried page must not re-open a finished reclaim", pending)
			}
			mustContains(t, s, "kb-1", 4, true)
		})
	}
}

// A negative grace means "use the default" rather than "expire everything".
func TestStore_PruneWithNegativeGraceUsesTheDefault(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			ctx := context.Background()
			now := time.Now()
			if err := s.NoteBatch(ctx, SyncState{Epoch: "e", Seq: 1}, []DeletedVersion{{Seq: 1, KBID: "kb-1", VersionID: 2}}); err != nil {
				t.Fatalf("NoteBatch: %v", err)
			}
			if err := s.MarkDone(ctx, "kb-1", 2, now); err != nil {
				t.Fatalf("MarkDone: %v", err)
			}
			dropped, err := s.Prune(ctx, now, -time.Second)
			if err != nil {
				t.Fatalf("Prune: %v", err)
			}
			if dropped != 0 {
				t.Fatalf("Prune dropped %d entries just after they finished, want 0", dropped)
			}
		})
	}
}

// The in-process table is a real Store, Close and all: a caller that closes it must
// not panic, and it must be usable where no database is wired.
func TestMemoryStore_CloseIsANoOp(t *testing.T) {
	s := NewMemoryStore()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Note(context.Background(), "kb-1", 1, time.Now()); err != nil {
		t.Fatalf("Note after Close: %v", err)
	}
}

// A value written by something else (or a torn write) must be reported, not decoded
// into a plausible-looking entry: this table decides whether data may land.
func TestPebbleStore_RejectsMalformedValues(t *testing.T) {
	store, err := NewPebbleStore(filepath.Join(t.TempDir(), "tombstone"))
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	defer store.Close()
	ctx := context.Background()

	if err := store.db.Set(entryKey("kb-1", 7), []byte{1, 2, 3}, nil); err != nil {
		t.Fatalf("seed malformed entry: %v", err)
	}
	if _, err := store.Contains(ctx, "kb-1", 7); err == nil {
		t.Fatal("Contains on a 3-byte value must report the corruption")
	}
	if _, err := store.Pending(ctx); err == nil {
		t.Fatal("a scan must report the malformed entry rather than skip it")
	}

	if err := store.db.Set(syncKey, []byte{0}, nil); err != nil {
		t.Fatalf("seed malformed watermark: %v", err)
	}
	if _, _, err := store.SyncSeq(ctx); err == nil {
		t.Fatal("SyncSeq on a truncated watermark must report it")
	}
}

// State.String is what shows up in logs and in a failure message, so an unknown value
// must say so rather than rendering as PENDING.
func TestState_StringCoversEveryValue(t *testing.T) {
	cases := map[State]string{
		Pending:  "PENDING",
		Done:     "DONE",
		State(9): "UNKNOWN",
	}
	for state, want := range cases {
		if got := state.String(); got != want {
			t.Errorf("State(%d).String() = %q, want %q", state, got, want)
		}
	}
}

// A bad path is reported at construction, not as a nil dereference on the first use.
func TestNewPebbleStore_ReportsAnUnopenablePath(t *testing.T) {
	if _, err := NewPebbleStore(t.TempDir()); err == nil {
		// A directory that already holds a database opens fine; a FILE where the
		// database should be does not.
		t.Log("a directory opened cleanly; trying a file path instead")
	}
	file := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatalf("seed file: %v", err)
	}
	if _, err := NewPebbleStore(file); err == nil {
		t.Fatal("opening a regular file as a database must fail")
	}
}

// A cancelled page stops before writing anything: the batch is atomic, so a half-applied
// page is not a state this table can be left in.
func TestPebbleStore_NoteBatchHonoursACancelledContext(t *testing.T) {
	store, err := NewPebbleStore(filepath.Join(t.TempDir(), "tombstone"))
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	defer store.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = store.NoteBatch(ctx, SyncState{Epoch: "e", Seq: 1}, []DeletedVersion{{Seq: 1, KBID: "kb-1", VersionID: 1}})
	if err == nil {
		t.Fatal("a cancelled page must be refused")
	}
	if gone, cerr := store.Contains(context.Background(), "kb-1", 1); cerr != nil || gone {
		t.Fatalf("Contains after a cancelled page = (%v, %v), want nothing recorded", gone, cerr)
	}
	if _, ok, serr := store.SyncSeq(context.Background()); serr != nil || ok {
		t.Fatalf("watermark after a cancelled page = (%v, %v), want none", ok, serr)
	}
}

// A key inside the entry namespace that is NOT an entry must be reported: the scan
// decodes every key it walks, and a foreign shape means the table is not what this
// package wrote.
func TestPebbleStore_RejectsAForeignKeyInTheEntryNamespace(t *testing.T) {
	store, err := NewPebbleStore(filepath.Join(t.TempDir(), "tombstone"))
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	defer store.Close()

	if err := store.db.Set(append(append([]byte(nil), keyPrefix...), []byte("no-length-prefix")...), nil, nil); err != nil {
		t.Fatalf("seed foreign key: %v", err)
	}
	if _, err := store.Pending(context.Background()); err == nil {
		t.Fatal("a foreign key in the entry namespace must be reported")
	}
}

// Prune respects cancellation: an expired entry is not worth finishing a shutdown for.
func TestPebbleStore_PruneStopsOnACancelledContext(t *testing.T) {
	store, err := NewPebbleStore(filepath.Join(t.TempDir(), "tombstone"))
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	old := time.Now().Add(-2 * time.Hour)
	if err := store.NoteBatch(ctx, SyncState{Epoch: "e", Seq: 1}, []DeletedVersion{{Seq: 1, KBID: "kb-1", VersionID: 1}}); err != nil {
		t.Fatalf("NoteBatch: %v", err)
	}
	if err := store.MarkDone(ctx, "kb-1", 1, old); err != nil {
		t.Fatalf("MarkDone: %v", err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.Prune(cancelled, time.Now(), time.Minute); err == nil {
		t.Fatal("a cancelled prune must report the cancellation")
	}
}

// The order is by (kbID, versionID), and two pending versions of ONE knowledge base is
// the case that decides the second half of that comparison.
func TestStore_PendingOrdersVersionsOfTheSameKnowledgeBase(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	now := time.Now()
	for _, v := range []int64{5, 2} {
		if err := store.Note(ctx, "kb-1", v, now); err != nil {
			t.Fatalf("Note: %v", err)
		}
	}
	pending, err := store.Pending(ctx)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(pending) != 2 || pending[0].VersionID != 2 || pending[1].VersionID != 5 {
		t.Fatalf("Pending = %+v, want v2 before v5", pending)
	}
}

func TestNewPebbleStoreWithCache(t *testing.T) {
	cache := pebble.NewCache(1 << 20)
	defer cache.Unref()

	store, err := NewPebbleStoreWithCache(filepath.Join(t.TempDir(), "tombstone"), cache)
	if err != nil {
		t.Fatalf("NewPebbleStoreWithCache: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	if err := store.Note(ctx, "kb-1", 1, time.Now()); err != nil {
		t.Fatalf("Note: %v", err)
	}
	pending, err := store.Pending(ctx)
	if err != nil || len(pending) != 1 || pending[0].VersionID != 1 {
		t.Fatalf("Pending = (%+v, %v), want [v1]", pending, err)
	}
}
