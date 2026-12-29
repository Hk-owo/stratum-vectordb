package kvraft

import (
	"slices"
	"testing"

	pb "stratum/api/proto/kvraft"
)

// Scenarios from etcd-io/raft v3.6.0, raft_paper_test.go (see README.md).
// Drive the RPCs directly without starting election or replication goroutines.
func testEntries(start uint64, terms ...uint64) []*pb.Entry {
	entries := make([]*pb.Entry, len(terms))
	for i, term := range terms {
		entries[i] = &pb.Entry{Index: start + uint64(i), Term: term}
	}
	return entries
}

func TestRequestVote(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		term, lastTerm, lastIndex uint64
		grant                     bool
	}{
		{"stale_election", 3, 3, 5, false},
		{"older_longer_log", 5, 1, 4, false},
		{"same_term_shorter", 5, 2, 1, false},
		{"same_log", 5, 2, 2, true},
		{"same_term_longer", 5, 2, 3, true},
		{"newer_shorter_log", 5, 3, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rf, _, _ := newTestRaft(t, 1)
			rf.term, rf.voteFor, rf.state = 4, 1, Candidate
			rf.log = testEntries(0, 0, 1, 2)
			vote := func(id int64, want bool) {
				t.Helper()
				resp, err := rf.RequestVote(t.Context(), &pb.RequestVoteRequest{Term: tc.term, CandidateId: id, LastLogTerm: tc.lastTerm, LastLogIndex: tc.lastIndex})
				if err != nil || resp.Term != max(4, tc.term) || resp.VoteGranted != want {
					t.Fatalf("vote for %d = %v, %v, want grant=%v", id, resp, err, want)
				}
			}
			vote(2, tc.grant)
			if tc.term > 4 && rf.state != Follower {
				t.Fatal("higher term did not demote candidate")
			}
			if tc.grant {
				vote(2, true)
				vote(3, false)
				term, id, _, err := rf.persister.LoadState()
				if err != nil || term != tc.term || id != 2 {
					t.Fatalf("persisted term/vote = %d/%d, %v", term, id, err)
				}
			}
		})
	}
}

func TestAppendEntries(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		prev, prevTerm              uint64
		incoming                    []uint64
		conflictIndex, conflictTerm uint64
		want                        []uint64
		commit                      uint64
	}{
		{"missing_prev", 4, 2, nil, 4, 0, []uint64{0, 1, 2, 2}, 1},
		{"wrong_prev_term", 3, 1, nil, 2, 2, []uint64{0, 1, 2, 2}, 1},
		{"heartbeat", 3, 2, nil, 0, 0, []uint64{0, 1, 2, 2}, 3},
		{"heartbeat_at_prefix", 1, 1, nil, 0, 0, []uint64{0, 1, 2, 2}, 1},
		{"extend", 3, 2, []uint64{4}, 0, 0, []uint64{0, 1, 2, 2, 4}, 4},
		{"replace_conflict", 1, 1, []uint64{3}, 0, 0, []uint64{0, 1, 3}, 2},
		{"retry_prefix", 1, 1, []uint64{2}, 0, 0, []uint64{0, 1, 2, 2}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rf, _, _ := newTestRaft(t, 1)
			rf.term, rf.lastCommitIndex = 4, 1
			rf.log = testEntries(0, 0, 1, 2, 2)
			rf.persist()
			resp, err := rf.AppendEntries(t.Context(), &pb.AppendEntriesRequest{
				Term: 4, LeaderId: 2, PrevLogIndex: tc.prev, PrevLogTerm: tc.prevTerm,
				Entries: testEntries(tc.prev+1, tc.incoming...), LeaderCommit: 4,
			})
			if err != nil || resp.Success != (tc.conflictIndex == 0) || resp.ConflictIndex != tc.conflictIndex || resp.ConflictTerm != tc.conflictTerm {
				t.Fatalf("AppendEntries = %v, %v, want conflict index/term %d/%d", resp, err, tc.conflictIndex, tc.conflictTerm)
			}
			if rf.lastCommitIndex != tc.commit {
				t.Errorf("commit = %d, want %d", rf.lastCommitIndex, tc.commit)
			}
			_, _, disk, err := rf.persister.LoadState()
			if err != nil {
				t.Fatal(err)
			}
			for source, log := range map[string][]*pb.Entry{"memory": rf.log, "disk": disk} {
				if !slices.EqualFunc(log, testEntries(0, tc.want...), func(a, b *pb.Entry) bool { return a.Index == b.Index && a.Term == b.Term }) {
					t.Errorf("%s log = %v, want terms %v", source, log, tc.want)
				}
			}
		})
	}
}

func TestAppendEntriesSnapshotBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		terms   []uint64
		success bool
		commit  uint64
	}{
		{"compacted", []uint64{1}, true, 11},
		{"wrong_snapshot_term", []uint64{1, 3}, false, 11},
		{"committed_conflict", []uint64{1, 2, 4}, false, 11},
		{"overlap", []uint64{1, 2, 3, 5}, true, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rf, _, _ := newTestRaft(t, 1)
			rf.term, rf.lastCommitIndex = 5, 11
			rf.log = testEntries(10, 2, 3)
			resp, err := rf.AppendEntries(t.Context(), &pb.AppendEntriesRequest{Term: 5, LeaderId: 2, PrevLogIndex: 8, PrevLogTerm: 1, Entries: testEntries(9, tc.terms...), LeaderCommit: 12})
			if err != nil || resp.Success != tc.success || rf.lastCommitIndex != tc.commit || rf.lastLogIndex() != tc.commit || rf.logEntry(11).Term != 3 {
				t.Fatalf("response=%v err=%v commit=%d log=%v", resp, err, rf.lastCommitIndex, rf.log)
			}
		})
	}
}
