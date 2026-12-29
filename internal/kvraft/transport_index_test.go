package kvraft

import (
	"testing"

	pb "stratum/api/proto/kvraft"
)

func TestTransport_ClampNextIndex(t *testing.T) {
	rf, _, _ := newTestRaft(t, 1)
	rf.state = Leader
	rf.log = testEntries(10, 1, 1, 1)
	// A queued replication may still have the pre-truncation next index.
	next := rf.clampNextIndex(2, 17)
	if next != 13 || rf.logEntry(next-1).Index != 12 {
		t.Fatalf("next = %d, want last log index + 1 (13)", next)
	}
}

func TestTransport_ApplyAppendResponse(t *testing.T) {
	// A nonzero snapshot base distinguishes global indices from slice offsets.
	for _, tc := range []struct {
		name                            string
		state                           int
		requestTerm                     uint64
		response                        *pb.AppendEntriesResponse
		wantNext, wantMatch, wantCommit uint64
	}{
		{"advance", Leader, 7, &pb.AppendEntriesResponse{Term: 7, Success: true}, 13, 12, 12},
		{"clamp_conflict", Leader, 7, &pb.AppendEntriesResponse{Term: 7, ConflictIndex: 99}, 13, 11, 11},
		{"known_term", Leader, 7, &pb.AppendEntriesResponse{Term: 7, ConflictTerm: 2, ConflictIndex: 10}, 12, 11, 11},
		{"unknown_term", Leader, 7, &pb.AppendEntriesResponse{Term: 7, ConflictTerm: 3, ConflictIndex: 10}, 10, 11, 11},
		{"old_success", Leader, 5, &pb.AppendEntriesResponse{Term: 5, Success: true}, 12, 11, 11},
		{"old_conflict", Leader, 5, &pb.AppendEntriesResponse{Term: 5, ConflictIndex: 2}, 12, 11, 11},
		{"demoted", Follower, 7, &pb.AppendEntriesResponse{Term: 7, Success: true}, 12, 11, 11},
		{"higher_term", Leader, 5, &pb.AppendEntriesResponse{Term: 9}, 12, 11, 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rf, tr, _ := newTestRaft(t, 1)
			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.state, rf.term, rf.lastCommitIndex = tc.state, 7, 11
			rf.log = testEntries(10, 1, 2, 7)
			rf.nextIndex[2], rf.matchIndex[2] = 12, 11
			req := &pb.AppendEntriesRequest{Term: tc.requestTerm, PrevLogIndex: 11, Entries: testEntries(12, tc.requestTerm)}
			tr.applyAppendResponse(rf, 2, req, tc.response)
			if rf.nextIndex[2] != tc.wantNext || rf.matchIndex[2] != tc.wantMatch || rf.lastCommitIndex != tc.wantCommit {
				t.Errorf("next/match/commit = %d/%d/%d, want %d/%d/%d", rf.nextIndex[2], rf.matchIndex[2], rf.lastCommitIndex, tc.wantNext, tc.wantMatch, tc.wantCommit)
			}
			if tc.response.Term > 7 && (rf.state != Follower || rf.term != tc.response.Term) {
				t.Errorf("higher term: state/term = %d/%d", rf.state, rf.term)
			}
		})
	}
}
