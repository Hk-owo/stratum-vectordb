package wire

import (
	"testing"

	pb "stratum/api/proto/stratum"
	"stratum/internal/types"
)

// VersionFromInfo must carry every field VersionInfo actually has. A field left at
// its zero value does not read as "absent" downstream — it reads as a fact, and two
// of them point the unsafe way:
//
//   - PENDING for a version whose data is durable, which is what made every
//     restarting storage node report cursor 0 (measured in the cluster);
//   - "not deleting" for a version being reclaimed, which is what lets a node keep
//     serving data the control layer has already retired.
func TestVersionFromInfo_CarriesEveryFieldTheProtoHas(t *testing.T) {
	got := VersionFromInfo("kb-1", &pb.VersionInfo{
		VersionId:       7,
		ParentVersionId: 6,
		CreatedAt:       1234,
		DataStatus:      pb.DataStatus_DATA_STATUS_DURABLE,
		Deleting:        true,
		DocIdSetHash:    "digest-of-the-document-set",
	})

	if got.VersionID != 7 || got.ParentVersionID != 6 || got.KBID != "kb-1" || got.CreatedAt != 1234 {
		t.Errorf("identity fields = %+v", got)
	}
	if got.DataStatus != types.DataStatusDurable {
		t.Errorf("data status = %v, want DATA_DURABLE", got.DataStatus)
	}
	if !got.Deleting {
		t.Error("deleting = false, want true: a dropped flag reads as a positive fact downstream")
	}
	if got.DocIDSetHash != "digest-of-the-document-set" {
		t.Errorf("doc id set hash = %q, want the one the proto carried", got.DocIDSetHash)
	}
}

// The data-side conversion is conservative in the direction that matters: anything
// unrecognised is PENDING, never DURABLE.
func TestDataStatusFromProto_DefaultsToPending(t *testing.T) {
	cases := []struct {
		in   pb.DataStatus
		want types.DataStatus
	}{
		{pb.DataStatus_DATA_STATUS_DURABLE, types.DataStatusDurable},
		{pb.DataStatus_DATA_STATUS_FAILED_PERMANENT, types.DataStatusFailedPermanent},
		{pb.DataStatus_DATA_STATUS_PENDING, types.DataStatusPending},
		{pb.DataStatus(99), types.DataStatusPending},
	}
	for _, c := range cases {
		if got := dataStatusFromProto(c.in); got != c.want {
			t.Errorf("dataStatusFromProto(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}
