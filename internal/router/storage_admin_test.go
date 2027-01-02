package router

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	pb "stratum/api/proto/stratum"
	"testing"
)

func TestStorageAdminRequiresClusterCredentialAndControlRouting(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(CredentialMetadataKey, "Bearer test"))
	s := NewStorageAdminServer(&Router{auth: NewAuthenticator(func(string) (Principal, bool) { return Principal{AllKBs: true}, true })})
	if err := s.authorize(ctx); status.Code(err) != codes.PermissionDenied {
		t.Fatal("tenant can administer cluster", err)
	}
	s.r.auth = NewAuthenticator(func(string) (Principal, bool) { return Principal{AllKBs: true, StorageAdmin: true}, true })
	if err := s.authorize(ctx); err != nil {
		t.Fatal(err)
	}
	for name := range pb.StorageAdminService_ServiceDesc.Methods {
		method := "/stratum.StorageAdminService/" + pb.StorageAdminService_ServiceDesc.Methods[name].MethodName
		if !isWriteMethod(method) || isStorageMethod(method) {
			t.Fatal("storage management must route to control leader", method)
		}
	}
}

func TestAdminServer_TriggerGC_ClusterWideRequiresStorageAdmin(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(CredentialMetadataKey, "Bearer tok"))
	req := &pb.TriggerGCRequest{} // empty knowledge_base_id -> full-node sweep

	cases := []struct {
		name      string
		principal Principal
		wantCode  codes.Code
	}{
		{
			name:      "read-only single KB token denied",
			principal: Principal{Grants: map[string]Grant{"kb-1": {Read: true}}},
			wantCode:  codes.PermissionDenied,
		},
		{
			name:      "single KB write token denied",
			principal: Principal{Grants: map[string]Grant{"kb-1": {Write: true}}},
			wantCode:  codes.PermissionDenied,
		},
		{
			name:      "all-KB non-StorageAdmin token denied",
			principal: Principal{AllKBs: true},
			wantCode:  codes.PermissionDenied,
		},
		{
			name:      "StorageAdmin token passes auth check",
			principal: Principal{AllKBs: true, StorageAdmin: true},
			// Router has no backends wired, so Forward fails with Unavailable (not PermissionDenied).
			wantCode: codes.Unavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewAdminServer(&Router{
				auth: NewAuthenticator(func(string) (Principal, bool) { return tc.principal, true }),
			})
			_, err := srv.TriggerGC(ctx, req)
			if got := status.Code(err); got != tc.wantCode {
				t.Fatalf("TriggerGC(empty kb) status = %v (%v), want %v", got, err, tc.wantCode)
			}
		})
	}
}
