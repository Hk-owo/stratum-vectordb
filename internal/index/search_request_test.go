package index

import "testing"

func TestSearchRequest(t *testing.T) {
	req := searchRequest("kb-1", 7, []float32{1, 2, 3}, 5)

	if req.KbId != "kb-1" || req.VersionId != 7 || req.TopK != 5 {
		t.Errorf("request lost its identity: %+v", req)
	}
	if len(req.Vector) != 3 {
		t.Errorf("Vector = %v, want the query vector", req.Vector)
	}
}
