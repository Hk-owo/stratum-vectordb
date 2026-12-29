//go:build docker

package docker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "stratum/api/proto/stratum"
)

type annDataset struct {
	Count   int
	Queries [][]float32
	Truth   [][]int
}

// TestANN exercises the public router, not the native index alone. Require
// explicit opt-in because the companion embed service maps decimal IDs to rows.
func TestANN(t *testing.T) {
	path := os.Getenv("STRATUM_ANN_QUERIES")
	if path == "" {
		t.Skip("see scripts/ann")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var ds annDataset
	if err := json.Unmarshal(raw, &ds); err != nil {
		t.Fatal(err)
	}
	if ds.Count < 10 || len(ds.Queries) == 0 || len(ds.Queries) != len(ds.Truth) {
		t.Fatal("invalid ANN dataset")
	}
	for i, q := range ds.Queries {
		if len(q) != 25 || len(ds.Truth[i]) != 10 {
			t.Fatal("expected d=25, k=10")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	addr := nodeAddrs[0]
	kb, client, _, conn, err := dialNode(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	docs := make([]docUnit, ds.Count)
	for i := range docs {
		id := strconv.Itoa(i)
		docs[i] = docUnit{id: id, content: id}
	}
	for _, name := range splitEnv("STRATUM_ANN_TYPES", "OFF,SQ8,SQ_FP16,SQ_BF16,PQ") {
		code, ok := pb.QuantizerType_value["QUANTIZER_"+name]
		if !ok {
			t.Fatalf("unknown quantizer %s", name)
		}
		req := newKBRequest("ann")
		req.Quantizer = pb.QuantizerType(code)
		if name == "PQ" {
			req.PqM = 5
			req.PqNbits = 8
		}
		created, err := kb.CreateKnowledgeBase(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		id := created.KnowledgeBaseId
		t.Logf("loading %s %s", name, id)
		// Creating a KB changes the placement directory. Let each replica
		// reconcile its service lease (5 s cadence) before a long write.
		time.Sleep(7 * time.Second)
		v := writeVersion(t, ctx, addr, id, docs)
		waitVersionStatus(t, ctx, addr, id, v, pb.IndexStatus_INDEX_STATUS_READY, 3*time.Minute)
		info, err := kb.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: id})
		if err != nil || info.GetKnowledgeBase().GetQuantizer() != req.Quantizer {
			t.Fatalf("unexpected quantizer %s: %v %v", name, info, err)
		}
		query := func(i int) (*pb.QueryResponse, error) {
			c, stop := context.WithTimeout(ctx, 20*time.Second)
			defer stop()
			r, err := serveVectorWithClient(c, client, id, v, ds.Queries[i], 10)
			if err != nil {
				return nil, err
			}
			if len(r.Results) != 10 || r.VersionId != v || r.StorageDegraded {
				return nil, fmt.Errorf("incomplete or degraded response: n=%d version=%d degraded=%t", len(r.Results), r.VersionId, r.StorageDegraded)
			}
			return r, nil
		}
		// READY can precede index installation on the other owners. Require
		// consecutive successful router calls before measuring any queries.
		deadline := time.Now().Add(90 * time.Second)
		for ready := 0; ready < 25; {
			_, err := query(ready % len(ds.Queries))
			if err == nil {
				ready++
				continue
			}
			if time.Now().After(deadline) {
				t.Fatal(err)
			}
			t.Logf("waiting for index owners: %v", err)
			ready = 0
			time.Sleep(time.Second)
		}
		// Warm every query once and collect recall outside the timer.
		hits := 0
		for i, truth := range ds.Truth {
			r, err := query(i)
			if err != nil {
				t.Fatalf("query %d: %v", i, err)
			}
			seen := map[int]bool{}
			for _, hit := range r.Results {
				j, err := strconv.Atoi(hit.DocId)
				if err != nil || j < 0 || j >= ds.Count || seen[j] {
					t.Fatalf("bad result %q", hit.DocId)
				}
				seen[j] = true
			}
			for _, j := range truth {
				if seen[j] {
					hits++
				}
			}
		}
		recall := float64(hits) / float64(10*len(ds.Queries))
		const workers = 8
		for round := 1; round <= 3; round++ {
			n := len(ds.Queries) * 3
			latency := make([]time.Duration, n)
			var wg sync.WaitGroup
			errs := make(chan error, workers)
			start := time.Now()
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for j := w; j < n; j += workers {
						begin := time.Now()
						_, err := query(j % len(ds.Queries))
						latency[j] = time.Since(begin)
						if err != nil {
							errs <- err
							return
						}
					}
				}()
			}
			wg.Wait()
			elapsed := time.Since(start)
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
			fmt.Printf("ANN,%s,%d,%.6f,%.3f,%.1f\n", name, round, recall, float64(latency[(99*n+99)/100-1])/1e6, float64(n)/elapsed.Seconds())
		}
	}
}
