// Package docker_test — L3 cluster-level mixed & fault-injection stress suites.
//
// Covers the system-level cross-component stress scenarios missing from single-
// path benchmarks:
//   - TestT4_QueryConcurrencyCurve: multi-chunk 768d RAG concurrency scaling curve (c=1,4,16,32)
//   - TestT4_MixedReadWriteBuildGC: concurrent queries under active writes, builds, and version deletes
//   - TestT4_ConcurrentWriteThroughput: multi-KB parallel write commit vs end-to-end durable throughput
//   - TestT4_DegradedAndCatchupLatency: online query P99 during replica kill, degraded window, and catch-up
//
// Opt-in via STRATUM_STRESS=1 so routine functional T4 runs stay fast.
//
//go:build docker
// +build docker

package docker_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "stratum/api/proto/stratum"
)

func requireStressOptIn(t *testing.T) {
	t.Helper()
	if os.Getenv("STRATUM_STRESS") != "1" {
		t.Skip("set STRATUM_STRESS=1 to run L3 cluster stress scenarios")
	}
}

func stressCurveLevels() []int {
	raw := os.Getenv("STRATUM_STRESS_CURVE")
	if raw == "" {
		return []int{1, 4, 16, 32}
	}
	var out []int
	for _, part := range strings.Split(raw, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(part)); err == nil && n > 0 {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return []int{1, 4, 16, 32}
	}
	return out
}

func logContainerResources(t *testing.T, label string) {
	t.Helper()
	args := []string{"stats", "--no-stream", "--format", "{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}"}
	args = append(args, nodeServices...)
	args = append(args, storageServices...)
	if out, err := exec.Command("docker", args...).CombinedOutput(); err == nil {
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			if line != "" {
				t.Logf("STRESS resource [%s]: %s", label, line)
			}
		}
	}
}

// runConcurrentQueries executes totalQueries across workers over a persistent
// gRPC QueryServiceClient using distinct held-out vectors from vecPool.
func runConcurrentQueries(
	ctx context.Context,
	client pb.QueryServiceClient,
	kbID string,
	versionID int64,
	vecPool [][]float32,
	workers int,
	totalQueries int,
) (latencies []time.Duration, elapsed time.Duration, errCount int, degradedCount int) {
	latencies = make([]time.Duration, 0, totalQueries)
	var mu sync.Mutex
	var errs, degraded atomic.Int64
	var wg sync.WaitGroup

	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			local := make([]time.Duration, 0, totalQueries/workers+1)
			for i := worker; i < totalQueries; i += workers {
				qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				q0 := time.Now()
				resp, err := serveVectorWithClient(qCtx, client, kbID, versionID, vecPool[i%len(vecPool)], 5)
				d := time.Since(q0)
				cancel()
				if err != nil || len(resp.GetResults()) == 0 {
					errs.Add(1)
					continue
				}
				if resp.GetStorageDegraded() {
					degraded.Add(1)
				}
				local = append(local, d)
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	elapsed = time.Since(start)
	return latencies, elapsed, int(errs.Load()), int(degraded.Load())
}

// kbReplicaAddrs returns the direct storage addresses of the replicas placed
// for kbID (falling back to all storageReplicaAddrs only when placement is absent).
func kbReplicaAddrs(t *testing.T, ctx context.Context, kbID string) []string {
	t.Helper()
	if members := placementOf(storageDirectory(t, ctx), kbID).GetReplicaIds(); len(members) > 0 {
		addrs := make([]string, 0, len(members))
		for _, id := range members {
			addrs = append(addrs, storageAddrOf(t, id))
		}
		return addrs
	}
	return storageReplicaAddrs
}

// TestT4_QueryConcurrencyCurve measures the QPS-vs-tail-latency scaling curve
// on realistic 768d multi-chunk documents across concurrency levels (1/4/16/32).
func TestT4_QueryConcurrencyCurve(t *testing.T) {
	requireStressOptIn(t)
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()

	leaderIdx, probeKB := waitForLeader(t, ctx, "stress-curve", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]
	kbID := measurementKB(t, ctx, leaderAddr, "stress-curve", probeKB)
	docCount := stressDocs()

	// 1500 runes (~3-4 KB UTF-8) per doc exercises multi-chunk CDC splitting and aggregation.
	versionID := writeVersion(t, ctx, leaderAddr, kbID, genDataVolumeDocs(docCount, 1500))
	waitVersionReady(t, ctx, leaderAddr, kbID, versionID, indexBuildTimeout())
	for _, addr := range kbReplicaAddrs(t, ctx, kbID) {
		if resp := awaitDirectServable(t, ctx, addr, kbID, versionID, indexBuildTimeout()); resp == nil {
			t.Fatalf("replica %s never served %s v%d directly", addr, kbID, versionID)
		}
	}

	_, qClient, _, qConn, err := dialNode(nodeAddrs[0])
	if err != nil {
		t.Fatalf("dial station %s: %v", nodeAddrs[0], err)
	}
	defer qConn.Close()

	queriesPerLevel := max(stressQueries(), 400)
	vecPool := queryVectorPool(max(queriesPerLevel, 512), 768)

	// Warmup (discarded).
	for i := 0; i < 40; i++ {
		if _, err := serveVectorWithClient(ctx, qClient, kbID, versionID, vecPool[i%len(vecPool)], 5); err != nil {
			t.Fatalf("warmup query %d: %v", i, err)
		}
	}

	for _, conc := range stressCurveLevels() {
		lat, elapsed, errCnt, degCnt := runConcurrentQueries(ctx, qClient, kbID, versionID, vecPool, conc, queriesPerLevel)
		if errCnt > 0 {
			t.Fatalf("concurrency=%d had %d failed/empty queries out of %d", conc, errCnt, queriesPerLevel)
		}
		p50, p95, p99, mean := percentiles(lat)
		qps := float64(len(lat)) / elapsed.Seconds()
		t.Logf("CURVE docs=%d conc=%d n=%d qps=%.1f p50=%v p95=%v p99=%v mean=%v degraded=%d",
			docCount, conc, len(lat), qps, p50.Round(time.Microsecond), p95.Round(time.Microsecond),
			p99.Round(time.Microsecond), mean.Round(time.Microsecond), degCnt)
	}
	logContainerResources(t, "after-curve")
}

// TestT4_MixedReadWriteBuildGC compares steady-state read P95/P99 against read
// P95/P99 while foreground CreateVersion + async index build + DeleteVersion
// run concurrently on the same cluster.
func TestT4_MixedReadWriteBuildGC(t *testing.T) {
	requireStressOptIn(t)
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()

	leaderIdx, probeKB := waitForLeader(t, ctx, "stress-mixed", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]
	kbID := measurementKB(t, ctx, leaderAddr, "stress-mixed", probeKB)

	baseDocs := genDataVolumeDocs(max(stressDocs()/2, 500), 1200)
	baseVer := writeVersion(t, ctx, leaderAddr, kbID, baseDocs)
	waitVersionReady(t, ctx, leaderAddr, kbID, baseVer, indexBuildTimeout())

	_, qClient, _, qConn, err := dialNode(nodeAddrs[0])
	if err != nil {
		t.Fatalf("dial station: %v", err)
	}
	defer qConn.Close()

	vecPool := queryVectorPool(256, 768)
	conc := stressConcurrency()

	// 1. Pure-read baseline.
	baseLat, baseElapsed, baseErrs, _ := runConcurrentQueries(ctx, qClient, kbID, baseVer, vecPool, conc, 300)
	if baseErrs > 0 {
		t.Fatalf("pure-read baseline had %d errors", baseErrs)
	}
	bp50, bp95, bp99, _ := percentiles(baseLat)
	t.Logf("MIXED baseline(pure-read): conc=%d n=%d qps=%.1f p50=%v p95=%v p99=%v",
		conc, len(baseLat), float64(len(baseLat))/baseElapsed.Seconds(),
		bp50.Round(time.Microsecond), bp95.Round(time.Microsecond), bp99.Round(time.Microsecond))

	// 2. Mixed phase: continuous background readers + foreground write/build/delete loop.
	mixCtx, mixCancel := context.WithCancel(ctx)
	var mixLat []time.Duration
	var mixMu sync.Mutex
	var mixErrs atomic.Int64
	var readerWg sync.WaitGroup
	for w := 0; w < conc; w++ {
		readerWg.Add(1)
		go func(worker int) {
			defer readerWg.Done()
			for i := worker; mixCtx.Err() == nil; i += conc {
				qCtx, c := context.WithTimeout(mixCtx, 15*time.Second)
				q0 := time.Now()
				resp, err := serveVectorWithClient(qCtx, qClient, kbID, baseVer, vecPool[i%len(vecPool)], 5)
				d := time.Since(q0)
				c()
				if mixCtx.Err() != nil {
					return
				}
				if err != nil || len(resp.GetResults()) == 0 {
					mixErrs.Add(1)
					continue
				}
				mixMu.Lock()
				mixLat = append(mixLat, d)
				mixMu.Unlock()
			}
		}(w)
	}

	// Foreground: create 4 incremental versions (add + delete) and delete an older intermediate version.
	kbClient, _, _, kbConn, err := dialNode(leaderAddr)
	if err != nil {
		mixCancel()
		readerWg.Wait()
		t.Fatalf("dial leader: %v", err)
	}
	defer kbConn.Close()

	parent := baseVer
	var created []int64
	for round := 1; round <= 4; round++ {
		added := genVersionDocs(round, 120, 1200)
		changes := make([]*pb.DocChange, 0, len(added)+40)
		for _, d := range added {
			changes = append(changes, &pb.DocChange{
				Op:      pb.ChangeOp_CHANGE_OP_ADD,
				DocId:   fmt.Sprintf("mix-r%d-%s", round, d.id),
				Content: d.content,
			})
		}
		for i := 0; i < 40 && i < len(baseDocs); i++ {
			changes = append(changes, &pb.DocChange{
				Op:    pb.ChangeOp_CHANGE_OP_DELETE,
				DocId: baseDocs[(round*40+i)%len(baseDocs)].id,
			})
		}
		parent = writeChanges(t, ctx, leaderAddr, kbID, parent, changes)
		waitVersionReady(t, ctx, leaderAddr, kbID, parent, indexBuildTimeout())
		created = append(created, parent)
		if len(created) >= 2 {
			// Delete an inactive older intermediate version using SINGLE mode so the
			// chain tail (parent for the next round) is preserved while triggering GC.
			delTarget := created[len(created)-2]
			if delTarget != baseVer {
				delResp, delErr := kbClient.DeleteVersion(ctx, &pb.DeleteVersionRequest{
					KnowledgeBaseId: kbID,
					VersionId:       delTarget,
					Mode:            pb.VersionDeleteMode_VERSION_DELETE_MODE_SINGLE,
				})
				if delErr != nil {
					mixCancel()
					readerWg.Wait()
					t.Fatalf("round %d: DeleteVersion(v%d, SINGLE) failed: %v", round, delTarget, delErr)
				}
				if !delResp.GetSuccess() || !slices.Contains(delResp.GetDeletedVersionIds(), delTarget) {
					mixCancel()
					readerWg.Wait()
					t.Fatalf("round %d: DeleteVersion(v%d, SINGLE) did not accept target: success=%v deleted=%v",
						round, delTarget, delResp.GetSuccess(), delResp.GetDeletedVersionIds())
				}
			}
		}
	}

	mixCancel()
	readerWg.Wait()

	if len(mixLat) == 0 {
		t.Fatal("mixed phase collected zero successful queries")
	}
	errRate := float64(mixErrs.Load()) / float64(len(mixLat)+int(mixErrs.Load()))
	if errRate > 0.01 {
		t.Fatalf("mixed phase error rate %.2f%% exceeds 1%% (%d errors / %d ok)",
			errRate*100, mixErrs.Load(), len(mixLat))
	}
	mp50, mp95, mp99, _ := percentiles(mixLat)
	p99Ratio := float64(mp99) / float64(max(bp99, time.Microsecond))
	t.Logf("MIXED under-write-build-gc: conc=%d ok=%d errs=%d p50=%v p95=%v p99=%v p99_vs_baseline=%.2fx",
		conc, len(mixLat), mixErrs.Load(),
		mp50.Round(time.Microsecond), mp95.Round(time.Microsecond), mp99.Round(time.Microsecond), p99Ratio)
	logContainerResources(t, "after-mixed")
}

// TestT4_ConcurrentWriteThroughput drives parallel writes across multiple KBs
// simultaneously to measure Raft commit throughput vs end-to-end durable+servable throughput.
func TestT4_ConcurrentWriteThroughput(t *testing.T) {
	requireStressOptIn(t)
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()

	leaderIdx, _ := waitForLeader(t, ctx, "stress-cwrite", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]

	numKBs := envInt("STRATUM_STRESS_WRITE_KBS", 4)
	docsPerKB := envInt("STRATUM_STRESS_WRITE_DOCS", 400)
	kbIDs := make([]string, numKBs)
	for i := 0; i < numKBs; i++ {
		kbIDs[i], _ = createStressKB(t, ctx, leaderAddr, fmt.Sprintf("stress-cw-%d", i), pb.QuantizerType_QUANTIZER_FP16)
	}

	type writeResult struct {
		kbID      string
		commitDur time.Duration
		e2eDur    time.Duration
		err       error
	}
	results := make([]writeResult, numKBs)
	var wg sync.WaitGroup
	wallStart := time.Now()
	for i := 0; i < numKBs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			docs := genVersionDocs(idx, docsPerKB, 1000)
			changes := make([]*pb.DocChange, len(docs))
			for j, d := range docs {
				changes[j] = &pb.DocChange{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: d.id, Content: d.content}
			}
			kb, _, _, conn, err := dialNode(leaderAddr)
			if err != nil {
				results[idx] = writeResult{kbID: kbIDs[idx], err: err}
				return
			}
			defer conn.Close()

			t0 := time.Now()
			resp, err := kb.CreateVersion(ctx, &pb.CreateVersionRequest{
				KnowledgeBaseId: kbIDs[idx],
				ParentVersionId: 0,
				Changes:         changes,
			})
			commitDur := time.Since(t0)
			if err != nil {
				results[idx] = writeResult{kbID: kbIDs[idx], commitDur: commitDur, err: err}
				return
			}
			awaitDataDurable(t, ctx, leaderAddr, kbIDs[idx], resp.GetVersionId(), indexBuildTimeout())
			if resp := awaitServable(t, ctx, nodeAddrs[0], kbIDs[idx], resp.GetVersionId(), indexBuildTimeout()); resp == nil {
				results[idx] = writeResult{kbID: kbIDs[idx], commitDur: commitDur, err: fmt.Errorf("never became servable")}
				return
			}
			results[idx] = writeResult{kbID: kbIDs[idx], commitDur: commitDur, e2eDur: time.Since(t0)}
		}(i)
	}
	wg.Wait()
	wallElapsed := time.Since(wallStart)

	var commitDurs, e2eDurs []time.Duration
	for _, r := range results {
		if r.err != nil {
			t.Fatalf("concurrent write KB %s failed: %v", r.kbID, r.err)
		}
		commitDurs = append(commitDurs, r.commitDur)
		e2eDurs = append(e2eDurs, r.e2eDur)
	}
	totalDocs := numKBs * docsPerKB
	cp50, _, cp99, _ := percentiles(commitDurs)
	ep50, _, ep99, _ := percentiles(e2eDurs)
	t.Logf("CONCURRENT-WRITE kbs=%d docs_total=%d wall=%v e2e_docs_per_sec=%.1f commit_p50=%v commit_p99=%v e2e_p50=%v e2e_p99=%v",
		numKBs, totalDocs, wallElapsed.Round(time.Millisecond), float64(totalDocs)/wallElapsed.Seconds(),
		cp50.Round(time.Millisecond), cp99.Round(time.Millisecond),
		ep50.Round(time.Millisecond), ep99.Round(time.Millisecond))
}

// TestT4_DegradedAndCatchupLatency measures online query tail latency across:
// (1) healthy baseline -> (2) single storage replica SIGKILL (degraded read) ->
// (3) replica restart & catch-up recovery (MTTR + tail latency spike).
func TestT4_DegradedAndCatchupLatency(t *testing.T) {
	requireStressOptIn(t)
	if len(storageServices) < 3 {
		t.Skip("requires at least 3 storage replicas")
	}
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()

	leaderIdx, probeKB := waitForLeader(t, ctx, "stress-fault", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]
	kbID := measurementKB(t, ctx, leaderAddr, "stress-fault", probeKB)

	ver := writeVersion(t, ctx, leaderAddr, kbID, genDataVolumeDocs(max(stressDocs()/2, 500), 1000))
	waitVersionReady(t, ctx, leaderAddr, kbID, ver, indexBuildTimeout())
	replicaAddrs := kbReplicaAddrs(t, ctx, kbID)
	for _, addr := range replicaAddrs {
		if resp := awaitDirectServable(t, ctx, addr, kbID, ver, indexBuildTimeout()); resp == nil {
			t.Fatalf("replica %s never served %s v%d directly", addr, kbID, ver)
		}
	}

	_, qClient, _, qConn, err := dialNode(nodeAddrs[0])
	if err != nil {
		t.Fatalf("dial station: %v", err)
	}
	defer qConn.Close()

	vecPool := queryVectorPool(256, 768)
	conc := stressConcurrency()

	// Phase 1: Healthy baseline.
	hLat, _, hErrs, _ := runConcurrentQueries(ctx, qClient, kbID, ver, vecPool, conc, 200)
	if hErrs > 0 || len(hLat) == 0 {
		t.Fatalf("healthy baseline failed: ok=%d errs=%d", len(hLat), hErrs)
	}
	hp50, _, hp99, _ := percentiles(hLat)

	// Phase 2: Kill one actual storage replica of this KB and measure concurrent reads during failover/degraded window.
	victimIdx := 0
	if members := placementOf(storageDirectory(t, ctx), kbID).GetReplicaIds(); len(members) > 0 {
		if idx := int(members[0] - 11); idx >= 0 && idx < len(storageServices) {
			victimIdx = idx
		}
	}
	killNode(t, storageServices[victimIdx])
	defer startNode(t, storageServices[victimIdx])

	dLat, _, dErrs, dDeg := runConcurrentQueries(ctx, qClient, kbID, ver, vecPool, conc, 200)
	if len(dLat) == 0 {
		t.Fatalf("degraded phase produced zero successful queries (%d errors)", dErrs)
	}
	if dErrRate := float64(dErrs) / float64(len(dLat)+dErrs); dErrRate > 0.10 {
		t.Fatalf("degraded phase error rate %.2f%% exceeds 10%% (ok=%d errs=%d)", dErrRate*100, len(dLat), dErrs)
	}
	dp50, _, dp99, _ := percentiles(dLat)

	// Write a fresh version while victim is down (quorum 2/3 still allows writes),
	// then restart victim so it must catch up while concurrent reads continue.
	extra := genVersionDocs(99, 100, 1000)
	extraChanges := make([]*pb.DocChange, len(extra))
	for i, d := range extra {
		extraChanges[i] = &pb.DocChange{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: "catchup-" + d.id, Content: d.content}
	}
	newVer := writeChanges(t, ctx, leaderAddr, kbID, ver, extraChanges)
	waitVersionReady(t, ctx, leaderAddr, kbID, newVer, indexBuildTimeout())

	// Phase 3: Restart victim and measure MTTR concurrently with online reads so
	// query batch duration does not inflate MTTR.
	recoverStart := time.Now()
	startNode(t, storageServices[victimIdx])

	type recoverResult struct {
		mttr time.Duration
		err  error
	}
	recoverCh := make(chan recoverResult, 1)
	go func() {
		if err := waitForListen(storageReplicaAddrs[victimIdx], 60*time.Second); err != nil {
			recoverCh <- recoverResult{err: fmt.Errorf("victim %s did not listen after restart: %w", storageServices[victimIdx], err)}
			return
		}
		if resp := awaitDirectServable(t, ctx, storageReplicaAddrs[victimIdx], kbID, newVer, indexBuildTimeout()); resp == nil {
			recoverCh <- recoverResult{err: fmt.Errorf("restarted replica %s never caught up to v%d", storageServices[victimIdx], newVer)}
			return
		}
		recoverCh <- recoverResult{mttr: time.Since(recoverStart)}
	}()

	cLat, _, cErrs, _ := runConcurrentQueries(ctx, qClient, kbID, newVer, vecPool, conc, 200)
	rec := <-recoverCh
	if rec.err != nil {
		t.Fatal(rec.err)
	}
	if len(cLat) == 0 {
		t.Fatalf("catch-up phase produced zero successful queries (%d errors)", cErrs)
	}
	if cErrRate := float64(cErrs) / float64(len(cLat)+cErrs); cErrRate > 0.05 {
		t.Fatalf("catch-up phase error rate %.2f%% exceeds 5%% (ok=%d errs=%d)", cErrRate*100, len(cLat), cErrs)
	}
	mttr := rec.mttr
	cp50, _, cp99, _ := percentiles(cLat)

	t.Logf("FAULT-LATENCY SUMMARY: healthy(p50=%v p99=%v) degraded(ok=%d err=%d deg=%d p50=%v p99=%v) catchup(ok=%d err=%d p50=%v p99=%v mttr=%v)",
		hp50.Round(time.Microsecond), hp99.Round(time.Microsecond),
		len(dLat), dErrs, dDeg, dp50.Round(time.Microsecond), dp99.Round(time.Microsecond),
		len(cLat), cErrs, cp50.Round(time.Microsecond), cp99.Round(time.Microsecond), mttr.Round(time.Millisecond))
}
