// Package docker_test — Stratum T4 data-volume test.
//
// Fills a 3-node Docker cluster with a configurable number of documents and
// samples the data-volume cost: CreateVersion latency, index-build latency,
// per-node storage usage, and query correctness (see docs/已实施/Stratum_测试顺序.md
// T3-4 / T4-4).
//
// Scale via STRATUM_VOLUME_DOCS (default 1000 documents).
//
//go:build docker
// +build docker

package docker_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/service"
	"stratum/testutil/corpus"
)

// storageDataDir is where storage node i keeps its data inside its container.
// Storage nodes are numbered from 11 (see scripts/cluster.sh --topology two-tier), and
// that number is what the directory is named after.
func storageDataDir(i int) string {
	return fmt.Sprintf("/var/lib/stratum/node%d", 10+i+1)
}

// dataVolumeDocs is the number of documents to write. Override with
// STRATUM_VOLUME_DOCS (e.g. 10000) for a heavier run.
func dataVolumeDocs() int {
	if v := os.Getenv("STRATUM_VOLUME_DOCS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 1000
}

// dataVolumeTimeout is the overall deadline for the whole test (write +
// index build + sampling). It scales with the document count — at 1000 docs
// a 15-minute budget is ample, while 100000 docs need much longer. Override
// with STRATUM_VOLUME_TIMEOUT (a Go duration, e.g. "60m").
func dataVolumeTimeout() time.Duration {
	if v := os.Getenv("STRATUM_VOLUME_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 15 * time.Minute
}

// indexBuildTimeout is how long we wait for the async index build to reach
// READY. Override with STRATUM_INDEX_BUILD_TIMEOUT (a Go duration).
func indexBuildTimeout() time.Duration {
	if v := os.Getenv("STRATUM_INDEX_BUILD_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 10 * time.Minute
}

// dataVolumeBatch is how many documents go into one CreateVersion call.
// A single request must stay under the 4 MiB gRPC message limit (~1400 docs
// at ~2.8 KB/doc), so large volumes are written as a chain of batches, each
// version inheriting the previous one. Override with STRATUM_VOLUME_BATCH.
func dataVolumeBatch() int {
	if v := os.Getenv("STRATUM_VOLUME_BATCH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 1000
}

// docUnit is a (doc_id, content) pair used to populate a version.
type docUnit struct {
	id      string
	content string
}

// Each 4-document block averages targetRunes runes.
func genDataVolumeDocs(n, targetRunes int) []docUnit {
	return genVersionDocs(0, n, targetRunes)
}

func genVersionDocs(version, n, targetRunes int) []docUnit {
	docs := make([]docUnit, n)
	for i := range docs {
		docs[i] = docUnit{id: fmt.Sprintf("doc-%06d", i), content: corpus.Document(version, i, targetRunes)}
	}
	return docs
}

// duNodeBytes returns the recursive byte size of a path inside a running
// node container. The cluster is started by scripts/cluster.sh --topology single with
// plain `docker run` (no compose project), so plain `docker exec` is used.
func duNodeBytes(t *testing.T, service, path string) int64 {
	t.Helper()
	out, err := exec.Command("docker", "exec", service, "du", "-sb", path).CombinedOutput()
	if err != nil {
		t.Fatalf("du in %s: %v\n%s", service, err, out)
	}
	fields := strings.Fields(string(out))
	if len(fields) < 1 {
		t.Fatalf("du in %s: unexpected output %q", service, out)
	}
	n, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		t.Fatalf("du in %s: parse %q: %v", service, fields[0], err)
	}
	return n
}

// awaitDataDurable blocks until the version's data has settled on the cluster.
//
// It is the precondition for asking for a build: a build that starts before the
// records land produces an empty index, and nothing re-runs it.
func awaitDataDurable(t *testing.T, ctx context.Context, addr, kbID string, versionID int64, timeout time.Duration) {
	t.Helper()
	_, _, _, conn, err := dialNode(addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()
	kb := pb.NewKnowledgeBaseServiceClient(conn)
	// Its own deadline, not the caller's: this helper waits for a convergence the
	// test is deliberately slow to reach (holders_fallback exists precisely
	// because a version's data can take a long time to arrive), and inheriting a
	// tighter caller context turned that wait into a DeadlineExceeded instead of a
	// plain "not yet".
	waitCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	deadline, _ := waitCtx.Deadline()
	lastStage := "no response"
	var dataMissing bool
	for {
		// A short window per call, re-asked in a loop: AwaitVersion's contract is
		// that running out of window is an ANSWER, not an error ("not yet" is not a
		// failure), so one call returning DATA_PENDING says nothing about whether
		// the data will settle.
		// A per-call deadline, independent of the loop's: WaitTimeoutMs is the
		// window the server promises to CLOSE, and a window the server fails to
		// close must not be able to stall this loop. Measured on the two-tier
		// suite: one AwaitVersion did not return for six minutes, which pinned this
		// case until go test's own timeout fired — a panic, not a readable failure.
		// The loop's own deadline stays what reports the outcome.
		callCtx, callCancel := context.WithTimeout(waitCtx, 8*time.Second)
		resp, err := kb.AwaitVersion(callCtx, &pb.AwaitVersionRequest{
			KnowledgeBaseId: kbID,
			VersionId:       versionID,
			Target:          pb.AwaitTarget_AWAIT_TARGET_DATA_DURABLE,
			WaitTimeoutMs:   5000,
		})
		callCancel()
		if err != nil {
			// Running out of our own window is the same answer as "not yet" — the
			// loop's deadline is what decides, so poll on rather than failing here.
			if st, ok := status.FromError(err); ok && st.Code() == codes.DeadlineExceeded && time.Now().Before(deadline) {
				time.Sleep(200 * time.Millisecond)
				continue
			}
			t.Fatalf("AwaitVersion(DATA_DURABLE) for %s v%d on %s: %v (last stage %s, data_missing=%t)", kbID, versionID, addr, err, lastStage, dataMissing)
		}
		lastStage, dataMissing = resp.GetStage(), resp.GetDataMissing()
		switch resp.GetStage() {
		case service.StageDataDurable:
			return
		case service.StageDataFailedPermanent, service.StageDeleting:
			t.Fatalf("version %d entered terminal stage %s before reaching DATA_DURABLE", versionID, resp.GetStage())
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("AwaitVersion(DATA_DURABLE) for %s v%d on %s: timed out after %s (last stage %s, data_missing=%t)",
				kbID, versionID, addr, timeout, lastStage, dataMissing)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// waitVersionReady waits until the version's data is durable and a query
// against it succeeds (triggering on-demand index build on the storage tier).
func waitVersionReady(t *testing.T, ctx context.Context, addr, kbID string, versionID int64, timeout time.Duration) {
	t.Helper()
	waitVersionReadyWithVec(t, ctx, addr, kbID, versionID, queryVector(768), timeout)
}

func waitVersionReadyWithVec(t *testing.T, ctx context.Context, addr, kbID string, versionID int64, vec []float32, timeout time.Duration) {
	t.Helper()
	awaitDataDurable(t, ctx, addr, kbID, versionID, timeout)
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		_, err := serveVector(ctx, addr, kbID, versionID, vec, 5)
		if err == nil {
			return
		}
		lastErr = err
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for version %d to become queryable (last err: %v)", versionID, lastErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// TestT4_DataVolume fills the cluster with documents and samples volume cost.
func TestT4_DataVolume(t *testing.T) {
	docCount := dataVolumeDocs()
	ctx, cancel := context.WithTimeout(context.Background(), dataVolumeTimeout())
	defer cancel()

	leaderIdx, probeKB := waitForLeader(t, ctx, "datavolume", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]
	replicaIDs := stressReplicaIDs(t, ctx)
	kbID := measurementKB(t, ctx, leaderAddr, "datavolume", probeKB)
	t.Logf("leader is node %d (%s), KB %s, writing %d documents", leaderIdx, leaderAddr, kbID, docCount)

	_, _, _, conn, err := dialNode(leaderAddr)
	if err != nil {
		t.Fatalf("dial leader: %v", err)
	}
	defer conn.Close()
	kb := pb.NewKnowledgeBaseServiceClient(conn)

	// --- Write the documents as a chain of CreateVersion batches ---
	// A single CreateVersion request must stay under the gRPC 4 MiB message
	// limit, so large volumes are split into batches; each batch becomes a
	// version inheriting the previous one.
	docs := genDataVolumeDocs(docCount, 1000)
	changes := make([]*pb.DocChange, len(docs))
	for i, d := range docs {
		changes[i] = &pb.DocChange{
			Op:      pb.ChangeOp_CHANGE_OP_ADD,
			DocId:   d.id,
			Content: d.content,
		}
	}

	batch := dataVolumeBatch()
	writeStart := time.Now()
	parentVersion := int64(0)
	var lastVersionID int64
	writeDur := time.Duration(0)
	buildDur := time.Duration(0)
	for offset := 0; offset < len(changes); offset += batch {
		end := offset + batch
		if end > len(changes) {
			end = len(changes)
		}
		// A parent version must not be PENDING (index build pending), so each
		// batch is only chained after the previous version reaches READY.
		b0 := time.Now()
		createResp, err := kb.CreateVersion(ctx, &pb.CreateVersionRequest{
			KnowledgeBaseId: kbID,
			ParentVersionId: parentVersion,
			Changes:         changes[offset:end],
		})
		writeDur += time.Since(b0)
		if err != nil {
			t.Fatalf("CreateVersion(batch %d-%d / %d docs) failed: %v", offset, end, docCount, err)
		}
		parentVersion = createResp.VersionId
		lastVersionID = createResp.VersionId
		// The build is asked for inside waitVersionStatus (§8.6b); what is measured
		// here is how long it takes once asked.
		b1 := time.Now()
		waitVersionReady(t, ctx, leaderAddr, kbID, lastVersionID, indexBuildTimeout())
		buildDur += time.Since(b1)
	}
	writeTotal := time.Since(writeStart)
	t.Logf("CreateVersion(%d docs, %d batches of %d): write=%v build-accum=%v total=%v",
		docCount, (len(changes)+batch-1)/batch, batch, writeDur, buildDur, writeTotal)

	// --- Sample storage usage ---
	//
	// Sampled on the storage tier, because that is where documents, chunks and
	// indexes live — under the split topology the control containers hold no
	// data at all, so measuring them would report zero and mean nothing. The
	// directory is keyed by node_id, which the container name no longer spells
	// out. The vecstore's RocksDB sits in the same container, so its bytes are
	// already inside these numbers.
	replicaSet := make(map[int64]bool, len(replicaIDs))
	for _, id := range replicaIDs {
		replicaSet[id] = true
	}
	var totalNodeBytes, replicaNodeBytes int64
	for i, svc := range storageServices {
		n := duNodeBytes(t, svc, storageDataDir(i))
		id := int64(10 + i + 1)
		role := "replica"
		if len(replicaSet) > 0 && !replicaSet[id] {
			role = "non-replica"
		} else {
			replicaNodeBytes += n
		}
		t.Logf("storage %s (%s): %d bytes (%.2f MiB)", svc, role, n, float64(n)/(1024*1024))
		totalNodeBytes += n
	}
	if len(replicaSet) > 0 {
		t.Logf("replica total (%d nodes): %d bytes (%.2f MiB)",
			len(replicaSet), replicaNodeBytes, float64(replicaNodeBytes)/(1024*1024))
	}
	t.Logf("storage total (%d nodes): %d bytes (%.2f MiB)",
		len(storageServices), totalNodeBytes, float64(totalNodeBytes)/(1024*1024))

	// --- Query correctness: the index must return results ---
	// Reads are served by the storage tier: QueryService reads the index manager
	// and the local stores directly, so a control node has nothing to answer
	// with. Asking a storage node also checks the data actually got there — the
	// version was committed by the control tier and dispatched here.
	_, q, _, qconn, err := dialNode(storageAddrs[0])
	if err != nil {
		t.Fatalf("dial leader for query: %v", err)
	}
	defer qconn.Close()
	queryResp, err := q.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &lastVersionID,
		Vector:          queryVector(768),
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(queryResp.Results) == 0 {
		t.Errorf("Query on %d-document version returned 0 results", docCount)
	} else {
		t.Logf("Query returned %d results (top-k=10)", len(queryResp.Results))
	}

	t.Logf("DATA-VOLUME SUMMARY: docs=%d write=%v build=%v nodeBytes=%d replicaBytes=%d",
		docCount, writeDur, buildDur, totalNodeBytes, replicaNodeBytes)
}

// Measure the station path with one persistent connection. Latencies are
// observations, while serving the requested snapshot on every call is mandatory.
func TestT4_PerformanceBaseline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()
	addr := nodeAddrs[0]
	kbID := createKB(t, ctx, "baseline")
	start := time.Now()
	version := writeVersion(t, ctx, addr, kbID, genUniqueDocs(128, 128))
	if resp := awaitServable(t, ctx, addr, kbID, version, indexBuildTimeout()); resp == nil || resp.GetVersionId() != version {
		t.Fatalf("first query: got version %d, want %d", resp.GetVersionId(), version)
	}
	first := time.Since(start)
	_, q, _, conn, err := dialNode(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	vector := queryVector(768)
	samples := make([]time.Duration, stressQueries())
	for i := range samples {
		start = time.Now()
		resp, err := serveVectorWithClient(ctx, q, kbID, version, vector, 5)
		samples[i] = time.Since(start)
		if err != nil || resp.GetVersionId() != version || len(resp.GetResults()) != 5 {
			t.Fatalf("query %d: version=%d (want %d), hits=%d (want 5), err=%v", i, resp.GetVersionId(), version, len(resp.GetResults()), err)
		}
	}
	p50, p95, p99, mean := percentiles(samples)
	t.Logf("write to first hit=%v, queries=%d p50=%v p95=%v p99=%v mean=%v", first, len(samples), p50, p95, p99, mean)
}

// Content-addressed chunks should share vectors even across distinct doc IDs.
// Compare two equally sized corpora, scoped to their own persisted artifacts.
func TestT4_StorageEfficiency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()
	measure := func(label string, docs []docUnit) int64 {
		t.Helper()
		kbID := createKB(t, ctx, label)
		version := writeVersion(t, ctx, nodeAddrs[0], kbID, docs)
		if awaitServable(t, ctx, nodeAddrs[0], kbID, version, indexBuildTimeout()) == nil {
			t.Fatalf("%s v%d never returned a result", kbID, version)
		}
		awaitOneReplicaArtifact(t, kbID, version, indexBuildTimeout())
		return versionIndexBytes(t, kbID, version)
	}
	docs := genUniqueDocs(128, 128)
	unique := measure("unique", docs)
	for i := range docs {
		docs[i].content = docs[0].content
	}
	shared := measure("shared", docs)
	t.Logf("index and sidecar bytes for %d document IDs: unique=%d, repeated=%d", len(docs), unique, shared)
	if shared <= 0 || shared >= unique {
		t.Fatalf("expected repeated content to use fewer bytes, got %d vs %d", shared, unique)
	}
}
