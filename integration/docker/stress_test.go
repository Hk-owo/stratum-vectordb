// Package docker_test — Stratum T4 stress cases.
//
// Fills the 3-node Docker cluster and measures what §阶段⑤ requires but had no
// implementation: single-version query latency at scale (including the disk read
// after a restart), multi-version memory-rotation stability, plus an end-to-end
// §8.6(d) collection run on a real faiss artifact.
//
// Scale via STRATUM_STRESS_DOCS / _QUERIES / _DELETE_PERCENT / _VERSIONS.
//
//go:build docker
// +build docker

package docker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	stratumerrors "stratum/internal/errors"
)

// Stress cases. These fill the two holes §阶段⑤ names ("单版本大 n 构建/查询延迟
// (含磁盘读)、多版本分级换出稳定性") — requirements that existed in the design
// document but had no implementation: TestT4_PerformanceBaseline and
// TestT4_StorageEfficiency were t.Skip placeholders.
//
// They are written the same way the data-volume case is: small enough to run in CI,
// with environment variables to raise them for a real measurement, and they PRINT
// their measurement rather than just passing.

// --- Tunables ---------------------------------------------------------------

func stressDocs() int {
	if v := os.Getenv("STRATUM_STRESS_DOCS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 2000
}

func stressQueries() int {
	if v := os.Getenv("STRATUM_STRESS_QUERIES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 200
}

// stressDeletePercent is the share of the written documents the GC case deletes —
// the dead weight it exists to provoke. Override with STRATUM_STRESS_DELETE_PERCENT.
func stressDeletePercent() int {
	if v := os.Getenv("STRATUM_STRESS_DELETE_PERCENT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n < 100 {
			return n
		}
	}
	return 80
}

// stressVersions is how many versions the eviction case keeps in rotation.
// Routine CI defaults to 6 so T4 stays within its 15m budget; set
// STRATUM_STRESS=1 (defaults to 20, exceeding lru_capacity=16) or override
// explicitly via STRATUM_STRESS_VERSIONS.
func stressVersions() int {
	if v := os.Getenv("STRATUM_STRESS_VERSIONS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 1 {
			return n
		}
	}
	if os.Getenv("STRATUM_STRESS") == "1" {
		return 20
	}
	return 6
}

// stressConcurrency is the concurrent worker count for steady-state query
// load measurements. Override with STRATUM_STRESS_CONCURRENCY.
func stressConcurrency() int {
	if v := os.Getenv("STRATUM_STRESS_CONCURRENCY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 8
}

// queryVectorPool generates n distinct, deterministic, non-negative held-out
// unit vectors so warm/concurrent latency loops do not repeatedly walk the
// exact same HNSW path or hit the same cache lines.
func queryVectorPool(n, dim int) [][]float32 {
	if n < 1 {
		n = 1
	}
	rng := rand.New(rand.NewSource(20261231))
	pool := make([][]float32, n)
	for i := 0; i < n; i++ {
		v := make([]float32, dim)
		var norm2 float64
		for d := 0; d < dim; d++ {
			x := rng.Float32()
			v[d] = x
			norm2 += float64(x) * float64(x)
		}
		if norm2 > 0 {
			// Use Newton-Raphson sqrt for L2 unit normalization.
			s := norm2
			for k := 0; k < 8; k++ {
				s = 0.5 * (s + norm2/s)
			}
			inv := float32(1.0 / s)
			for d := 0; d < dim; d++ {
				v[d] *= inv
			}
		}
		pool[i] = v
	}
	return pool
}

// waitHealthOK polls AdminService.HealthCheck directly on addr until it
// reports HEALTH_STATUS_HEALTHY. Unlike serveFrom/Query, HealthCheck does not
// touch or warm any index artifact, keeping subsequent cold-load timings honest.
func waitHealthOK(ctx context.Context, addr string, timeout time.Duration) error {
	_, _, admin, conn, err := dialNode(addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		callCtx, cancel := context.WithTimeout(asStation(ctx), 3*time.Second)
		resp, err := admin.HealthCheck(callCtx, &pb.HealthCheckRequest{})
		cancel()
		if err == nil && resp.GetStatus() == pb.HealthStatus_HEALTH_STATUS_HEALTHY {
			return nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("health status=%s", resp.GetStatus())
		}
		if time.Now().After(deadline) {
			return lastErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func stressTimeout() time.Duration {
	if v := os.Getenv("STRATUM_STRESS_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 10 * time.Minute
}

// stressCollectTimeout bounds how long the GC case waits for the scanner to notice
// and collect. Override with STRATUM_STRESS_GC_TIMEOUT.
func stressCollectTimeout() time.Duration {
	if v := os.Getenv("STRATUM_STRESS_GC_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 3 * time.Minute
}

// reuseWait is how long the collection case waits for §8.6(c)'s "built by
// appending" line to show up on SOME replicas, after the version is READY.
// Override with STRATUM_STRESS_REUSE_WAIT.
func reuseWait() time.Duration {
	if v := os.Getenv("STRATUM_STRESS_REUSE_WAIT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 2 * time.Minute
}

// indexDirOf is where storage node i keeps its index artifacts.
func indexDirOf(i int) string { return storageDataDir(i) + "/index" }

// --- Helpers ----------------------------------------------------------------

// writeChanges commits one CreateVersion on top of parent and returns the new
// version id.
//
// A storage-gate refusal is waited out rather than fatal. That verdict is soft
// state built from the storage nodes' periodic heartbeats (the window is
// plane.DefaultStorageSilenceWindow, 15s, and the gate documents its own refusal
// as retryable for exactly that reason). The window it covers is real, not
// theoretical: a control leader that has just taken over starts from an empty
// record, and until the storage nodes' heartbeats land, ANY node that has reported
// makes the verdict a KNOWABLE "nobody required is answering" rather than §3.3's
// fail-open "unknown" — the control nodes report too, and they hold no data. A
// write attempted inside that window is refused with storage_unavailable although
// every storage node is up, which is what TestT4_HoldersFallbackPullsTheVersionItMissed
// hit on CI: it kills one storage node and writes immediately, and the refusal is
// an artifact of where the reports had got to, not of the fault under test.
//
// Waiting does not weaken these callers: they write setup data, they do not assert
// on the gate. A cluster that is genuinely degraded still fails, because the reports
// never arrive and the deadline below expires.
func writeChanges(t *testing.T, ctx context.Context, addr, kbID string, parent int64, changes []*pb.DocChange) int64 {
	t.Helper()
	kb, _, _, conn, err := dialNode(addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()

	deadline := time.Now().Add(storageGateSettleWait)
	for {
		resp, err := kb.CreateVersion(ctx, &pb.CreateVersionRequest{
			KnowledgeBaseId: kbID,
			ParentVersionId: parent,
			Changes:         changes,
		})
		if err == nil {
			return resp.VersionId
		}
		if !waitableWriteRefusal(err) || !time.Now().Before(deadline) {
			t.Fatalf("CreateVersion(%d changes) failed: %v", len(changes), err)
		}
		t.Logf("CreateVersion(%d changes) refused as %q; the gate's verdict is rebuilt from "+
			"periodic reports, waiting it out", len(changes), stratumerrors.ReasonOf(err))
		select {
		case <-ctx.Done():
			t.Fatalf("CreateVersion(%d changes) kept being refused until the context expired: %v (last error: %v)",
				len(changes), ctx.Err(), err)
		case <-time.After(2 * time.Second):
		}
	}
}

// storageGateSettleWait bounds how long writeChanges waits out a storage-gate
// refusal. The verdict goes stale after a silence window (15s by default) and is
// rebuilt by a full round of reports, so this covers a window plus the reports that
// end it, with room for the election that produces a new leader in the first place.
const storageGateSettleWait = 90 * time.Second

// storageGateRefusal reports whether err is a refusal writeChanges waits out, as
// opposed to any other failure: the storage gate declining a write because it cannot
// see a quorum of the required replicas, or the control layer having no leader yet.
//
// no_leader_yet belongs here for the same reason as the gate's verdicts: it is a
// statement about where the cluster is right now (an election in flight, typically
// right after a test killed or restarted a node), not about the request. Treating it as
// fatal failed whole cases on CI in the seconds an election takes.
func storageGateRefusal(err error) bool {
	switch stratumerrors.ReasonOf(err) {
	case reasonStorageUnavailable, reasonKBStorageDegraded, reasonNoLeaderYet:
		return true
	}
	return false
}

// waitableWriteRefusal answers "may this refusal simply be waited out?".
//
// Two families qualify, and they are different facts:
//
//   - the storage gate's verdict (see storageGateRefusal): it is rebuilt from periodic
//     replica reports, so waiting is how it clears;
//   - the router having no usable control node right now (no_leader_yet): an election in
//     flight, or every candidate briefly circuit-broken after a burst of work.
//
// The second family is why this helper exists. Measured in this suite: during
// TestT4_GCPressure's 1000-change write the router answered
// `router: no leader available` and the helper above did not recognise it, so the write
// died on the first refusal while the cluster was merely rotating its leader view.
func waitableWriteRefusal(err error) bool {
	if storageGateRefusal(err) {
		return true
	}
	// The wire name is the contract; the code is the fallback for a peer built before
	// no_leader_yet existed (the station used to answer codes.Unknown for it).
	// parent_not_durable is the third family: the parent exists and the request is
	// well-formed, its DATA side just has not been announced durable yet. A replica
	// that caught up builds the parent's index before the writer's digest lands, so
	// this window is normal under load — waiting it out is the whole fix.
	return stratumerrors.ReasonOf(err) == "no_leader_yet" ||
		stratumerrors.ReasonOf(err) == "parent_not_durable" ||
		status.Code(err) == codes.Unavailable
}

// rollbackTo points the knowledge base's active version at versionID.
//
// The name is service-layer history: this is the "switch the active pointer
// without downtime" operation (§7), and it accepts any READY version — it is not
// restricted to ancestors. That matters here, because the version §8.6(d) should
// collect is precisely the one that is both active and carrying tombstones.
func rollbackTo(ctx context.Context, addr, kbID string, versionID int64) error {
	kb, _, _, conn, err := dialNode(addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	_, err = kb.RollbackVersion(ctx, &pb.RollbackVersionRequest{
		KnowledgeBaseId: kbID,
		TargetVersionId: versionID,
	})
	return err
}

// writeVersion adds docs as a chain of CreateVersion batches and returns the last
// version id, which is the one carrying all of them.
//
// Batching is not optional: a single request has to stay under the 4 MiB gRPC
// message limit (datavolume_test.go), and each batch is only chained after the
// previous version reaches READY, because a parent must not be PENDING.
func writeVersion(t *testing.T, ctx context.Context, addr, kbID string, docs []docUnit) int64 {
	t.Helper()
	batch := dataVolumeBatch()
	parent := int64(0)
	for offset := 0; offset < len(docs); offset += batch {
		end := offset + batch
		if end > len(docs) {
			end = len(docs)
		}
		changes := make([]*pb.DocChange, 0, end-offset)
		for _, d := range docs[offset:end] {
			changes = append(changes, &pb.DocChange{
				Op:      pb.ChangeOp_CHANGE_OP_ADD,
				DocId:   d.id,
				Content: d.content,
			})
		}
		parent = writeChanges(t, ctx, addr, kbID, parent, changes)
		if end < len(docs) {
			awaitDataDurable(t, ctx, addr, kbID, parent, indexBuildTimeout())
		}
	}
	return parent
}

// genUniqueDocs generates n documents whose contents are all DISTINCT.
//
// GC tests also require unique chunks throughout the body, so use an
// independent character stream rather than structured records here.
//
// This generator drives each document from its own PRNG seed over a character
// pool, so every sliding-window chunk is its own. That is the precondition for
// "deleting documents ⇒ dead vectors", which is all this case is about — not a
// claim about realistic corpora.
func genUniqueDocs(n, targetRunes int) []docUnit {
	pool := []rune("向量检索分层缓存预写日志共识快照索引墓碑回收滚动重建活跃版本副本服务能力阈值占位标定" +
		"召回粗筛量化重排分段切分窗口重叠去重幂等水位追链自愈广播鉴权闸门熔断降级限流背压")
	docs := make([]docUnit, n)
	for i := 0; i < n; i++ {
		rng := rand.New(rand.NewSource(int64(i) * 7919))
		var sb strings.Builder
		sb.Grow(targetRunes * 3)
		for len([]rune(sb.String())) < targetRunes {
			sb.WriteRune(pool[rng.Intn(len(pool))])
		}
		docs[i] = docUnit{
			id:      fmt.Sprintf("doc-%06d", i),
			content: sb.String(),
		}
	}
	return docs
}

// Measure only this version's artifact and its ID sidecar. Replica counts can
// change between samples, so GC must compare the same node across versions.
func versionIndexBytes(t *testing.T, kbID string, versionID int64) int64 {
	t.Helper()
	var total int64
	for _, n := range artifactBytesByNode(t, kbID, versionID) {
		total += n
	}
	return total
}

func artifactBytesByNode(t *testing.T, kbID string, versionID int64) map[string]int64 {
	t.Helper()
	sizes := make(map[string]int64, len(storageServices))
	for i, svc := range storageServices {
		dir := fmt.Sprintf("%s/index/%s", storageDataDir(i), kbID)
		out, err := exec.Command("docker", "exec", svc, "sh", "-c",
			fmt.Sprintf("du -sb %s/%d.index %s/%d.index.ids 2>/dev/null | awk '{s+=$1} END {print s+0}'",
				dir, versionID, dir, versionID)).CombinedOutput()
		if err != nil {
			t.Fatalf("measuring %s v%d in %s: %v\n%s", kbID, versionID, svc, err, out)
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
		if err != nil {
			t.Fatalf("measuring %s v%d in %s: parse %q: %v", kbID, versionID, svc, out, err)
		}
		sizes[svc] = n
	}
	return sizes
}

// Only index owners need an on-disk copy. Wait for a complete artifact pair.
func awaitOneReplicaArtifact(t *testing.T, kbID string, versionID int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for i, svc := range storageServices {
			dir := fmt.Sprintf("%s/index/%s", storageDataDir(i), kbID)
			out, _ := exec.Command("docker", "exec", svc, "sh", "-c",
				fmt.Sprintf("test -s %s/%d.index && test -s %s/%d.index.ids && echo yes",
					dir, versionID, dir, versionID)).Output()
			if strings.Contains(string(out), "yes") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no storage replica held the artifact for %s v%d within %v", kbID, versionID, timeout)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// nodeLogTailLines is how many of a node's most recent log lines the log helpers
// read. It is a WINDOW, not the whole file: every assertion that uses it asks what a
// node did in the last few seconds, and the file grows without bound across a suite.
const nodeLogTailLines = 5000

// nodeLogReaderImage runs `tail` against the host's docker log directory. It cannot
// be a node image (the storage image is built from scratch) and it is never used for
// anything but reading a file from a read-only mount.
const nodeLogReaderImage = "alpine:latest"

// nodeLogsSince returns a storage node's recent container logs.
//
// It reads the container's json log FILE instead of shelling out to `docker logs`,
// because the daemon's reader stops at the separator a container restart leaves in
// that file, and everything after it disappears from `docker logs`.
//
// Measured on the 3+3 cluster (docker 29.1.3, 2026-09-21): stratum-node-storage1's log
// file held 26815 lines and its last line was written seconds earlier, while
// `docker logs --tail 5000 <node>` returned 22634 lines — ending exactly at the blank
// line a SIGKILL+start had put there, 30 minutes in the past. The
// "caught up with the chain tail" line the caller was looking for was in the file the
// whole time: a run this suite reported as "never caught up" had in fact logged the
// catch-up 15 s after the node came back, with exactly the chain tail the case
// printed. Smaller `--tail` values happened to work (the daemon reads those backwards
// from the end), which is what makes the shell-out version a trap — it fails exactly
// when a node has been restarted often enough to matter, and no window size the
// caller picks is safe from it.
//
// Reading the file also disposes of the sibling problem: a SIGKILLed container leaves
// a torn record, and the daemon treats that as end-of-log too. Below, each line is
// parsed on its own, so a torn line costs one line rather than the tail of the file.
//
// The log directory is root-only on the host, so a throwaway container reads the file
// (read-only) and hands back the last nodeLogTailLines lines. If that cannot be done
// — no LogPath, no reader image, a docker that keeps its logs elsewhere — it falls
// back to `docker logs`: second best, but never a hard failure.
func nodeLogsSince(t *testing.T, service string) string {
	t.Helper()
	if out, ok := nodeLogFileTail(service, nodeLogTailLines); ok {
		return out
	}
	out, err := exec.Command("docker", "logs", "--tail", strconv.Itoa(nodeLogTailLines), service).CombinedOutput()
	if err != nil {
		return ""
	}
	return string(out)
}

// nodeLogFileTail reads the last `lines` records of a container's json log file and
// returns them as the plain text `docker logs` would have printed. ok is false when
// the path could not be resolved or read, so the caller can fall back.
func nodeLogFileTail(service string, lines int) (string, bool) {
	pathOut, err := exec.Command("docker", "inspect", "--format", "{{.LogPath}}", service).Output()
	if err != nil {
		return "", false
	}
	path := strings.TrimSpace(string(pathOut))
	if path == "" {
		return "", false
	}
	out, err := exec.Command("docker", "run", "--rm",
		"-v", filepath.Dir(path)+":/log:ro",
		nodeLogReaderImage,
		"tail", "-n", strconv.Itoa(lines), "/log/"+filepath.Base(path)).Output()
	if err != nil || len(out) == 0 {
		return "", false
	}
	return decodeContainerJSONLog(out), true
}

// decodeContainerJSONLog turns the docker json-file format back into log text: one
// record per line, the payload under "log". Lines that do not parse are DROPPED
// rather than read as the end of the log — the whole point of reading the file
// ourselves (see nodeLogsSince).
func decodeContainerJSONLog(raw []byte) string {
	var b strings.Builder
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec struct {
			Log string `json:"log"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		b.WriteString(rec.Log)
	}
	return b.String()
}

const appendLogMessage = "index: built by appending to the parent version's artifact (§8.6c)"

// messageNeedle scopes a log message to one (kb, version): the cluster runs dozens
// of versions at once, and a bare message search would let any node's build of any
// version stand in for this one.
func messageNeedle(message, kbID string, versionID int64) string {
	return fmt.Sprintf(`%s","kb_id":"%s","version_id":%d,`, message, kbID, versionID)
}

// versionLogLines returns, per storage service, the line carrying this message for
// this (kb, version) — absent from the map for a node that did not log one.
func versionLogLines(t *testing.T, message, kbID string, versionID int64) map[string]string {
	t.Helper()
	needle := messageNeedle(message, kbID, versionID)
	out := make(map[string]string, len(storageServices))
	for _, svc := range storageServices {
		for _, line := range strings.Split(nodeLogsSince(t, svc), "\n") {
			if strings.Contains(line, needle) {
				out[svc] = line
				break
			}
		}
	}
	return out
}

// logIntField reads one numeric field out of a JSON log line.
func logIntField(t *testing.T, line, field string) int64 {
	t.Helper()
	var rec map[string]any
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		t.Fatalf("parsing log line %q: %v", line, err)
	}
	v, ok := rec[field].(float64)
	if !ok {
		t.Fatalf("log line carries no numeric %q field: %s", field, line)
	}
	return int64(v)
}

func awaitVersionEvent(t *testing.T, message, kbID string, versionID int64, timeout time.Duration) map[string]string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		lines := versionLogLines(t, message, kbID, versionID)
		if len(lines) > 0 {
			return lines
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %q for %s v%d after %v", message, kbID, versionID, timeout)
		}
		time.Sleep(time.Second)
	}
}

// percentiles sorts d in place and returns p50, p95, p99 and the mean.
//
// The tail is the point. A retrieval service is judged by its slowest queries, and
// a mean over a skewed distribution describes neither the common case nor the bad
// one.
func percentiles(d []time.Duration) (p50, p95, p99, mean time.Duration) {
	if len(d) == 0 {
		return 0, 0, 0, 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	at := func(q float64) time.Duration { return d[int(q*float64(len(d)-1))] }
	var total time.Duration
	for _, v := range d {
		total += v
	}
	return at(0.50), at(0.95), at(0.99), total / time.Duration(len(d))
}

// --- T4-5: Query latency (cold + warm) --------------------------------------

// TestT4_QueryLatency measures the read half of 阶段⑤'s "单版本大 n 构建/查询延迟
// (含磁盘读)".
//
// Two things are reported that a single average would hide:
//
//   - the TAIL (p50/p95/p99 separately), because that is what a retrieval service
//     is actually judged by;
//   - the COLD/WARM split. The first query on a version after a restart has to Load
//     the artifact from disk; every later one is served from memory. Those are
//     different costs, and averaging them yields a number describing neither.
func TestT4_QueryLatency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()

	leaderIdx, probeKB := waitForLeader(t, ctx, "stress-latency", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]
	replicaIDs := stressReplicaIDs(t, ctx)
	kbID := measurementKB(t, ctx, leaderAddr, "stress-latency", probeKB)
	docCount := stressDocs()
	t.Logf("leader is node %d (%s), KB %s, writing %d documents", leaderIdx, leaderAddr, kbID, docCount)

	versionID := writeVersion(t, ctx, leaderAddr, kbID, genDataVolumeDocs(docCount, 1000))
	waitVersionReady(t, ctx, leaderAddr, kbID, versionID, indexBuildTimeout())
	t.Logf("version %d is READY", versionID)

	// Every KB replica must serve the version before the cold measurement means
	// anything: a replica that never received the artifact would answer — or fail —
	// for an entirely different reason.
	coldIdx := 0
	if len(replicaIDs) > 0 {
		for _, id := range replicaIDs {
			if resp := awaitDirectServable(t, ctx, storageAddrOf(t, id), kbID, versionID, indexBuildTimeout()); resp == nil {
				t.Fatalf("storage node %d (%s) never served %s v%d directly", id, storageAddrOf(t, id), kbID, versionID)
			}
			t.Logf("storage node %d serves the version", id)
		}
		if idx := int(replicaIDs[0] - 11); idx >= 0 && idx < len(storageServices) {
			coldIdx = idx
		}
	} else {
		for i, addr := range storageAddrs {
			awaitServable(t, ctx, addr, kbID, versionID, indexBuildTimeout())
			t.Logf("storage %d serves the version", i+1)
		}
	}

	// --- Cold: restart one storage node and time its FIRST direct query. ---
	// Must target the restarted replica directly (storageReplicaAddrs[coldIdx]),
	// NOT storageAddrs[coldIdx] (which TestMain rewrites to the station router
	// and could route to another warm replica). Wait for readiness via
	// AdminService.HealthCheck so no index artifact is warmed before timing.
	killNode(t, storageServices[coldIdx])
	startNode(t, storageServices[coldIdx])
	coldDirectAddr := storageReplicaAddrs[coldIdx]
	if err := waitForListen(coldDirectAddr, 60*time.Second); err != nil {
		t.Fatalf("storage %d (%s) did not come back after restart: %v", coldIdx+1, coldDirectAddr, err)
	}
	if err := waitHealthOK(ctx, coldDirectAddr, 60*time.Second); err != nil {
		t.Fatalf("storage %d (%s) health check never succeeded after restart: %v", coldIdx+1, coldDirectAddr, err)
	}

	// Establish ONE persistent HTTP/2 client channel directly to the restarted
	// replica for the honest cold-load measurement.
	_, coldClient, _, coldConn, err := dialNode(coldDirectAddr)
	if err != nil {
		t.Fatalf("dial %s for cold query measurement: %v", coldDirectAddr, err)
	}
	defer coldConn.Close()

	queries := stressQueries()
	vecPool := queryVectorPool(max(queries, 256), 768)

	// The port being open is not the same as the artifact being loaded: that is
	// exactly the work the cold query pays for (disk read + CRC-32C + HNSW Load).
	coldStart := time.Now()
	coldResp, err := serveVectorWithClient(asStation(ctx), coldClient, kbID, versionID, vecPool[0], 5)
	if err != nil {
		t.Fatalf("the cold query on the restarted node %s failed: %v", coldDirectAddr, err)
	}
	cold := time.Since(coldStart)
	if len(coldResp.Results) == 0 {
		t.Fatalf("the cold query on %s returned no results", coldDirectAddr)
	}
	t.Logf("COLD first query on restarted replica %s (direct persistent HTTP/2, index loaded from disk): %v", coldDirectAddr, cold)

	// --- Warm (reusing persistent HTTP/2 connection through station, held-out vector pool) ---
	_, qClient, _, qConn, err := dialNode(storageAddrs[coldIdx])
	if err != nil {
		t.Fatalf("dial %s for persistent warm query measurements: %v", storageAddrs[coldIdx], err)
	}
	defer qConn.Close()

	// Warmup phase (discarded from latency distribution).
	warmupN := max(queries/10, 10)
	for i := 0; i < warmupN; i++ {
		if _, err := serveVectorWithClient(ctx, qClient, kbID, versionID, vecPool[i%len(vecPool)], 5); err != nil {
			t.Fatalf("warmup query %d/%d failed: %v", i+1, warmupN, err)
		}
	}

	// Serial steady-state baseline (c=1) with distinct held-out vectors.
	warm := make([]time.Duration, 0, queries)
	serialStart := time.Now()
	for i := 0; i < queries; i++ {
		start := time.Now()
		resp, err := serveVectorWithClient(ctx, qClient, kbID, versionID, vecPool[i%len(vecPool)], 5)
		if err != nil {
			t.Fatalf("warm query %d/%d failed: %v", i+1, queries, err)
		}
		warm = append(warm, time.Since(start))
		if len(resp.Results) == 0 {
			t.Fatalf("warm query %d/%d returned no results", i+1, queries)
		}
	}
	serialQPS := float64(len(warm)) / time.Since(serialStart).Seconds()
	p50, p95, p99, mean := percentiles(warm)
	t.Logf("WARM serial(c=1) queries=%d conn=persistent-http2 qps=%.1f mean=%v p50=%v p95=%v p99=%v",
		len(warm), serialQPS, mean, p50, p95, p99)

	// Concurrent steady-state measurement (c=stressConcurrency()).
	conc := stressConcurrency()
	concLat := make([]time.Duration, queries)
	var concWg sync.WaitGroup
	concErrs := make(chan error, conc)
	concStart := time.Now()
	for w := 0; w < conc; w++ {
		concWg.Add(1)
		go func(worker int) {
			defer concWg.Done()
			for i := worker; i < queries; i += conc {
				start := time.Now()
				resp, err := serveVectorWithClient(ctx, qClient, kbID, versionID, vecPool[i%len(vecPool)], 5)
				concLat[i] = time.Since(start)
				if err != nil {
					concErrs <- fmt.Errorf("worker %d query %d: %w", worker, i, err)
					return
				}
				if len(resp.Results) == 0 {
					concErrs <- fmt.Errorf("worker %d query %d returned no results", worker, i)
					return
				}
			}
		}(w)
	}
	concWg.Wait()
	concElapsed := time.Since(concStart)
	close(concErrs)
	for err := range concErrs {
		t.Fatal(err)
	}
	concQPS := float64(len(concLat)) / concElapsed.Seconds()
	cp50c, cp95c, cp99c, cmeanc := percentiles(concLat)
	t.Logf("WARM concurrent(c=%d) queries=%d conn=persistent-http2 qps=%.1f mean=%v p50=%v p95=%v p99=%v",
		conc, len(concLat), concQPS, cmeanc, cp50c, cp95c, cp99c)

	// Zero-vector control: the same version on the same replica, queried with the
	// all-zero vector this suite used to send everywhere.
	control := make([]time.Duration, 0, 20)
	for i := 0; i < 20; i++ {
		start := time.Now()
		resp, err := serveVectorWithClient(ctx, qClient, kbID, versionID, make([]float32, 768), 5)
		if err != nil {
			t.Fatalf("zero-vector control query %d/20 failed: %v", i+1, err)
		}
		if len(resp.Results) == 0 {
			t.Fatalf("zero-vector control query %d/20 returned no results", i+1)
		}
		control = append(control, time.Since(start))
	}
	cp50, cp95, _, cmean := percentiles(control)
	t.Logf("ZERO-VECTOR CONTROL queries=%d mean=%v p50=%v p95=%v", len(control), cmean, cp50, cp95)

	t.Logf("QUERY-LATENCY SUMMARY: docs=%d conn=persistent-http2 queries=%d cold=%v p50=%v p95=%v p99=%v mean=%v conc=%d conc_qps=%.1f conc_p99=%v zero_p50=%v",
		docCount, len(warm), cold, p50, p95, p99, mean, conc, concQPS, cp99c, cp50)
}

// --- T4-6: §8.6(d) collection under real dead weight ------------------------

// replicaHasIndex asks one storage node's DataSyncService.IndexPresence whether
// it holds a built/installed index artifact for (kbID, versionID).
func replicaHasIndex(ctx context.Context, addr, kbID string, version int64) bool {
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return false
	}
	defer conn.Close()
	resp, err := pb.NewDataSyncServiceClient(conn).IndexPresence(probeCtx, &pb.IndexPresenceRequest{
		KnowledgeBaseId: kbID,
		VersionId:       version,
	})
	return err == nil && resp.GetPresent()
}

// A direct query can answer by scanning while the index warms in the background.
// Trigger background warming via queryDirect, then require IndexPresence to
// confirm the replica actually holds a local index artifact before counting it.
func awaitGCIndexes(t *testing.T, ctx context.Context, addr, kbID string, version int64, members []int64, want int) {
	t.Helper()
	_ = addr
	if len(members) < want {
		t.Fatalf("GC needs %d replicas for %s v%d, placement has %v", want, kbID, version, members)
	}
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	var ready []int64
	for ctx.Err() == nil {
		for _, id := range members {
			if slices.Contains(ready, id) {
				continue
			}
			sAddr := storageAddrOf(t, id)
			// Warm via queryDirect (may answer by scan while scheduling build),
			// then verify the artifact is actually present on this replica.
			_, _ = queryDirect(ctx, sAddr, kbID, version)
			if replicaHasIndex(ctx, sAddr, kbID, version) {
				ready = append(ready, id)
			}
		}
		if len(ready) >= want {
			t.Logf("GC %s v%d index ready on %v", kbID, version, ready)
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("GC %s v%d needs %d ready indexes, last ready=%v placement=%v", kbID, version, want, ready, members)
}

// TestT4_GCPressure needs the two-tier fixture's GC scanner and collection
// enabled. Check actual parent reuse, compaction on disk, then live reads.
func TestT4_GCPressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()

	leaderIdx, probeKB := waitForLeader(t, ctx, "stress-gc", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]
	kbID := probeKB
	replicaIDs := stressReplicaIDs(t, ctx)
	if len(replicaIDs) > 0 {
		kbID, _ = createStressKB(t, ctx, leaderAddr, "stress-gc", pb.QuantizerType_QUANTIZER_FP16)
	}
	docCount := stressDocs()
	deletePct := stressDeletePercent()
	docs := genUniqueDocs(docCount, 1000)

	baseVersion := writeVersion(t, ctx, leaderAddr, kbID, docs)
	waitVersionReady(t, ctx, leaderAddr, kbID, baseVersion, indexBuildTimeout())
	// Different versions can land on different index owners. Request the
	// parent on every eligible replica so the child builder can append to it
	// and leave real tombstones for the collector.
	members := placementOf(storageDirectory(t, ctx), kbID).GetReplicaIds()
	if len(members) == 0 {
		t.Fatalf("missing placement for %s", kbID)
	}
	awaitGCIndexes(t, ctx, leaderAddr, kbID, baseVersion, members, len(members))
	for _, id := range members {
		if awaitDirectServable(t, ctx, storageAddrOf(t, id), kbID, baseVersion, indexBuildTimeout()) == nil {
			t.Fatalf("replica %d never served the parent %s v%d", id, kbID, baseVersion)
		}
	}
	awaitOneReplicaArtifact(t, kbID, baseVersion, 120*time.Second)
	baseBytes := artifactBytesByNode(t, kbID, baseVersion)
	t.Logf("parent v%d ready, bytes by replica: %v", baseVersion, baseBytes)

	// Delete most of it AND add a little, in the SAME version. The mixture is the
	// precondition, not decoration: §8.6(c) reuses the parent artifact only when
	// there is something to append — `appendBase` returns ok=false as soon as
	// `len(delta) == 0`, because "copy the parent, dead vectors and all" is never
	// worth it when nothing new comes along. A version that ONLY deletes is
	// therefore rebuilt from scratch, and a rebuild drops every tombstone: measured
	// at 362 index lines (clean) instead of ~1800 with tombstones.
	//
	// With the append actually happening, the deleted documents' vectors remain as
	// TOMBSTONES in the sealed artifact — precisely the dead weight §8.6(d) exists to
	// reclaim.
	deleteCount := docCount * deletePct / 100
	added := genUniqueDocs(docCount/20+1, 1000)
	changes := make([]*pb.DocChange, 0, deleteCount+len(added))
	for i := 0; i < deleteCount; i++ {
		changes = append(changes, &pb.DocChange{
			Op:    pb.ChangeOp_CHANGE_OP_DELETE,
			DocId: docs[i].id,
		})
	}
	for i := range added {
		changes = append(changes, &pb.DocChange{
			Op:    pb.ChangeOp_CHANGE_OP_ADD,
			DocId: fmt.Sprintf("late-%06d", i),
			// Reusing the deterministic input verbatim would add no new chunks.
			Content: fmt.Sprintf("late-%06d %s", i, added[i].content),
		})
	}
	trimmed := writeChanges(t, ctx, leaderAddr, kbID, baseVersion, changes)
	waitVersionReady(t, ctx, leaderAddr, kbID, trimmed, indexBuildTimeout())
	awaitOneReplicaArtifact(t, kbID, trimmed, 120*time.Second)
	afterDelete := artifactBytesByNode(t, kbID, trimmed)
	reuse := awaitVersionEvent(t, appendLogMessage, kbID, trimmed, reuseWait())
	for svc, line := range reuse {
		if logIntField(t, line, "deleted_chunks") <= 0 {
			t.Fatalf("%s reused a parent without any tombstones: %s", svc, line)
		}
	}
	if err := rollbackTo(ctx, leaderAddr, kbID, trimmed); err != nil {
		t.Fatalf("activate v%d: %v", trimmed, err)
	}
	// One collector plus the fixture's minimum of one other serving replica.
	awaitGCIndexes(t, ctx, leaderAddr, kbID, trimmed, members, 2)
	collected := awaitVersionEvent(t, "index: gc: collected dead vectors", kbID, trimmed, stressCollectTimeout())
	for svc, line := range collected {
		if logIntField(t, line, "dead_chunks") <= 0 {
			t.Fatalf("no dead vectors reclaimed on %s: %s", svc, line)
		}
	}
	// GC can finish before the first sample. In that case the parent is a
	// lower bound for the pre-GC artifact, which included all its vectors.
	deadline := time.Now().Add(45 * time.Second)
	var afterCollect map[string]int64
	for {
		afterCollect = artifactBytesByNode(t, kbID, trimmed)
		shrunk := true
		for svc := range collected {
			if n := afterCollect[svc]; n <= 0 || n >= max(afterDelete[svc], baseBytes[svc]) {
				shrunk = false
				break
			}
		}
		if shrunk {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("v%d did not shrink on collecting replicas: parent=%v before=%v after=%v collectors=%v", trimmed, baseBytes, afterDelete, afterCollect, collected)
		}
		time.Sleep(time.Second)
	}

	// The point is reclaiming SPACE, not breaking reads: the surviving documents must
	// still be queryable after the artifact was rewritten.
	resp, err := serveFrom(ctx, storageAddrs[0], kbID, trimmed)
	if err != nil {
		t.Fatalf("query after collection failed: %v", err)
	}
	if len(resp.Results) == 0 {
		t.Error("query after collection returned no results — collection must not discard live vectors")
	}
	t.Logf("post-collection query returned %d results", len(resp.Results))

	t.Logf("GC-PRESSURE SUMMARY: docs=%d deleted=%d artifactBytes base=%v afterDelete=%v afterCollect=%v",
		docCount, deleteCount, baseBytes, afterDelete, afterCollect)
}

// --- T4-7: Multi-version rotation stability ---------------------------------

// TestT4_MultiVersionEviction rotates queries across several versions of one
// knowledge base — the "多版本分级换出稳定性" half of 阶段⑤.
//
// Each version has its own artifact and its own memory budget (§8.6a): querying a
// set larger than the cache forces versions to be evicted and loaded again. What
// must hold is that rotation neither crashes nor corrupts: every version keeps
// answering, and the answers do not degrade as pressure grows. A single version
// tested alone cannot show that — the failure mode only appears when something has
// to be thrown out to make room.
func TestT4_MultiVersionEviction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), stressTimeout())
	defer cancel()

	leaderIdx, probeKB := waitForLeader(t, ctx, "stress-evict", 30*time.Second)
	leaderAddr := nodeAddrs[leaderIdx]
	kbID := probeKB
	if len(stressReplicaIDs(t, ctx)) > 0 {
		kbID, _ = createStressKB(t, ctx, leaderAddr, "stress-evict", pb.QuantizerType_QUANTIZER_FP16)
	}
	versions := stressVersions()
	perVersion := stressDocs() / versions
	if perVersion < 10 {
		perVersion = 10
	}
	t.Logf("leader is node %d, KB %s: %d versions × %d docs", leaderIdx, kbID, versions, perVersion)

	// Build a CHAIN: version N is version N-1 plus a batch, so every version stays a
	// live, queryable artifact rather than a detached snapshot. Ensure v0 has enough
	// chunks (> flat_threshold_chunks=1024) so every version in the chain builds a
	// real on-disk HNSW artifact rather than answering via brute-force scan forever.
	ids := make([]int64, 0, versions)
	parent := int64(0)
	for v := 0; v < versions; v++ {
		count := perVersion
		if v == 0 && count < 350 {
			count = 350
		}
		// Prefix the ids so the versions hold visibly distinct document sets, which
		// makes "did the right version answer?" answerable from the results.
		docs := genVersionDocs(v, count, 1000)
		for i := range docs {
			docs[i].id = "v" + strconv.Itoa(v) + "-" + docs[i].id
		}
		changes := make([]*pb.DocChange, 0, len(docs))
		for _, d := range docs {
			changes = append(changes, &pb.DocChange{
				Op:      pb.ChangeOp_CHANGE_OP_ADD,
				DocId:   d.id,
				Content: d.content,
			})
		}
		parent = writeChanges(t, ctx, leaderAddr, kbID, parent, changes)
		waitVersionReady(t, ctx, leaderAddr, kbID, parent, indexBuildTimeout())
		ids = append(ids, parent)
	}
	t.Logf("built %d versions: %v", len(ids), ids)

	// Pick one storage replica holding this KB and ensure EVERY version has a
	// real on-disk index artifact on THAT replica before rotation starts, then
	// rotate queries directly against that same replica. Using MinVersion on the
	// direct query triggers background catch-up if this replica lagged behind a
	// quorum fan-out, and pinning both the presence check and the rotation to the
	// same replica guarantees every rotation query exercises real index load/evict
	// instead of silently falling back to brute-force scan on another replica.
	var replicaAddrs []string
	if members := placementOf(storageDirectory(t, ctx), kbID).GetReplicaIds(); len(members) > 0 {
		for _, memberID := range members {
			replicaAddrs = append(replicaAddrs, storageAddrOf(t, memberID))
		}
	} else {
		replicaAddrs = storageReplicaAddrs
	}
	if len(replicaAddrs) == 0 {
		t.Fatalf("no storage replicas resolved for %s", kbID)
	}
	replicaAddr := replicaAddrs[0]
	_, replicaQ, _, replicaConn, err := dialNode(replicaAddr)
	if err != nil {
		t.Fatalf("dial replica %s for eviction rotation: %v", replicaAddr, err)
	}
	defer replicaConn.Close()

	rotVecs := queryVectorPool(max(len(ids)*4, 64), 768)
	queryReplicaPersistent := func(id int64, vec []float32) (*pb.QueryResponse, error) {
		v := id
		return replicaQ.Query(asStation(ctx), &pb.QueryRequest{
			KnowledgeBaseId: kbID,
			VersionId:       &v,
			MinVersion:      &v,
			Vector:          vec,
			TopK:            5,
		})
	}
	for i, id := range ids {
		deadline := time.Now().Add(indexBuildTimeout())
		for !replicaHasIndex(ctx, replicaAddr, kbID, id) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for index artifact of %s v%d on %s before eviction rotation", kbID, id, replicaAddr)
			}
			_, _ = queryReplicaPersistent(id, rotVecs[i%len(rotVecs)])
			time.Sleep(500 * time.Millisecond)
		}
	}

	// Rotate: ask for each version in turn on the same replica using a persistent
	// connection and held-out vectors. With len(ids) > default lru_capacity (16),
	// each full pass must evict older versions and reload them from disk.
	rounds := 3
	rotLat := make([]time.Duration, 0, rounds*len(ids))
	for round := 0; round < rounds; round++ {
		// Alternate direction so eviction order is not the same every round.
		order := make([]int, len(ids))
		for i := range order {
			if round%2 == 0 {
				order[i] = i
			} else {
				order[i] = len(ids) - 1 - i
			}
		}
		for step, idx := range order {
			id := ids[idx]
			vec := rotVecs[(round*len(ids)+step)%len(rotVecs)]
			start := time.Now()
			resp, err := queryReplicaPersistent(id, vec)
			rotLat = append(rotLat, time.Since(start))
			if err != nil {
				t.Fatalf("round %d: query on version %d failed: %v", round+1, id, err)
			}
			if len(resp.Results) == 0 {
				t.Fatalf("round %d: version %d returned no results after rotation — "+
					"a version was evicted and came back wrong", round+1, id)
			}
		}
	}
	ep50, ep95, ep99, emean := percentiles(rotLat)
	t.Logf("EVICTION SUMMARY: versions=%d rounds=%d queries=%d mean=%v p50=%v p95=%v p99=%v — every version kept answering across rotation",
		len(ids), rounds, len(rotLat), emean, ep50, ep95, ep99)
}
