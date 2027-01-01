// Command stratum-gateway is the HTTP/JSON → gRPC gateway for the Stratum
// web console. It exposes the three external gRPC services
// (KnowledgeBaseService / QueryService / AdminService) over a small REST
// API and serves the frontend static assets from the same origin (so no
// CORS is required).
//
// Design notes:
//   - This is a separate process from cmd/stratum. The core Stratum server
//     is untouched.
//   - The gateway dials the **routing layer** (cmd/stratum-router): leader
//     discovery, write-to-leader forwarding, and read load-balancing are
//     handled by the router, so the gateway keeps a single gRPC connection
//     and no cluster awareness of its own.
//   - It uses the already-generated gRPC client stubs plus protojson
//     (google.golang.org/protobuf, an existing dependency), so it adds no
//     new Go module dependency and requires no proto regeneration.
//   - DataSyncService (internal) is intentionally not exposed here.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "stratum/api/proto/stratum"
	"stratum/internal/authmeta"
	"stratum/internal/embed"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/rpcpool"
	"stratum/internal/types"
)

var (
	// EmitUnpopulated keeps zero-valued enums (e.g. HEALTH_STATUS_HEALTHY=0,
	// INDEX_TYPE_HNSW=0, KB_STATUS_ACTIVE=0) present in the JSON, so the
	// frontend always receives an explicit enum string instead of having to
	// infer a missing field as the zero value.
	marshalOpts   = protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}
	unmarshalOpts = protojson.UnmarshalOptions{DiscardUnknown: true}
)

// gateway holds the three external service clients, all dialing the
// routing layer (stratum-router). The router handles leader discovery,
// write forwarding and read load-balancing across the cluster.
type gateway struct {
	kb           pb.KnowledgeBaseServiceClient
	query        pb.QueryServiceClient
	admin        pb.AdminServiceClient
	storageAdmin pb.StorageAdminServiceClient

	// embedClients keeps one HTTP embed client per service address, for
	// /api/query-text. A search is a short-lived request, so re-dialing per call
	// would add a round trip to every one of them. Guarded: the gateway serves
	// concurrently.
	embedMu      sync.Mutex
	embedClients map[string]embed.EmbedClient
}

// embedClientFor returns the embed client for an address, dialing once per address.
func (g *gateway) embedClientFor(addr string) embed.EmbedClient {
	g.embedMu.Lock()
	defer g.embedMu.Unlock()
	if g.embedClients == nil {
		g.embedClients = map[string]embed.EmbedClient{}
	}
	if c, ok := g.embedClients[addr]; ok {
		return c
	}
	c := embed.NewHTTPEmbedClient(addr, 10*time.Second)
	g.embedClients[addr] = c
	return c
}

func main() {
	// -grpc-addr 指向路由层（stratum-router，默认 0.0.0.0:7009），由 router
	// 负责 leader 发现、写转发与读负载均衡；gateway 只维护一条 gRPC 连接。
	grpcAddr := flag.String("grpc-addr", "127.0.0.1:7009", "routing layer (stratum-router) gRPC address")
	// 默认只绑回环：/ops 能改启动参数、重启服务、按配置里的路径执行程序，配上
	// 一个默认可达的监听地址就是一个远程执行入口（H2 of
	// docs/参考/code-review-2026-09-24.md）。要对外提供控制台就显式 -http-addr
	// 0.0.0.0:8081，并且想清楚谁能访问。
	httpAddr := flag.String("http-addr", "127.0.0.1:8081", "gateway HTTP listen address (default: loopback only)")
	// web/dist is the Vite build output: web/ is now a Vite project whose
	// sources live in web/src/ (`npm --prefix web run build` produces dist/).
	// Pointing at web/ itself would serve the un-transpiled entry index.html.
	staticDir := flag.String("static", "./web/dist", "frontend static asset directory")
	opsConfigPath := flag.String("ops-config", "", "console ops config YAML (default ./run/console.yaml)")
	nodeID := flag.Int("node-id", 1, "this node's ID for the ops console")
	// -station-token 是控制台自己的凭据：控制台是网关的同源前端，网关就是它的
	// 调用方，而服务站的鉴权要的是一个"调用方是谁"的凭据 —— 一个页面本身没有。
	// 入站请求自带 Authorization 时优先用调用方的（API 用法），否则用这个兜底
	// （控制台用法）。留空意味着控制台会收到服务站的 Unauthenticated，这正是
	// 没配凭据时该有的样子。
	stationToken := flag.String("station-token", "",
		"credential this gateway presents to the service station when the incoming request has none "+
			"(the console's own credential); empty means requests without an Authorization header are sent unauthenticated")
	routerMetricsAddr := flag.String("router-metrics-addr", "",
		"optional HTTP address of stratum-router /metrics and /router/status endpoint (overrides console.yaml)")
	nodeMetricsAddrs := flag.String("node-metrics-addrs", "",
		"optional comma-separated node metrics endpoints (e.g. node1=127.0.0.1:9091,node2=127.0.0.1:9092)")
	flag.Parse()

	// Non-blocking dial: the gateway starts even if the backend is down,
	// and /api calls return UNAVAILABLE until the connection is established
	// (so the frontend health badge can report the outage instead of the
	// gateway itself hanging on startup).
	conn, err := rpcpool.DefaultDialer().Dial(*grpcAddr)
	if err != nil {
		log.Fatalf("failed to dial %s: %v", *grpcAddr, err)
	}
	defer conn.Close()

	g := &gateway{
		kb:           pb.NewKnowledgeBaseServiceClient(conn),
		query:        pb.NewQueryServiceClient(conn),
		admin:        pb.NewAdminServiceClient(conn),
		storageAdmin: pb.NewStorageAdminServiceClient(conn),
	}

	// --- Ops console (control plane) ---
	// Serves /ops/* independently of the database stack: cluster node
	// list, service start/stop/restart, startup parameter edit, and log
	// tailing. Default config path follows the scripts/gateway.sh run/ layout.
	opsPath := *opsConfigPath
	if opsPath == "" {
		opsPath = filepath.Join("run", "console.yaml")
	}
	if _, err := os.Stat(opsPath); os.IsNotExist(err) {
		// Materialize a default console config so it is inspectable and
		// editable from the very first run.
		def := defaultOpsConfig(*nodeID)
		if err := saveOpsConfig(opsPath, &def); err != nil {
			log.Printf("ops: cannot write default config %s: %v", opsPath, err)
		}
	}
	opsMgr, err := newOpsManager(opsPath, *nodeID)
	if err != nil {
		log.Fatalf("failed to init ops console: %v", err)
	}

	// Build metrics hub from CLI flags + console.yaml endpoints.
	targets := parseNodeMetricsFlag(*nodeMetricsAddrs)
	opsMgr.mu.Lock()
	cfgRouterMetrics := opsMgr.cfg.RouterMetricsAddr
	if len(targets) == 0 {
		for _, cn := range opsMgr.cfg.Cluster {
			if strings.TrimSpace(cn.MetricsAddr) != "" {
				targets = append(targets, MetricTarget{
					ID:   "node-" + strconv.Itoa(cn.ID),
					Addr: cn.MetricsAddr,
				})
			}
		}
	}
	opsMgr.mu.Unlock()
	rMetricsAddr := strings.TrimSpace(*routerMetricsAddr)
	if rMetricsAddr == "" {
		rMetricsAddr = strings.TrimSpace(cfgRouterMetrics)
	}
	metricsCtx, cancelMetrics := context.WithCancel(context.Background())
	defer cancelMetrics()
	hub := newMetricsHub(targets, rMetricsAddr)
	opsMgr.mu.Lock()
	opsMgr.metrics = hub
	opsMgr.mu.Unlock()
	hub.Start(metricsCtx, 5*time.Second)

	mux := http.NewServeMux()
	g.registerRoutes(mux)
	mux.Handle("/ops/", opsMgr.handler())

	// Same-origin static assets; /api/ routes are matched above.
	// noCacheStatic forces revalidation on every load so a rebuilt frontend
	// is always picked up (the default FileServer only sends Last-Modified,
	// which lets browsers serve stale cached copies after the files change).
	mux.Handle("/", noCacheStatic(http.FileServer(http.Dir(*staticDir))))

	log.Printf("stratum-gateway listening on %s (grpc: %s, static: %s, ops: %s)",
		*httpAddr, *grpcAddr, *staticDir, opsPath)

	// Graceful shutdown: on SIGINT/SIGTERM stop accepting requests, then
	// stop the managed local services so no orphan processes survive the
	// gateway (scripts/gateway.sh's Ctrl+C path relies on this). main() waits for
	// the shutdown goroutine to finish before exiting, otherwise the
	// managed child processes would be orphaned.
	srv := &http.Server{Addr: *httpAddr, Handler: logRequests(withCredential(*stationToken)(mux))}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	shutdownDone := make(chan struct{})
	go func() {
		<-sigCh
		log.Printf("received signal, shutting down console and stopping managed services")
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		opsMgr.sup.StopAll(5 * time.Second)
		close(shutdownDone)
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("gateway server failed: %v", err)
	}
	<-shutdownDone
	log.Printf("stratum-gateway stopped")
}

func (g *gateway) registerRoutes(mux *http.ServeMux) {
	// --- AdminService ---
	mux.HandleFunc("GET /api/health", handle(
		func() *pb.HealthCheckRequest { return &pb.HealthCheckRequest{} },
		func(ctx context.Context, r *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
			return g.admin.HealthCheck(ctx, r)
		},
	))
	mux.HandleFunc("GET /api/system-status", handle(
		func() *pb.GetSystemStatusRequest { return &pb.GetSystemStatusRequest{} },
		func(ctx context.Context, r *pb.GetSystemStatusRequest) (*pb.GetSystemStatusResponse, error) {
			return g.admin.GetSystemStatus(ctx, r)
		},
	))

	// --- KnowledgeBaseService ---
	mux.HandleFunc("POST /api/knowledge-bases", handle(
		func() *pb.CreateKnowledgeBaseRequest { return &pb.CreateKnowledgeBaseRequest{} },
		func(ctx context.Context, r *pb.CreateKnowledgeBaseRequest) (*pb.CreateKnowledgeBaseResponse, error) {
			return g.kb.CreateKnowledgeBase(ctx, r)
		},
	))
	mux.HandleFunc("GET /api/knowledge-bases", handle(
		func() *pb.ListKnowledgeBasesRequest { return &pb.ListKnowledgeBasesRequest{} },
		func(ctx context.Context, r *pb.ListKnowledgeBasesRequest) (*pb.ListKnowledgeBasesResponse, error) {
			return g.kb.ListKnowledgeBases(ctx, r)
		},
	))
	mux.HandleFunc("GET /api/knowledge-bases/{id}", func(w http.ResponseWriter, r *http.Request) {
		resp, err := g.kb.GetKnowledgeBase(r.Context(), &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: r.PathValue("id")})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("POST /api/knowledge-bases/delete", handle(
		func() *pb.DeleteKnowledgeBaseRequest { return &pb.DeleteKnowledgeBaseRequest{} },
		func(ctx context.Context, r *pb.DeleteKnowledgeBaseRequest) (*pb.DeleteKnowledgeBaseResponse, error) {
			return g.kb.DeleteKnowledgeBase(ctx, r)
		},
	))
	mux.HandleFunc("DELETE /api/knowledge-bases/{id}", func(w http.ResponseWriter, r *http.Request) {
		resp, err := g.kb.DeleteKnowledgeBase(r.Context(), &pb.DeleteKnowledgeBaseRequest{KnowledgeBaseId: r.PathValue("id")})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("GET /api/knowledge-bases/{id}/versions", func(w http.ResponseWriter, r *http.Request) {
		resp, err := g.kb.ListVersions(r.Context(), &pb.ListVersionsRequest{KnowledgeBaseId: r.PathValue("id")})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("POST /api/knowledge-bases/{id}/versions", handleWithID(
		func() *pb.CreateVersionRequest { return &pb.CreateVersionRequest{} },
		func(r *pb.CreateVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.CreateVersionRequest) (*pb.CreateVersionResponse, error) {
			return g.kb.CreateVersion(ctx, r)
		},
	))

	// AwaitVersion is a read exposed over POST because it carries a body
	// (version_id, target, wait_timeout_ms). The HTTP request is held until the
	// target is reached or the server's wait cap expires, and "not reached yet"
	// comes back as a stage rather than as an HTTP error.
	mux.HandleFunc("POST /api/knowledge-bases/{id}/await", handleWithID(
		func() *pb.AwaitVersionRequest { return &pb.AwaitVersionRequest{} },
		func(r *pb.AwaitVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.AwaitVersionRequest) (*pb.AwaitVersionResponse, error) {
			return g.kb.AwaitVersion(ctx, r)
		},
	))
	activateHandler := handleWithID(
		func() *pb.RollbackVersionRequest { return &pb.RollbackVersionRequest{} },
		func(r *pb.RollbackVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.RollbackVersionRequest) (*pb.RollbackVersionResponse, error) {
			return g.kb.RollbackVersion(ctx, r)
		},
	)
	mux.HandleFunc("POST /api/knowledge-bases/{id}/rollback", activateHandler)
	mux.HandleFunc("POST /api/knowledge-bases/{id}/activate", activateHandler)
	mux.HandleFunc("POST /api/knowledge-bases/{id}/rebuild", handleWithID(
		func() *pb.RebuildIndexRequest { return &pb.RebuildIndexRequest{} },
		func(r *pb.RebuildIndexRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.RebuildIndexRequest) (*pb.RebuildIndexResponse, error) {
			return g.admin.RebuildIndex(ctx, r)
		},
	))
	mux.HandleFunc("POST /api/knowledge-bases/{id}/warmup", handleWithID(
		func() *pb.WarmupVersionRequest { return &pb.WarmupVersionRequest{} },
		func(r *pb.WarmupVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.WarmupVersionRequest) (*pb.WarmupVersionResponse, error) {
			return g.admin.WarmupVersion(ctx, r)
		},
	))
	mux.HandleFunc("POST /api/knowledge-bases/{id}/delete-version", handleWithID(
		func() *pb.DeleteVersionRequest { return &pb.DeleteVersionRequest{} },
		func(r *pb.DeleteVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.DeleteVersionRequest) (*pb.DeleteVersionResponse, error) {
			return g.kb.DeleteVersion(ctx, r)
		},
	))
	mux.HandleFunc("DELETE /api/knowledge-bases/{id}/versions/{vid}", func(w http.ResponseWriter, r *http.Request) {
		vid, err := strconv.ParseInt(r.PathValue("vid"), 10, 64)
		if err != nil {
			writeError(w, status.Errorf(codes.InvalidArgument, "invalid version_id %q", r.PathValue("vid")))
			return
		}
		mode := pb.VersionDeleteMode_VERSION_DELETE_MODE_SUBTREE
		if rawMode := strings.TrimSpace(r.URL.Query().Get("mode")); rawMode != "" {
			v, ok := parseVersionDeleteMode(rawMode)
			if !ok {
				writeError(w, status.Errorf(codes.InvalidArgument, "unknown delete mode %q", rawMode))
				return
			}
			mode = v
		}
		resp, err := g.kb.DeleteVersion(r.Context(), &pb.DeleteVersionRequest{
			KnowledgeBaseId: r.PathValue("id"),
			VersionId:       vid,
			Mode:            mode,
		})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})

	// DiscardVersion abandons a version whose write never landed: a write to the
	// leader, admissible only while the version is still PENDING
	// (docs/已实施/await-version-plan.md §7 Step 6). A version that already has data is
	// delete-version's business, and is refused with version_not_pending.
	mux.HandleFunc("POST /api/knowledge-bases/{id}/discard-version", handleWithID(
		func() *pb.DiscardVersionRequest { return &pb.DiscardVersionRequest{} },
		func(r *pb.DiscardVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.DiscardVersionRequest) (*pb.DiscardVersionResponse, error) {
			return g.kb.DiscardVersion(ctx, r)
		},
	))

	// The operator's three verbs for a version the control layer declared
	// FAILED_PERMANENT (§10.1): see it, retry its index, or abandon it. The list is a
	// read and is exposed per knowledge base AND cluster-wide, because the two
	// questions are different ones ("this one has a version stuck" / "is anything
	// else stuck?").
	mux.HandleFunc("GET /api/failed-versions", func(w http.ResponseWriter, r *http.Request) {
		resp, err := g.admin.ListFailedVersions(r.Context(), &pb.ListFailedVersionsRequest{})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("GET /api/knowledge-bases/{id}/failed-versions", func(w http.ResponseWriter, r *http.Request) {
		resp, err := g.admin.ListFailedVersions(r.Context(), &pb.ListFailedVersionsRequest{KnowledgeBaseId: r.PathValue("id")})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("POST /api/knowledge-bases/{id}/force-retry-version", handleWithID(
		func() *pb.ForceRetryVersionRequest { return &pb.ForceRetryVersionRequest{} },
		func(r *pb.ForceRetryVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.ForceRetryVersionRequest) (*pb.ForceRetryVersionResponse, error) {
			return g.admin.ForceRetryVersion(ctx, r)
		},
	))
	mux.HandleFunc("POST /api/knowledge-bases/{id}/force-abandon-version", handleWithID(
		func() *pb.ForceAbandonVersionRequest { return &pb.ForceAbandonVersionRequest{} },
		func(r *pb.ForceAbandonVersionRequest, id string) { r.KnowledgeBaseId = id },
		func(ctx context.Context, r *pb.ForceAbandonVersionRequest) (*pb.ForceAbandonVersionResponse, error) {
			return g.admin.ForceAbandonVersion(ctx, r)
		},
	))

	// --- QueryService ---
	mux.HandleFunc("POST /api/query", handle(
		func() *pb.QueryRequest { return &pb.QueryRequest{} },
		func(ctx context.Context, r *pb.QueryRequest) (*pb.QueryResponse, error) {
			return g.query.Query(ctx, r)
		},
	))

	// Text search: the console asks in words, the gateway embeds with the
	// knowledge base's OWN embed config and forwards the vector to /api/query's
	// service. It is not a proto message on purpose — the wire contract stays
	// "a vector", and this is a convenience for callers that have no embedder of
	// their own (web/src/api/queries.ts describes the same split from the UI side).
	mux.HandleFunc("POST /api/query-text", g.handleQueryText)

	// --- StorageAdminService ---
	mux.HandleFunc("GET /api/storage/directory", func(w http.ResponseWriter, r *http.Request) {
		req := &pb.GetStorageDirectoryRequest{
			KnowledgeBaseId: r.URL.Query().Get("knowledge_base_id"),
		}
		if rawNodeID := strings.TrimSpace(r.URL.Query().Get("node_id")); rawNodeID != "" {
			nid, err := strconv.ParseInt(rawNodeID, 10, 64)
			if err != nil {
				writeError(w, status.Errorf(codes.InvalidArgument, "invalid node_id %q", rawNodeID))
				return
			}
			req.NodeId = nid
		}
		resp, err := g.storageAdmin.GetDirectory(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("POST /api/storage/nodes/register", handle(
		func() *pb.RegisterStorageNodesRequest { return &pb.RegisterStorageNodesRequest{} },
		func(ctx context.Context, r *pb.RegisterStorageNodesRequest) (*pb.StorageAdminResult, error) {
			return g.storageAdmin.RegisterNodes(ctx, r)
		},
	))
	mux.HandleFunc("POST /api/storage/nodes/{node_id}/manage", func(w http.ResponseWriter, r *http.Request) {
		nid, err := strconv.ParseInt(r.PathValue("node_id"), 10, 64)
		if err != nil {
			writeError(w, status.Errorf(codes.InvalidArgument, "invalid node_id %q", r.PathValue("node_id")))
			return
		}
		req := &pb.ManageStorageNodeRequest{}
		if err := readBody(r, req); err != nil {
			writeError(w, err)
			return
		}
		req.NodeId = nid
		resp, err := g.storageAdmin.ManageNode(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("POST /api/storage/nodes/{node_id}/drain", func(w http.ResponseWriter, r *http.Request) {
		nid, err := strconv.ParseInt(r.PathValue("node_id"), 10, 64)
		if err != nil {
			writeError(w, status.Errorf(codes.InvalidArgument, "invalid node_id %q", r.PathValue("node_id")))
			return
		}
		req := &pb.DrainStorageNodeRequest{}
		if err := readBody(r, req); err != nil {
			writeError(w, err)
			return
		}
		req.NodeId = nid
		resp, err := g.storageAdmin.DrainNode(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
	mux.HandleFunc("POST /api/storage/migrations", handle(
		func() *pb.MigrateStorageKBRequest { return &pb.MigrateStorageKBRequest{} },
		func(ctx context.Context, r *pb.MigrateStorageKBRequest) (*pb.StorageAdminResult, error) {
			return g.storageAdmin.MigrateKB(ctx, r)
		},
	))
	mux.HandleFunc("POST /api/storage/migrations/{operation_id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		req := &pb.CancelStorageMigrationRequest{}
		if err := readBody(r, req); err != nil {
			writeError(w, err)
			return
		}
		req.OperationId = r.PathValue("operation_id")
		resp, err := g.storageAdmin.CancelMigration(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	})
}

func parseVersionDeleteMode(raw string) (pb.VersionDeleteMode, bool) {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	if v, ok := pb.VersionDeleteMode_value[upper]; ok {
		return pb.VersionDeleteMode(v), true
	}
	if v, ok := pb.VersionDeleteMode_value["VERSION_DELETE_MODE_"+upper]; ok {
		return pb.VersionDeleteMode(v), true
	}
	return pb.VersionDeleteMode_VERSION_DELETE_MODE_SUBTREE, false
}

// handle adapts a no-path-parameter gRPC method into an http.HandlerFunc.
func handle[Req, Resp proto.Message](
	newReq func() Req,
	call func(context.Context, Req) (Resp, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		req := newReq()
		if err := readBody(r, req); err != nil {
			writeError(w, err)
			return
		}
		resp, err := call(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	}
}

// handleWithID adapts a gRPC method whose request is built from the JSON
// body plus a knowledge_base_id path parameter.
func handleWithID[Req, Resp proto.Message](
	newReq func() Req,
	setID func(Req, string),
	call func(context.Context, Req) (Resp, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		req := newReq()
		if err := readBody(r, req); err != nil {
			writeError(w, err)
			return
		}
		setID(req, r.PathValue("id"))
		resp, err := call(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, resp)
	}
}

func readBody(r *http.Request, m proto.Message) error {
	if r.Body == nil {
		return nil
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return status.Error(codes.InvalidArgument, "failed to read body: "+err.Error())
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	opts := unmarshalOpts
	if _, create := m.(*pb.CreateKnowledgeBaseRequest); create {
		// A discarded enum name would silently create an immutable FP16 index.
		opts.DiscardUnknown = false
	}
	if err := opts.Unmarshal(body, m); err != nil {
		return status.Error(codes.InvalidArgument, "invalid JSON body: "+err.Error())
	}
	return nil
}

func writeJSON(w http.ResponseWriter, m proto.Message) {
	b, err := marshalOpts.Marshal(m)
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func writeError(w http.ResponseWriter, err error) {
	st, _ := status.FromError(err)
	httpCode := http.StatusInternalServerError
	switch st.Code() {
	case codes.InvalidArgument:
		httpCode = http.StatusBadRequest
	case codes.NotFound:
		httpCode = http.StatusNotFound
	case codes.FailedPrecondition:
		httpCode = http.StatusPreconditionFailed
	case codes.Unauthenticated:
		httpCode = http.StatusUnauthorized
	case codes.PermissionDenied:
		httpCode = http.StatusForbidden
	case codes.Unavailable:
		httpCode = http.StatusServiceUnavailable
	case codes.Unimplemented:
		httpCode = http.StatusNotImplemented
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpCode)
	// reason is the stable wire name (internal/errors). grpc_code alone cannot tell a
	// caller what to do: parent_not_durable and version_is_active are both
	// FailedPrecondition, and only the first is worth waiting out.
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":     st.Message(),
		"grpc_code": st.Code().String(),
		"reason":    stratumerrors.ReasonOf(err),
	})
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
		if r.URL.Path != "/favicon.ico" {
			log.Printf("%s %s", r.Method, r.URL.Path)
		}
	})
}

// withCredential carries the caller's credential across the HTTP → gRPC
// boundary.
//
// The gateway is the client-facing door for the console, but it performs no
// authentication of its own: the service station does (§9.3(5)), and it can only
// decide anything if the credential reaches it. Without this the station sees
// every console request as anonymous — so a deployment that turned authentication
// on either refuses the whole console, or, worse, is configured to accept
// anonymous calls, which is the state H3 of docs/参考/code-review-2026-09-24.md
// describes: a gate that never sees the credential cannot be a gate.
//
// fallback is the console's own credential (-station-token). A page cannot carry
// an API key of its own, and the console is trusted to the same degree the
// gateway process is — it can already start and stop services through /ops.
// A request that DOES carry an Authorization header (the API path, and any
// integration that uses the gateway as a plain HTTP front end) keeps its own
// credential: the fallback must never upgrade a caller.
//
// That last sentence is a rule to ENFORCE, not to assert (C1 of
// docs/参考/code-review-2026-10-18.md). scripts/gateway.sh mints the fallback token with
// `kb_ids: ["*"]` — it has to, because kb ids are generated server-side and no static
// table can name the ones that do not exist yet — so handing it to every request that
// lacks an Authorization header turns "anonymous" into "read and write every
// knowledge base". The container shape publishes :8081 on the host
// (`-p ${PORT}:8081 -http-addr 0.0.0.0:8081`), where "anyone who can reach the port"
// is not a small set.
//
// So the fallback now applies only to the console's own pages: /api/* calls from a
// same-origin document. Static assets are served untouched, and any other anonymous
// /api/ request gets 401 instead of the console's identity.
func withCredential(fallback string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := strings.TrimSpace(r.Header.Get("Authorization"))
			if token == "" && fallback != "" && strings.HasPrefix(r.URL.Path, "/api/") {
				if !consoleSameOrigin(r) {
					writeOpsError(w, http.StatusUnauthorized,
						"this endpoint requires an Authorization header: the console's own credential "+
							"is applied only to same-origin requests from the console's pages")
					return
				}
				token = fallback
			}
			if token != "" {
				r = r.WithContext(metadata.AppendToOutgoingContext(r.Context(), authmeta.CredentialMetadataKey, token))
			}
			next.ServeHTTP(w, r)
		})
	}
}

// consoleSameOrigin reports whether a request came from the console's own pages.
//
// The fallback credential is a privilege decision (see withCredential), so "is this
// the console?" has to be answered from something a page cannot forge. Both headers
// below are chosen by the BROWSER, not by script: a page on another origin can only
// ever ask for "cross-site"/"same-site", and cannot set either to a same-origin value.
func consoleSameOrigin(r *http.Request) bool {
	// Fetch Metadata: sent by every current browser.
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" {
		return site == "same-origin"
	}
	// Older browsers: Origin, which same-origin fetch/XHR sends for non-GET methods.
	// A request carrying neither header is not a browser page at all — curl, a script,
	// a bot — and must not receive the console's identity.
	if origin := r.Header.Get("Origin"); origin != "" {
		return sameOriginAsRequest(origin, r.Host)
	}
	return false
}

// noCacheStatic disables browser caching for the frontend assets, so that
// after a rebuild (or a gateway restart) the browser always fetches the
// current files instead of serving a stale cached copy.
func noCacheStatic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		next.ServeHTTP(w, r)
	})
}

// queryTextRequest is the body of POST /api/query-text.
type queryTextRequest struct {
	KnowledgeBaseID string   `json:"knowledge_base_id"`
	Text            string   `json:"text"`
	TopK            int32    `json:"top_k"`
	Threshold       *float32 `json:"threshold,omitempty"`
	// VersionID is a string because protojson encodes int64 as a JSON string, and
	// the console passes back the value it read from a response verbatim.
	VersionID   *string `json:"version_id,omitempty"`
	Aggregation string  `json:"aggregation,omitempty"`
}

// handleQueryText embeds the text with the knowledge base's own embed config and
// forwards the resulting vector to QueryService.
//
// The embed config comes from the knowledge base, never from the request: a
// caller may choose WHAT to ask, but only the knowledge base decides HOW its text
// is turned into vectors — a model chosen per request could silently answer from
// a different vector space, and similarity across two models means nothing.
func (g *gateway) handleQueryText(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var body queryTextRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, status.Error(codes.InvalidArgument, "invalid JSON body: "+err.Error()))
		return
	}
	if body.KnowledgeBaseID == "" {
		writeError(w, status.Error(codes.InvalidArgument, "knowledge_base_id is required"))
		return
	}
	if strings.TrimSpace(body.Text) == "" {
		writeError(w, status.Error(codes.InvalidArgument, "text is required"))
		return
	}

	kbResp, err := g.kb.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: body.KnowledgeBaseID})
	if err != nil {
		writeError(w, err)
		return
	}
	cfg := kbResp.GetKnowledgeBase().GetEmbedConfig()
	if cfg.GetServiceAddr() == "" {
		writeError(w, status.Error(codes.FailedPrecondition,
			"this knowledge base has no embed service configured, so its text cannot be embedded here"))
		return
	}

	chunkID := queryChunkID(body.Text, cfg.GetModelId())
	vectors, err := g.embedClientFor(cfg.GetServiceAddr()).Embed(ctx,
		[]types.Chunk{{ChunkID: chunkID, Content: body.Text}})
	if err != nil {
		// No silent fallback. A vector the index never saw would still return
		// results, and those results would be meaningless rather than empty —
		// worse than an error. Say what could not be reached and what to do.
		writeError(w, status.Errorf(codes.Unavailable,
			"cannot embed the query text: %v (the gateway has to be able to reach the knowledge base's embed service at %s; otherwise embed the text yourself and call POST /api/query)",
			err, cfg.GetServiceAddr()))
		return
	}
	vector, ok := vectors[chunkID]
	if !ok {
		writeError(w, status.Error(codes.Internal, "the embed service returned no vector for the query text"))
		return
	}

	q := &pb.QueryRequest{
		KnowledgeBaseId: body.KnowledgeBaseID,
		Vector:          vector,
		TopK:            body.TopK,
		Threshold:       body.Threshold,
	}
	if body.VersionID != nil {
		v, err := strconv.ParseInt(*body.VersionID, 10, 64)
		if err != nil {
			writeError(w, status.Errorf(codes.InvalidArgument, "version_id %q is not a number", *body.VersionID))
			return
		}
		q.VersionId = &v
	}
	if body.Aggregation != "" {
		v, ok := pb.AggregationMethod_value[body.Aggregation]
		if !ok {
			writeError(w, status.Errorf(codes.InvalidArgument, "unknown aggregation %q", body.Aggregation))
			return
		}
		q.Aggregation = pb.AggregationMethod(v)
	}

	resp, err := g.query.Query(ctx, q)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, resp)
}

// queryChunkID is the id the embed layer keys a chunk by: SHA-256 of the text plus
// the knowledge base's model id — the same rule internal/splitter applies to
// document chunks. It has to match, or the embed service would compute a vector
// under one key while we look it up under another.
func queryChunkID(text, modelID string) string {
	sum := sha256.Sum256([]byte(text + modelID))
	return hex.EncodeToString(sum[:])
}
