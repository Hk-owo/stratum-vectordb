package client

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	pb "stratum/api/proto/stratum"
	"stratum/internal/rpcpool"
)

// Client talks to a Stratum cluster through ONE address: the service station,
// or any control node when the deployment has no station. Every call it makes is
// a plain RPC — what makes it a client rather than a wrapper is that it also
// keeps the caller's half of the contract: the local record, and the decision
// that only the caller can make (docs/参考/client-integration-guide.md §1).
type Client struct {
	conn  *grpc.ClientConn
	addr  string
	kb    pb.KnowledgeBaseServiceClient
	query pb.QueryServiceClient
	admin pb.AdminServiceClient
	store *Store
	token string
	cache QueryCache

	// now and newID are injectable so tests can hold the clock and the key
	// generator still.
	now   func() time.Time
	newID func() string
}

// DialOption customizes a Client created by Dial.
type DialOption func(*dialConfig)

type dialConfig struct {
	token              string
	allowInsecureToken bool
	cache              QueryCache
}

// WithToken attaches a service-station credential to every outbound RPC.
// Accepts either a raw token or a "Bearer <token>" value.
//
// Because rpcpool.DefaultDialer currently uses plaintext gRPC, Dial refuses to
// send a token to non-loopback addresses unless WithAllowInsecureToken(true) is
// explicitly set (CWE-319 protection).
func WithToken(token string) DialOption {
	return func(cfg *dialConfig) {
		cfg.token = strings.TrimSpace(token)
	}
}

// WithAllowInsecureToken explicitly permits sending a Bearer token over a
// plaintext connection to a non-loopback address (e.g. inside a trusted private
// network or behind an external TLS tunnel).
func WithAllowInsecureToken(allow bool) DialOption {
	return func(cfg *dialConfig) {
		cfg.allowInsecureToken = allow
	}
}

// WithQueryCache attaches an optional client-side query cache for immutable
// versioned queries.
func WithQueryCache(cache QueryCache) DialOption {
	return func(cfg *dialConfig) {
		cfg.cache = cache
	}
}

// isLoopbackAddr reports whether addr targets the local loopback interface.
func isLoopbackAddr(addr string) bool {
	host := strings.TrimSpace(addr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Dial connects to addr and records this client's work under stateDir.
func Dial(addr, stateDir string, opts ...DialOption) (*Client, error) {
	var cfg dialConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.token != "" && !cfg.allowInsecureToken && !isLoopbackAddr(addr) {
		return nil, fmt.Errorf("client: refusing to send auth token over plaintext connection to remote address %q (use a loopback address, TLS tunnel, or WithAllowInsecureToken(true))", addr)
	}
	conn, err := rpcpool.DefaultDialer().Dial(addr)
	if err != nil {
		return nil, fmt.Errorf("client: dial %s: %w", addr, err)
	}
	store, err := NewStore(stateDir)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &Client{
		conn:  conn,
		addr:  strings.TrimSpace(addr),
		kb:    pb.NewKnowledgeBaseServiceClient(conn),
		query: pb.NewQueryServiceClient(conn),
		admin: pb.NewAdminServiceClient(conn),
		store: store,
		token: cfg.token,
		cache: cfg.cache,
		now:   time.Now,
		newID: newRequestID,
	}, nil
}

// AuthContext returns ctx with the client's station credential attached (if set).
func (c *Client) AuthContext(ctx context.Context) context.Context {
	if c.token == "" {
		return ctx
	}
	val := c.token
	if !strings.HasPrefix(strings.ToLower(val), "bearer ") {
		val = "Bearer " + val
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", val)
}

// QueryCache returns the configured query cache, or nil if caching is disabled.
func (c *Client) QueryCache() QueryCache { return c.cache }

// KBClient exposes the underlying KnowledgeBaseService gRPC client.
func (c *Client) KBClient() pb.KnowledgeBaseServiceClient { return c.kb }

// QueryClient exposes the underlying QueryService gRPC client.
func (c *Client) QueryClient() pb.QueryServiceClient { return c.query }

// AdminClient exposes the underlying AdminService gRPC client.
func (c *Client) AdminClient() pb.AdminServiceClient { return c.admin }

// Close releases the connection. The local records stay on disk, which is the
// point: they outlive this process.
func (c *Client) Close() error { return c.conn.Close() }

// Store exposes the local records so a caller can list or inspect them.
func (c *Client) Store() *Store { return c.store }

// KBCreateOption configures creation without changing existing KB placement.
type KBCreateOption func(*pb.CreateKnowledgeBaseRequest)

// WithStorageReplicas sets the initial physical replica IDs of a new KB.
func WithStorageReplicas(ids ...int64) KBCreateOption {
	copyIDs := append([]int64(nil), ids...)
	return func(req *pb.CreateKnowledgeBaseRequest) { req.StorageReplicaIds = append([]int64(nil), copyIDs...) }
}

// WithMaxVersions sets an optional upper bound on live (non-deleting) versions
// kept for a new KB (0 means unbounded).
func WithMaxVersions(maxVersions int32) KBCreateOption {
	return func(req *pb.CreateKnowledgeBaseRequest) { req.MaxVersions = maxVersions }
}

// CreateKnowledgeBase provisions a KB. Chunking retains the existing defaults;
// callers may explicitly select the initial physical replica IDs.
func (c *Client) CreateKnowledgeBase(ctx context.Context, name, embedAddr, modelID string, opts ...KBCreateOption) (string, error) {
	req := &pb.CreateKnowledgeBaseRequest{
		Name:             name,
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      &pb.EmbedConfig{ServiceAddr: embedAddr, ModelId: modelID},
	}
	for _, opt := range opts {
		opt(req)
	}
	resp, err := c.kb.CreateKnowledgeBase(c.AuthContext(ctx), req)
	if err != nil {
		return "", fmt.Errorf("client: CreateKnowledgeBase: %w", err)
	}
	return resp.GetKnowledgeBaseId(), nil
}

// UpdateKnowledgeBaseMaxVersions dynamically updates the live version cap for
// kbID (0 = unbounded). It returns the version IDs immediately marked Deleting
// (cleaned up asynchronously) and the remaining live version count.
func (c *Client) UpdateKnowledgeBaseMaxVersions(ctx context.Context, kbID string, maxVersions int32) ([]int64, int32, error) {
	resp, err := c.kb.UpdateKnowledgeBaseMaxVersions(c.AuthContext(ctx), &pb.UpdateKnowledgeBaseMaxVersionsRequest{
		KnowledgeBaseId: kbID,
		MaxVersions:     maxVersions,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("client: UpdateKnowledgeBaseMaxVersions: %w", err)
	}
	return resp.GetPrunedVersionIds(), resp.GetLiveVersionCount(), nil
}

// Submit sends one batch and records it locally. Two orderings are deliberate:
//
//   - the record is written BEFORE the request leaves. A submission the cluster
//     accepted but nobody wrote down is exactly the write that can never be
//     recovered, and the window between the two is the caller's only chance to
//     create one;
//   - the idempotency key is minted here, not by the server, so the caller knows
//     it even if the response never arrives (the server echoes it back as well,
//     §7 Step 4 — both ends now agree on the same value).
func (c *Client) Submit(ctx context.Context, kbID string, changes []Change) (PendingWrite, error) {
	return c.SubmitWithParent(ctx, kbID, 0, changes)
}

// SubmitWithParent sends one batch anchored on parentVersionID (0 for root) and
// records it locally so a subsequent Resend preserves both the idempotency key
// and the chosen parent version.
func (c *Client) SubmitWithParent(ctx context.Context, kbID string, parentVersionID int64, changes []Change) (PendingWrite, error) {
	if parentVersionID < 0 {
		return PendingWrite{}, fmt.Errorf("client: invalid negative parent_version_id %d", parentVersionID)
	}
	if len(changes) == 0 {
		return PendingWrite{}, fmt.Errorf("client: Submit with no changes: the server refuses an empty batch (empty_changes)")
	}
	for _, ch := range changes {
		if _, err := ch.ToProto(); err != nil {
			return PendingWrite{}, err // validate before recording anything
		}
	}

	key := c.newID()
	record := PendingWrite{
		ID:              key,
		KnowledgeBaseID: kbID,
		TargetAddr:      c.addr,
		ParentVersionID: parentVersionID,
		ClientRequestID: key,
		Changes:         changes,
		SubmittedAt:     c.now(),
	}
	if err := c.store.Upsert(record); err != nil {
		return PendingWrite{}, err
	}

	versionID, err := c.createVersion(ctx, record)
	if err != nil {
		// The record stays, with VersionID still zero: the caller has a key and
		// its changes, so it can re-send under the same key and land on the same
		// version the first attempt may still be allocating.
		return record, err
	}
	record.VersionID = versionID
	if err := c.store.Upsert(record); err != nil {
		return record, err
	}
	return record, nil
}

// createVersion is the one write call, shared by Submit and Resend: a re-send
// must not differ from the original, or it stops being a re-send.
func (c *Client) createVersion(ctx context.Context, w PendingWrite) (int64, error) {
	pbChanges := make([]*pb.DocChange, 0, len(w.Changes))
	for _, ch := range w.Changes {
		out, err := ch.ToProto()
		if err != nil {
			return 0, err
		}
		pbChanges = append(pbChanges, out)
	}
	resp, err := c.kb.CreateVersion(c.AuthContext(ctx), &pb.CreateVersionRequest{
		KnowledgeBaseId: w.KnowledgeBaseID,
		ParentVersionId: w.ParentVersionID,
		ClientRequestId: w.ClientRequestID,
		Changes:         pbChanges,
	})
	if err != nil {
		return 0, fmt.Errorf("client: CreateVersion(%s): %w", w.KnowledgeBaseID, err)
	}
	return resp.GetVersionId(), nil
}

// Resend re-sends a recorded batch under the SAME key, which is what makes the
// retry idempotent: the same version comes back instead of a second one.
func (c *Client) Resend(ctx context.Context, id string) (PendingWrite, error) {
	w, ok, err := c.store.Get(id)
	if err != nil {
		return PendingWrite{}, err
	}
	if !ok {
		return PendingWrite{}, fmt.Errorf("client: no pending write %s", id)
	}
	if w.Settled {
		return w, fmt.Errorf("client: %s is already settled (discarded or completed) and cannot be re-sent", id)
	}
	if len(w.Changes) == 0 {
		// Not an error the caller can retry through: without the changes there is
		// nothing to re-send, and only Discard is left.
		return w, fmt.Errorf("client: %s has no recorded changes; this process can only discard it now", id)
	}

	versionID, err := c.createVersion(ctx, w)
	if err != nil {
		return w, err
	}
	if w.VersionID != 0 && versionID != w.VersionID {
		// The server must hand back the same version for the same key. Saying so
		// beats overwriting the record: a disagreement here means the record and
		// the cluster read the same key differently.
		return w, fmt.Errorf("client: re-send under key %s allocated version %d, but the record holds %d",
			w.ClientRequestID, versionID, w.VersionID)
	}
	w.VersionID = versionID
	if err := c.store.Upsert(w); err != nil {
		return w, err
	}
	return w, nil
}

// AwaitOnce asks the cluster once about a recorded batch.
func (c *Client) AwaitOnce(ctx context.Context, id string) (PendingWrite, *pb.AwaitVersionResponse, error) {
	w, ok, err := c.store.Get(id)
	if err != nil {
		return PendingWrite{}, nil, err
	}
	if !ok {
		return PendingWrite{}, nil, fmt.Errorf("client: no pending write %s", id)
	}
	if w.VersionID == 0 {
		return w, nil, fmt.Errorf("client: %s has no version yet; its submission did not come back — re-send it (same key) first", id)
	}
	resp, err := c.kb.AwaitVersion(c.AuthContext(ctx), &pb.AwaitVersionRequest{
		KnowledgeBaseId: w.KnowledgeBaseID,
		VersionId:       w.VersionID,
		Target:          pb.AwaitTarget_AWAIT_TARGET_QUERYABLE,
		WaitTimeoutMs:   int64(awaitCallWindow / time.Millisecond),
	})
	if err != nil {
		return w, nil, fmt.Errorf("client: AwaitVersion(%s/%d): %w", w.KnowledgeBaseID, w.VersionID, err)
	}
	return w, resp, nil
}

const (
	// awaitCallWindow is what this client asks the server to wait per call. The
	// server caps it anyway; asking for the cap means fewer round trips.
	awaitCallWindow = 5 * time.Second
	// awaitBreath is the pause between calls when the answer was "wait".
	awaitBreath = 200 * time.Millisecond
)

// Decision is what the caller should do about a recorded batch right now.
func (c *Client) Decision(ctx context.Context, id string) (Decision, *pb.AwaitVersionResponse, error) {
	w, resp, err := c.AwaitOnce(ctx, id)
	if err != nil {
		return DecisionWait, nil, err
	}
	return Decide(resp, len(w.Changes) > 0), resp, nil
}

// WaitUntilSettled polls until the batch reaches a decision that is not WAIT.
//
// It returns the decision and does NOT act on it. Re-sending and discarding are
// the caller's calls to make — that is the entire point of §2.1 — so a library
// that silently did either would be making them behind the caller's back.
func (c *Client) WaitUntilSettled(ctx context.Context, id string, timeout time.Duration) (Decision, *pb.AwaitVersionResponse, error) {
	deadline := time.Now().Add(timeout)
	for {
		decision, resp, err := c.Decision(ctx, id)
		if err != nil {
			return DecisionWait, nil, err
		}
		if decision != DecisionWait {
			return decision, resp, nil
		}
		if !time.Now().Before(deadline) {
			return DecisionWait, resp, fmt.Errorf("client: %s did not settle within %s", id, timeout)
		}
		select {
		case <-time.After(awaitBreath):
		case <-ctx.Done():
			return DecisionWait, resp, ctx.Err()
		}
	}
}

// Discard abandons a version whose write never landed.
//
// It is the caller's last move for a batch it cannot re-send; a version whose
// data did land is refused by the server (version_not_pending), and that refusal
// is passed through rather than retried — DeleteVersion is the right call there,
// and this client deliberately does not guess between them.
func (c *Client) Discard(ctx context.Context, id string) error {
	w, ok, err := c.store.Get(id)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("client: no pending write %s", id)
	}
	if w.VersionID == 0 {
		return fmt.Errorf("client: %s has no version to discard (its submission never came back)", id)
	}
	if _, err := c.kb.DiscardVersion(c.AuthContext(ctx), &pb.DiscardVersionRequest{
		KnowledgeBaseId: w.KnowledgeBaseID,
		VersionId:       w.VersionID,
	}); err != nil {
		return fmt.Errorf("client: DiscardVersion(%s/%d): %w", w.KnowledgeBaseID, w.VersionID, err)
	}
	w.Settled = true
	return c.store.Upsert(w)
}

// ForgetChanges drops the local copy of a batch's changes while keeping the key
// and version number.
//
// It exists because "my own data is gone" is a thing that happens to callers, and
// a client that cannot represent it would push callers into lying to themselves:
// after this call the record still identifies the version, but no re-send is
// possible, which is exactly the state Decide's haveChanges argument describes.
func (c *Client) ForgetChanges(id string) error {
	w, ok, err := c.store.Get(id)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("client: no pending write %s", id)
	}
	w.Changes = nil
	return c.store.Upsert(w)
}

// MarkSettled records that a batch is finished with, so it stops showing up as
// work in progress.
func (c *Client) MarkSettled(id string) error {
	w, ok, err := c.store.Get(id)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("client: no pending write %s", id)
	}
	w.Settled = true
	return c.store.Upsert(w)
}

// QueryOptions configures a vector query executed through QueryWithOptions.
type QueryOptions struct {
	KnowledgeBaseID string
	VersionID       int64 // 0 means active version (never served from cache before RPC)
	Vector          []float32
	TopK            int32
	Threshold       *float32
	Aggregation     pb.AggregationMethod
	BypassCache     bool
}

// QueryWithOptions executes a vector query with optional client-side caching.
//
// Cache semantics:
//   - Only requests explicitly pinned to VersionID > 0 may hit the local cache.
//   - Unpinned queries (VersionID == 0) always go to the service station, then
//     populate the cache under the concrete resp.VersionId returned by the server.
//   - Responses flagged storage_degraded are never cached.
func (c *Client) QueryWithOptions(ctx context.Context, opts QueryOptions) (*pb.QueryResponse, bool, error) {
	if opts.VersionID < 0 {
		return nil, false, fmt.Errorf("client: invalid negative version_id %d", opts.VersionID)
	}
	req := &pb.QueryRequest{
		KnowledgeBaseId: opts.KnowledgeBaseID,
		Vector:          opts.Vector,
		TopK:            opts.TopK,
		Aggregation:     opts.Aggregation,
	}
	if opts.VersionID > 0 {
		v := opts.VersionID
		req.VersionId = &v
	}
	if opts.Threshold != nil {
		t := *opts.Threshold
		req.Threshold = &t
	}

	if c.cache != nil && !opts.BypassCache && opts.VersionID > 0 {
		key := NewQueryCacheKey(req, opts.VersionID)
		if cached, ok, err := c.cache.Get(ctx, key); err == nil && ok {
			return cached, true, nil
		}
	}

	resp, err := c.query.Query(c.AuthContext(ctx), req)
	if err != nil {
		return nil, false, fmt.Errorf("client: Query(%s): %w", opts.KnowledgeBaseID, err)
	}

	if c.cache != nil && !opts.BypassCache && !resp.GetStorageDegraded() && resp.GetVersionId() > 0 {
		key := NewQueryCacheKey(req, resp.GetVersionId())
		_ = c.cache.Put(ctx, key, resp)
	}
	return resp, false, nil
}

// Query asks one vector question. The vector is the caller's: Stratum never
// embeds a query for anyone (docs/参考/client-integration-guide.md §6).
// Quantized scores are approximate. To rerank in the application, request
// more candidate documents than the final result count.
func (c *Client) Query(ctx context.Context, kbID string, versionID int64, vector []float32, topK int) (*pb.QueryResponse, error) {
	resp, _, err := c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: kbID,
		VersionID:       versionID,
		Vector:          vector,
		TopK:            int32(topK),
	})
	return resp, err
}

// ListFailedVersions returns the versions the control layer declared
// FAILED_PERMANENT, each with the cause chain that says which half died
// (docs/参考/历史/Stratum_设计文档v13.md §10.1). An empty knowledgeBaseID asks across every
// knowledge base — "this one has a version stuck" and "is anything else stuck?"
// are different questions, and both are worth answering.
//
// A read: nothing retries or abandons anything on its own. That decision is the
// operator's, which is the whole point of the verdict being terminal for machines.
func (c *Client) ListFailedVersions(ctx context.Context, knowledgeBaseID string) ([]*pb.FailedVersion, error) {
	resp, err := c.admin.ListFailedVersions(c.AuthContext(ctx), &pb.ListFailedVersionsRequest{KnowledgeBaseId: knowledgeBaseID})
	if err != nil {
		return nil, fmt.Errorf("client: list failed versions: %w", err)
	}
	return resp.GetVersions(), nil
}

// ForceAbandonVersion abandons a DATA_FAILED_PERMANENT version: it leaves the chain under
// DeleteVersion's SINGLE semantics (any child is spliced onto its parent), and the
// physical cleanup runs asynchronously. Returns the versions marked for deletion.
//
// Only a version carrying a verdict can be abandoned — a healthy version is
// DeleteVersion's business, and the server refuses it here.
func (c *Client) ForceAbandonVersion(ctx context.Context, knowledgeBaseID string, versionID int64) ([]int64, error) {
	resp, err := c.admin.ForceAbandonVersion(c.AuthContext(ctx), &pb.ForceAbandonVersionRequest{
		KnowledgeBaseId: knowledgeBaseID,
		VersionId:       versionID,
	})
	if err != nil {
		return nil, fmt.Errorf("client: force abandon version %d: %w", versionID, err)
	}
	return resp.GetDeletedVersionIds(), nil
}

// StorageAdmin exposes cluster storage management through the same station.
// Calls require an explicit storage_admin credential when station auth is enabled.
func (c *Client) StorageAdmin() pb.StorageAdminServiceClient {
	return pb.NewStorageAdminServiceClient(c.conn)
}
