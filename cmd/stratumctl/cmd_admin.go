package main

import (
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"

	pb "stratum/api/proto/stratum"
)

func (a *app) runAdmin(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl admin <health|status|cluster|failed|abandon|gc>")
	}
	switch args[0] {
	case "health":
		return a.cmdAdminHealth()
	case "status":
		return a.cmdAdminStatus()
	case "cluster":
		return a.cmdAdminCluster()
	case "failed":
		return a.cmdAdminFailed(args[1:])
	case "abandon":
		return a.cmdAdminAbandon(args[1:])
	case "gc":
		return a.cmdAdminGC(args[1:])
	default:
		return fmt.Errorf("unknown admin subcommand %q", args[0])
	}
}

func (a *app) cmdAdminHealth() error {
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.AdminClient().HealthCheck(c.AuthContext(ctx), &pb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		if err := a.printProtoJSON(resp); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(a.stdout, "status=%s details=%s\n", resp.GetStatus().String(), resp.GetDetails()); err != nil {
			return err
		}
	}
	if resp.GetStatus() != pb.HealthStatus_HEALTH_STATUS_HEALTHY {
		return fmt.Errorf("cluster health is %s", resp.GetStatus().String())
	}
	return nil
}

func (a *app) cmdAdminStatus() error {
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.AdminClient().GetSystemStatus(c.AuthContext(ctx), &pb.GetSystemStatusRequest{})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		if err := a.printProtoJSON(resp); err != nil {
			return err
		}
	} else {
		rows := [][]string{
			{"health", resp.GetHealth().GetStatus().String()},
			{"details", resp.GetHealth().GetDetails()},
			{"node_state", resp.GetNodeState().GetState()},
			{"redundancy", resp.GetNodeState().GetRedundancy()},
			{"loaded_indexes", strconv.Itoa(int(resp.GetResourceUsage().GetLoadedIndexCount()))},
			{"delete_failed_kbs", strconv.Itoa(len(resp.GetDeleteFailedKbs()))},
			{"deleting_versions", strconv.Itoa(len(resp.GetDeletingVersions()))},
			{"data_missing_versions", strconv.Itoa(len(resp.GetDataMissingVersions()))},
			{"failed_permanent_versions", strconv.Itoa(len(resp.GetFailedPermanentVersions()))},
			{"wal_alerts", strconv.Itoa(len(resp.GetWalAlerts()))},
		}
		if err := a.printTable([]string{"FIELD", "VALUE"}, rows); err != nil {
			return err
		}
	}
	if len(resp.GetDeleteFailedKbs()) > 0 || len(resp.GetDataMissingVersions()) > 0 || len(resp.GetFailedPermanentVersions()) > 0 {
		return fmt.Errorf("system requires operator attention (delete_failed_kbs=%d data_missing=%d failed_permanent=%d)",
			len(resp.GetDeleteFailedKbs()), len(resp.GetDataMissingVersions()), len(resp.GetFailedPermanentVersions()))
	}
	return nil
}

func (a *app) cmdAdminCluster() error {
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.AdminClient().GetClusterStatus(c.AuthContext(ctx), &pb.GetClusterStatusRequest{})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	rows := [][]string{
		{"node_id", strconv.FormatInt(resp.GetNodeId(), 10)},
		{"has_leader", strconv.FormatBool(resp.GetHasLeader())},
		{"leader_id", strconv.FormatInt(resp.GetLeaderId(), 10)},
		{"member_count", strconv.FormatInt(resp.GetMemberCount(), 10)},
	}
	return a.printTable([]string{"FIELD", "VALUE"}, rows)
}

func (a *app) cmdAdminFailed(args []string) error {
	kbID := ""
	if len(args) == 1 {
		kbID = args[0]
	} else if len(args) > 1 {
		return errors.New("usage: stratumctl admin failed [kb-id]")
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.AdminClient().ListFailedVersions(c.AuthContext(ctx), &pb.ListFailedVersionsRequest{
		KnowledgeBaseId: kbID,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	rows := make([][]string, 0, len(resp.GetVersions()))
	for _, v := range resp.GetVersions() {
		rows = append(rows, []string{
			v.GetKbId(),
			strconv.FormatInt(v.GetVersionId(), 10),
			strconv.Itoa(int(v.GetFailureCount())),
			v.GetReason(),
		})
	}
	return a.printTable([]string{"KB_ID", "VERSION", "FAILURES", "REASON"}, rows)
}

func (a *app) cmdAdminAbandon(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: stratumctl admin abandon <kb-id> <version-id>")
	}
	kbID := args[0]
	verID, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid version-id %q: %w", args[1], err)
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.AdminClient().ForceAbandonVersion(c.AuthContext(ctx), &pb.ForceAbandonVersionRequest{
		KnowledgeBaseId: kbID,
		VersionId:       verID,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "abandoned %s/%d (deleted=%v)\n", kbID, verID, resp.GetDeletedVersionIds())
	return err
}

func (a *app) cmdAdminGC(args []string) error {
	fs := flag.NewFlagSet("admin gc", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	kbID := fs.String("kb", "", "optional knowledge base ID (empty = sweep all)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.AdminClient().TriggerGC(c.AuthContext(ctx), &pb.TriggerGCRequest{
		KnowledgeBaseId: *kbID,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	rows := [][]string{
		{"epoch", strconv.FormatUint(resp.GetEpoch(), 10)},
		{"live_versions", strconv.Itoa(int(resp.GetLiveVersions()))},
		{"marked_docs", strconv.Itoa(int(resp.GetMarkedDocs()))},
		{"marked_chunks", strconv.Itoa(int(resp.GetMarkedChunks()))},
		{"reclaimed_chunks", strconv.Itoa(int(resp.GetReclaimedChunks()))},
		{"reclaimed_doc_records", strconv.Itoa(int(resp.GetReclaimedDocRecords()))},
		{"reclaimed_derived_files", strconv.Itoa(int(resp.GetReclaimedDerivedFiles()))},
	}
	return a.printTable([]string{"FIELD", "VALUE"}, rows)
}

func (a *app) runStorage(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl storage <dir|register|node|migrate|cancel-migration|drain>")
	}
	switch args[0] {
	case "dir":
		return a.cmdStorageDir()
	case "register":
		return a.cmdStorageRegister(args[1:])
	case "node":
		return a.cmdStorageNode(args[1:])
	case "migrate":
		return a.cmdStorageMigrate(args[1:])
	case "cancel-migration":
		return a.cmdStorageCancelMigration(args[1:])
	case "drain":
		return a.cmdStorageDrain(args[1:])
	default:
		return fmt.Errorf("unknown storage subcommand %q", args[0])
	}
}

func (a *app) cmdStorageDir() error {
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.StorageAdmin().GetDirectory(c.AuthContext(ctx), &pb.GetStorageDirectoryRequest{})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	if _, err := fmt.Fprintf(a.stdout, "revision=%d nodes=%d placements=%d migrations=%d\n",
		resp.GetRevision(), len(resp.GetNodes()), len(resp.GetPlacements()), len(resp.GetMigrations())); err != nil {
		return err
	}
	rows := make([][]string, 0, len(resp.GetNodes()))
	for _, n := range resp.GetNodes() {
		rows = append(rows, []string{
			strconv.FormatInt(n.GetNodeId(), 10),
			n.GetAddress(),
			n.GetManagementState(),
		})
	}
	return a.printTable([]string{"NODE_ID", "ADDRESS", "STATE"}, rows)
}

func (a *app) cmdStorageRegister(args []string) error {
	fs := flag.NewFlagSet("storage register", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	expectedRev := fs.Uint64("expected-revision", 0, "expected directory revision")
	nodesSpec := fs.String("nodes", "", "comma-separated id=addr pairs (e.g. 11=127.0.0.1:7101,12=127.0.0.1:7102)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	entries, err := parseStorageNodeEntries(*nodesSpec)
	if err != nil {
		return err
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.StorageAdmin().RegisterNodes(c.AuthContext(ctx), &pb.RegisterStorageNodesRequest{
		ExpectedRevision: *expectedRev,
		Nodes:            entries,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "registered %d storage node(s)\n", len(entries))
	return err
}

func (a *app) cmdStorageNode(args []string) error {
	fs := flag.NewFlagSet("storage node", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	nodeID := fs.Int64("node-id", 0, "storage node ID (required)")
	action := fs.String("action", "", "action: drain|address|retire|block|confirm_revoked|resume (required)")
	expectedRev := fs.Uint64("expected-revision", 0, "expected directory revision")
	address := fs.String("address", "", "new address (for action=address)")
	opID := fs.String("operation-id", "", "operation ID")
	blockRev := fs.Uint64("block-revision", 0, "block revision")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *nodeID <= 0 || strings.TrimSpace(*action) == "" {
		return errors.New("storage node requires --node-id and --action")
	}
	if strings.TrimSpace(*action) == "address" && strings.TrimSpace(*address) == "" {
		return errors.New("storage node --action address requires non-empty --address")
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.StorageAdmin().ManageNode(c.AuthContext(ctx), &pb.ManageStorageNodeRequest{
		NodeId:           *nodeID,
		ExpectedRevision: *expectedRev,
		Action:           *action,
		Address:          *address,
		OperationId:      *opID,
		BlockRevision:    *blockRev,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "managed storage node %d action=%s\n", *nodeID, *action)
	return err
}

func (a *app) cmdStorageMigrate(args []string) error {
	fs := flag.NewFlagSet("storage migrate", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	opID := fs.String("operation-id", "", "operation ID (required)")
	kbID := fs.String("kb", "", "knowledge base ID (required)")
	expectedEpoch := fs.Uint64("expected-epoch", 0, "expected placement epoch (required; run '-o json storage dir' to inspect)")
	fromNode := fs.Int64("from", 0, "source node ID (required)")
	toNode := fs.Int64("to", 0, "destination node ID (required)")
	fault := fs.Bool("fault", false, "fault migration mode")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *opID == "" || *kbID == "" || *fromNode <= 0 || *toNode <= 0 || *expectedEpoch == 0 {
		return errors.New("storage migrate requires --operation-id, --kb, --expected-epoch (>0), --from, and --to (run '-o json storage dir' to get placement_epoch)")
	}
	if *fromNode == *toNode {
		return fmt.Errorf("storage migrate requires distinct --from and --to node IDs (got %d)", *fromNode)
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.StorageAdmin().MigrateKB(c.AuthContext(ctx), &pb.MigrateStorageKBRequest{
		OperationId:     *opID,
		KnowledgeBaseId: *kbID,
		ExpectedEpoch:   *expectedEpoch,
		FromNodeId:      *fromNode,
		ToNodeId:        *toNode,
		Fault:           *fault,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "started migration %s for %s (%d -> %d)\n", *opID, *kbID, *fromNode, *toNode)
	return err
}

func (a *app) cmdStorageCancelMigration(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: stratumctl storage cancel-migration <operation-id>")
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.StorageAdmin().CancelMigration(c.AuthContext(ctx), &pb.CancelStorageMigrationRequest{
		OperationId: args[0],
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "cancelled migration %s\n", args[0])
	return err
}

func (a *app) cmdStorageDrain(args []string) error {
	fs := flag.NewFlagSet("storage drain", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	opID := fs.String("operation-id", "", "operation ID (required)")
	nodeID := fs.Int64("node-id", 0, "storage node ID to drain (required)")
	expectedRev := fs.Uint64("expected-revision", 0, "expected directory revision")
	targets := fs.String("targets", "", "comma-separated target storage node IDs (required)")
	fault := fs.Bool("fault", false, "fault drain mode")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *opID == "" || *nodeID <= 0 {
		return errors.New("storage drain requires --operation-id and --node-id")
	}
	targetIDs, err := parseInt64CSV(*targets)
	if err != nil {
		return err
	}
	if len(targetIDs) == 0 {
		return errors.New("storage drain requires --targets with at least one target node ID")
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.StorageAdmin().DrainNode(c.AuthContext(ctx), &pb.DrainStorageNodeRequest{
		OperationId:      *opID,
		NodeId:           *nodeID,
		ExpectedRevision: *expectedRev,
		TargetNodeIds:    targetIDs,
		Fault:            *fault,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "started drain %s on storage node %d\n", *opID, *nodeID)
	return err
}

func parseStorageNodeEntries(spec string) ([]*pb.StorageNodeEntry, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, errors.New("storage register requires --nodes id=addr pairs")
	}
	parts := strings.Split(spec, ",")
	out := make([]*pb.StorageNodeEntry, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[1]) == "" {
			return nil, fmt.Errorf("invalid node spec %q (want id=addr)", p)
		}
		id, err := strconv.ParseInt(strings.TrimSpace(kv[0]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid node id %q: %w", kv[0], err)
		}
		out = append(out, &pb.StorageNodeEntry{
			NodeId:  id,
			Address: strings.TrimSpace(kv[1]),
		})
	}
	if len(out) == 0 {
		return nil, errors.New("no valid storage nodes parsed")
	}
	return out, nil
}
