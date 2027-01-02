package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	pb "stratum/api/proto/stratum"
	"stratum/client"
)

func (a *app) runVersion(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl version <list|create|await|rollback|delete|discard|rebuild|warmup>")
	}
	switch args[0] {
	case "list":
		return a.cmdVersionList(args[1:])
	case "create":
		return a.cmdVersionCreate(args[1:])
	case "await":
		return a.cmdVersionAwait(args[1:])
	case "rollback":
		return a.cmdVersionRollback(args[1:])
	case "delete":
		return a.cmdVersionDelete(args[1:])
	case "discard":
		return a.cmdVersionDiscard(args[1:])
	case "rebuild":
		return a.cmdVersionRebuild(args[1:])
	case "warmup":
		return a.cmdVersionWarmup(args[1:])
	default:
		return fmt.Errorf("unknown version subcommand %q", args[0])
	}
}

func (a *app) cmdVersionList(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: stratumctl version list <kb-id>")
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.KBClient().ListVersions(c.AuthContext(ctx), &pb.ListVersionsRequest{
		KnowledgeBaseId: args[0],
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
			strconv.FormatInt(v.GetVersionId(), 10),
			strconv.FormatInt(v.GetParentVersionId(), 10),
			v.GetDataStatus().String(),
			strconv.FormatBool(v.GetDeleting()),
			time.Unix(v.GetCreatedAt(), 0).UTC().Format(time.RFC3339),
		})
	}
	return a.printTable([]string{"VERSION", "PARENT", "DATA_STATUS", "DELETING", "CREATED_AT"}, rows)
}

func (a *app) cmdVersionCreate(args []string) error {
	fs := flag.NewFlagSet("version create", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	changesFile := fs.String("file", "", "path to JSON file of changes (or '-' for stdin)")
	addDocID := fs.String("add", "", "shorthand: add a single document with this doc_id")
	updateDocID := fs.String("update", "", "shorthand: update a single document with this doc_id")
	deleteDocID := fs.String("delete", "", "shorthand: delete a single document with this doc_id")
	content := fs.String("content", "", "document content for --add or --update")
	parentFlag := fs.Int64("parent", -1, "parent version ID (default: latest non-deleting chain tail, or 0 for empty KB)")
	wait := fs.Bool("wait", false, "wait until the version settles (DATA_DURABLE)")
	waitTimeout := fs.Duration("wait-timeout", 5*time.Minute, "timeout for --wait")

	if len(args) == 0 {
		return errors.New("usage: stratumctl version create <kb-id> [--parent N] [--file changes.json | --add doc --content ...]")
	}
	kbID := args[0]
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	parentProvided := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "parent" {
			parentProvided = true
		}
	})
	if parentProvided && *parentFlag < 0 {
		return fmt.Errorf("invalid --parent %d (must be >= 0)", *parentFlag)
	}

	changes, err := a.readChanges(*changesFile, *addDocID, *updateDocID, *deleteDocID, *content)
	if err != nil {
		return err
	}

	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	parentID := *parentFlag
	if !parentProvided {
		parentID, err = a.resolveDefaultParent(c, kbID)
		if err != nil {
			return err
		}
	}

	ctx, cancel := a.rpcContext()
	defer cancel()
	rec, err := c.SubmitWithParent(ctx, kbID, parentID, changes)
	if err != nil {
		return fmt.Errorf("submit failed (recorded locally as %s): %w", rec.ID, err)
	}

	if *wait {
		wctx, wcancel := context.WithTimeout(context.Background(), *waitTimeout)
		defer wcancel()
		decision, awaitResp, waitErr := c.WaitUntilSettled(wctx, rec.ID, *waitTimeout)
		if decision == client.DecisionDone {
			_ = c.MarkSettled(rec.ID)
		}
		if awaitResp != nil {
			if a.opts.output == "json" {
				if err := a.printJSON(map[string]any{
					"record":   rec,
					"decision": decision.String(),
					"stage":    awaitResp.GetStage(),
				}); err != nil {
					return err
				}
			} else {
				if _, err := fmt.Fprintf(a.stdout, "version=%d parent=%d request_id=%s decision=%s stage=%s\n",
					rec.VersionID, rec.ParentVersionID, rec.ID, decision, awaitResp.GetStage()); err != nil {
					return err
				}
			}
		}
		if waitErr != nil {
			return waitErr
		}
		if decision != client.DecisionDone {
			return fmt.Errorf("version %d did not settle as DONE (decision=%s stage=%s)",
				rec.VersionID, decision, awaitResp.GetStage())
		}
		return nil
	}

	if a.opts.output == "json" {
		return a.printJSON(rec)
	}
	_, err = fmt.Fprintf(a.stdout, "submitted version=%d parent=%d request_id=%s (state: %s)\n",
		rec.VersionID, rec.ParentVersionID, rec.ID, c.Store().Path())
	return err
}

// resolveDefaultParent locates the true chain tail (highest version_id) and
// validates that it is neither deleting nor non-durable before accepting a new
// write, matching the Web console's chain-tail contract instead of falling back
// to an older ancestor that already has a child.
func (a *app) resolveDefaultParent(c *client.Client, kbID string) (int64, error) {
	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.KBClient().ListVersions(c.AuthContext(ctx), &pb.ListVersionsRequest{
		KnowledgeBaseId: kbID,
	})
	if err != nil {
		return 0, fmt.Errorf("resolve default parent version for %s: %w", kbID, err)
	}
	var tail *pb.VersionInfo
	for _, v := range resp.GetVersions() {
		if tail == nil || v.GetVersionId() > tail.GetVersionId() {
			tail = v
		}
	}
	if tail == nil {
		return 0, nil
	}
	if tail.GetDeleting() {
		return 0, fmt.Errorf("chain tail version %d of %s is currently deleting; wait for deletion to finish before creating a new version",
			tail.GetVersionId(), kbID)
	}
	if tail.GetDataStatus() != pb.DataStatus_DATA_STATUS_DURABLE {
		return 0, fmt.Errorf("chain tail version %d of %s is not durable yet (status=%s); wait for it to settle or resolve it before creating a new version",
			tail.GetVersionId(), kbID, tail.GetDataStatus().String())
	}
	return tail.GetVersionId(), nil
}

func (a *app) readChanges(filePath, addID, updateID, deleteID, content string) ([]client.Change, error) {
	if filePath != "" {
		var raw []byte
		var err error
		if filePath == "-" {
			raw, err = io.ReadAll(a.stdin)
		} else {
			raw, err = os.ReadFile(filePath)
		}
		if err != nil {
			return nil, fmt.Errorf("read changes: %w", err)
		}
		var changes []client.Change
		if err := json.Unmarshal(raw, &changes); err == nil {
			return changes, nil
		}
		var wrapped struct {
			Changes []client.Change `json:"changes"`
		}
		if err := json.Unmarshal(raw, &wrapped); err != nil {
			return nil, fmt.Errorf("parse changes JSON (want array or {\"changes\":[...]}): %w", err)
		}
		return wrapped.Changes, nil
	}
	var out []client.Change
	if addID != "" {
		out = append(out, client.Change{Op: "ADD", DocID: addID, Content: content})
	}
	if updateID != "" {
		out = append(out, client.Change{Op: "UPDATE", DocID: updateID, Content: content})
	}
	if deleteID != "" {
		out = append(out, client.Change{Op: "DELETE", DocID: deleteID})
	}
	if len(out) == 0 {
		return nil, errors.New("provide --file or one of --add/--update/--delete")
	}
	return out, nil
}

func (a *app) cmdVersionAwait(args []string) error {
	if len(args) < 2 {
		return errors.New("usage: stratumctl version await <kb-id> <version-id> [--timeout 5m]")
	}
	kbID := args[0]
	verID, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid version-id %q: %w", args[1], err)
	}
	fs := flag.NewFlagSet("version await", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	waitTimeout := fs.Duration("timeout", 5*time.Minute, "max total wait time")
	if err := fs.Parse(args[2:]); err != nil {
		return err
	}

	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	totalCtx, totalCancel := context.WithTimeout(context.Background(), *waitTimeout)
	defer totalCancel()
	deadline, _ := totalCtx.Deadline()

	printAwaitResp := func(resp *pb.AwaitVersionResponse) error {
		if resp == nil {
			return nil
		}
		if a.opts.output == "json" {
			return a.printProtoJSON(resp)
		}
		_, err := fmt.Fprintf(a.stdout, "version=%d stage=%s data_missing=%v\n",
			verID, resp.GetStage(), resp.GetDataMissing())
		return err
	}

	var lastResp *pb.AwaitVersionResponse
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if err := printAwaitResp(lastResp); err != nil {
				return err
			}
			return fmt.Errorf("timed out waiting for %s/%d (stage=%s)", kbID, verID, lastResp.GetStage())
		}
		rpcTimeout := a.opts.timeout
		if remaining < rpcTimeout {
			rpcTimeout = remaining
		}
		waitMs := min(int64(5000), max(int64(1), remaining.Milliseconds()))
		ctx, cancel := context.WithTimeout(totalCtx, rpcTimeout)
		resp, err := c.KBClient().AwaitVersion(c.AuthContext(ctx), &pb.AwaitVersionRequest{
			KnowledgeBaseId: kbID,
			VersionId:       verID,
			Target:          pb.AwaitTarget_AWAIT_TARGET_DATA_DURABLE,
			WaitTimeoutMs:   waitMs,
		})
		cancel()
		if err != nil {
			if errors.Is(totalCtx.Err(), context.DeadlineExceeded) {
				if outErr := printAwaitResp(lastResp); outErr != nil {
					return outErr
				}
				return fmt.Errorf("timed out waiting for %s/%d: %w", kbID, verID, err)
			}
			return err
		}
		lastResp = resp
		decision := client.Decide(resp, false)
		timedOut := !time.Now().Before(deadline)
		if decision != client.DecisionWait || timedOut {
			if err := printAwaitResp(resp); err != nil {
				return err
			}
			if decision == client.DecisionDone {
				return nil
			}
			if timedOut && decision == client.DecisionWait {
				return fmt.Errorf("timed out waiting for %s/%d (stage=%s)", kbID, verID, resp.GetStage())
			}
			return fmt.Errorf("version %s/%d reached terminal state (decision=%s stage=%s data_missing=%v)",
				kbID, verID, decision, resp.GetStage(), resp.GetDataMissing())
		}
		interval := time.Duration(resp.GetRetryAfterMs()) * time.Millisecond
		if interval <= 0 {
			interval = 200 * time.Millisecond
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-totalCtx.Done():
			timer.Stop()
			if err := printAwaitResp(lastResp); err != nil {
				return err
			}
			return fmt.Errorf("timed out waiting for %s/%d (stage=%s)", kbID, verID, lastResp.GetStage())
		}
	}
}

func (a *app) cmdVersionRollback(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: stratumctl version rollback <kb-id> <version-id>")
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
	resp, err := c.KBClient().RollbackVersion(c.AuthContext(ctx), &pb.RollbackVersionRequest{
		KnowledgeBaseId: kbID,
		TargetVersionId: verID,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "active version of %s set to %d (success=%v)\n", kbID, verID, resp.GetSuccess())
	return err
}

func (a *app) cmdVersionDelete(args []string) error {
	if len(args) < 2 {
		return errors.New("usage: stratumctl version delete <kb-id> <version-id> [--mode subtree|single|ancestors]")
	}
	kbID := args[0]
	verID, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid version-id %q: %w", args[1], err)
	}
	fs := flag.NewFlagSet("version delete", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	modeStr := fs.String("mode", "subtree", "delete mode: subtree|single|ancestors")
	if err := fs.Parse(args[2:]); err != nil {
		return err
	}
	mode, err := parseDeleteMode(*modeStr)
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
	resp, err := c.KBClient().DeleteVersion(c.AuthContext(ctx), &pb.DeleteVersionRequest{
		KnowledgeBaseId: kbID,
		VersionId:       verID,
		Mode:            mode,
	})
	if err != nil {
		return err
	}
	a.invalidateCacheVersions(kbID, resp.GetDeletedVersionIds()...)
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "deleted versions: %v (success=%v)\n", resp.GetDeletedVersionIds(), resp.GetSuccess())
	return err
}

func (a *app) cmdVersionDiscard(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: stratumctl version discard <kb-id> <version-id>")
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
	resp, err := c.KBClient().DiscardVersion(c.AuthContext(ctx), &pb.DiscardVersionRequest{
		KnowledgeBaseId: kbID,
		VersionId:       verID,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "discard version %s/%d: discarded=%v\n", kbID, verID, resp.GetDiscarded())
	return err
}

func (a *app) cmdVersionRebuild(args []string) error {
	if len(args) < 2 {
		return errors.New("usage: stratumctl version rebuild <kb-id> <version-id> [--target-node-id N]")
	}
	kbID := args[0]
	verID, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid version-id %q: %w", args[1], err)
	}
	fs := flag.NewFlagSet("version rebuild", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	targetNode := fs.Int64("target-node-id", 0, "optional target storage node ID")
	if err := fs.Parse(args[2:]); err != nil {
		return err
	}

	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.AdminClient().RebuildIndex(c.AuthContext(ctx), &pb.RebuildIndexRequest{
		KnowledgeBaseId: kbID,
		VersionId:       verID,
		TargetNodeId:    *targetNode,
	})
	if err != nil {
		return err
	}
	a.invalidateCacheVersions(kbID, verID)
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "rebuild index %s/%d triggered (success=%v)\n", kbID, verID, resp.GetSuccess())
	return err
}

func (a *app) cmdVersionWarmup(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: stratumctl version warmup <kb-id> <version-id>")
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
	resp, err := c.AdminClient().WarmupVersion(c.AuthContext(ctx), &pb.WarmupVersionRequest{
		KnowledgeBaseId: kbID,
		VersionId:       verID,
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "warmup version %s/%d triggered (success=%v)\n", kbID, verID, resp.GetSuccess())
	return err
}

func (a *app) runPending(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl pending <list|status|resend|discard|forget>")
	}
	switch args[0] {
	case "list":
		store, err := client.NewStore(a.opts.stateDir)
		if err != nil {
			return err
		}
		records, err := store.Load()
		if err != nil {
			return err
		}
		if a.opts.output == "json" {
			return a.printJSON(records)
		}
		rows := make([][]string, 0, len(records))
		for _, r := range records {
			rows = append(rows, []string{
				r.ID,
				r.KnowledgeBaseID,
				strconv.FormatInt(r.VersionID, 10),
				strconv.Itoa(len(r.Changes)),
				strconv.FormatBool(r.Settled),
				r.SubmittedAt.UTC().Format(time.RFC3339),
			})
		}
		return a.printTable([]string{"REQUEST_ID", "KB_ID", "VERSION", "CHANGES", "SETTLED", "SUBMITTED_AT"}, rows)
	case "status":
		if len(args) < 2 {
			return errors.New("usage: stratumctl pending status <request-id> [--force]")
		}
		if err := a.requirePendingTarget("pending status", args[1], args[2:]); err != nil {
			return err
		}
		c, err := a.dial()
		if err != nil {
			return err
		}
		defer c.Close()
		ctx, cancel := a.rpcContext()
		defer cancel()
		decision, resp, err := c.Decision(ctx, args[1])
		if err != nil {
			return err
		}
		if a.opts.output == "json" {
			return a.printJSON(map[string]any{
				"request_id":   args[1],
				"decision":     decision.String(),
				"stage":        resp.GetStage(),
				"data_missing": resp.GetDataMissing(),
			})
		}
		_, err = fmt.Fprintf(a.stdout, "request_id=%s decision=%s stage=%s data_missing=%v\n",
			args[1], decision, resp.GetStage(), resp.GetDataMissing())
		return err
	case "resend":
		if len(args) < 2 {
			return errors.New("usage: stratumctl pending resend <request-id> [--force]")
		}
		if err := a.requirePendingTarget("pending resend", args[1], args[2:]); err != nil {
			return err
		}
		c, err := a.dial()
		if err != nil {
			return err
		}
		defer c.Close()
		ctx, cancel := a.rpcContext()
		defer cancel()
		rec, err := c.Resend(ctx, args[1])
		if err != nil {
			return err
		}
		if a.opts.output == "json" {
			return a.printJSON(rec)
		}
		_, err = fmt.Fprintf(a.stdout, "resent request_id=%s version=%d\n", rec.ID, rec.VersionID)
		return err
	case "discard":
		if len(args) < 2 {
			return errors.New("usage: stratumctl pending discard <request-id> [--force]")
		}
		if err := a.requirePendingTarget("pending discard", args[1], args[2:]); err != nil {
			return err
		}
		c, err := a.dial()
		if err != nil {
			return err
		}
		defer c.Close()
		ctx, cancel := a.rpcContext()
		defer cancel()
		if err := c.Discard(ctx, args[1]); err != nil {
			return err
		}
		if a.opts.output == "json" {
			return a.printJSON(map[string]any{"request_id": args[1], "discarded": true})
		}
		_, err = fmt.Fprintf(a.stdout, "discarded pending write %s\n", args[1])
		return err
	case "forget":
		if len(args) != 2 {
			return errors.New("usage: stratumctl pending forget <request-id>")
		}
		c, err := a.dial()
		if err != nil {
			return err
		}
		defer c.Close()
		if err := c.ForgetChanges(args[1]); err != nil {
			return err
		}
		if a.opts.output == "json" {
			return a.printJSON(map[string]any{"request_id": args[1], "forgotten": true})
		}
		_, err = fmt.Fprintf(a.stdout, "forgot local changes for %s\n", args[1])
		return err
	default:
		return fmt.Errorf("unknown pending subcommand %q", args[0])
	}
}

// requirePendingTarget is the single guard shared by pending status, resend,
// and discard so every station-targeting pending command enforces TargetAddr
// consistently unless --force is explicitly passed.
func (a *app) requirePendingTarget(cmdName, id string, flagArgs []string) error {
	fs := flag.NewFlagSet(cmdName, flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	force := fs.Bool("force", false, "allow operating against a different service station address than originally recorded")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%s: unexpected extra arguments %v", cmdName, fs.Args())
	}
	if *force {
		return nil
	}
	store, err := client.NewStore(a.opts.stateDir)
	if err != nil {
		return err
	}
	rec, ok, err := store.Get(id)
	if err != nil || !ok || rec.TargetAddr == "" {
		return err
	}
	if rec.TargetAddr != a.opts.addr {
		return fmt.Errorf("pending record %s was submitted to %q, but current --addr is %q (pass --force if pointing at another station of the same cluster)",
			id, rec.TargetAddr, a.opts.addr)
	}
	return nil
}

func parseDeleteMode(s string) (pb.VersionDeleteMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "subtree", "version_delete_mode_subtree":
		return pb.VersionDeleteMode_VERSION_DELETE_MODE_SUBTREE, nil
	case "single", "version_delete_mode_single":
		return pb.VersionDeleteMode_VERSION_DELETE_MODE_SINGLE, nil
	case "ancestors", "version_delete_mode_ancestors":
		return pb.VersionDeleteMode_VERSION_DELETE_MODE_ANCESTORS, nil
	default:
		return 0, fmt.Errorf("unknown delete mode %q (want subtree, single, ancestors)", s)
	}
}
