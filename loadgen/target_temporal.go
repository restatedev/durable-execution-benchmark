package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
)

// Task queues and names of temporal/.
const (
	tqWorkflows = "w"
	tqEntities  = "entities"
)

// temporalTarget talks to the Temporal frontend with the Go SDK. Requests are spread round-robin over
// several clients (gRPC connections); with a dns:/// address, each connection also round-robins over
// the frontend pods.
type temporalTarget struct {
	clients []client.Client
	next    atomic.Uint64
	async   bool // W1b, W4: start the timed variant without waiting for its result (--async)
}

func dialTemporal(c *Config) ([]client.Client, error) {
	logger := tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	var clients []client.Client
	for i := 0; i < max(1, c.TemporalConnections); i++ {
		cl, err := client.Dial(client.Options{
			HostPort: c.TemporalAddress, Namespace: c.TemporalNamespace, Logger: logger,
			// 0 keeps the SDK defaults (30 s, 15 s). The F2 client shortens them, so that a connection to
			// a silent frontend closes within seconds and round-robin stops sending requests to it.
			ConnectionOptions: client.ConnectionOptions{KeepAliveTime: c.TemporalKeepAlive, KeepAliveTimeout: c.TemporalKeepAliveTO},
		})
		if err != nil {
			for _, x := range clients {
				x.Close()
			}
			return nil, err
		}
		clients = append(clients, cl)
	}
	return clients, nil
}

func newTemporalTarget(c *Config) (*temporalTarget, error) {
	clients, err := dialTemporal(c)
	if err != nil {
		return nil, err
	}
	return &temporalTarget{clients: clients, async: c.Async}, nil
}

func (t *temporalTarget) pick() client.Client {
	return t.clients[t.next.Add(1)%uint64(len(t.clients))]
}

func (t *temporalTarget) Do(ctx context.Context, workload string, op *Op) error {
	c := t.pick()
	if t.async {
		// The timed variant (WORKLOAD.md §3.5), started without waiting for the result.
		switch workload {
		case W1b:
			return t.startWorkflow(ctx, c, op.ID, "seqTimed", op.N)
		case W4:
			return t.startWorkflow(ctx, c, op.ID, "fanoutRemoteTimed")
		}
		return permanent("workload", fmt.Errorf("--async runs a timed variant, which W1b and W4 have, not %s", workload))
	}
	switch workload {
	case W1a, W1b, W2a, W2b:
		wf := "seq"
		if workload == W2a || workload == W2b {
			wf = "seqRemote" // activities on the branch pods' task queue
		}
		var r json.RawMessage
		if err := t.runWorkflow(ctx, c, op.ID, wf, &r, op.N); err != nil {
			return err
		}
		return checkResult(workload, r)
	case W3a, W3b, W4:
		wf := map[string]string{W3a: "fanout", W4: "fanoutRemote", W3b: "fanoutBranches"}[workload]
		var r json.RawMessage
		if err := t.runWorkflow(ctx, c, op.ID, wf, &r); err != nil {
			return err
		}
		return checkResult(workload, r)
	case A1:
		return t.increment(ctx, c, op)
	}
	return permanent("workload", fmt.Errorf("unsupported workload %s", workload))
}

// runWorkflow starts a workflow with the request ID as workflow ID and waits for its result. A retry
// finds the existing run: USE_EXISTING while it runs, and REJECT_DUPLICATE once it has closed, in which
// case the SDK returns the closed run, whose result Get reads (WorkflowExecutionErrorWhenAlreadyStarted
// is false). So a request never starts a second execution.
func (t *temporalTarget) runWorkflow(ctx context.Context, c client.Client, id, workflow string, result any, args ...any) error {
	run, err := c.ExecuteWorkflow(ctx, workflowOptions(id), workflow, args...)
	if err != nil {
		return temporalError(err)
	}
	if err := run.Get(ctx, result); err != nil {
		return temporalError(err)
	}
	return nil
}

// startWorkflow (--async) starts the workflow and returns once the frontend has accepted the start, without
// waiting for the result. The same ID and policies as runWorkflow: a repeated start finds the existing run.
func (t *temporalTarget) startWorkflow(ctx context.Context, c client.Client, id, workflow string, args ...any) error {
	if _, err := c.ExecuteWorkflow(ctx, workflowOptions(id), workflow, args...); err != nil {
		return temporalError(err)
	}
	return nil
}

// workflowOptions: the request ID is the workflow ID; USE_EXISTING while it runs, REJECT_DUPLICATE once closed.
func workflowOptions(id string) client.StartWorkflowOptions {
	return client.StartWorkflowOptions{
		ID:                       id,
		TaskQueue:                tqWorkflows,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}
}

// entityInit is the initial state of an entity workflow (all counters 0), used by Update-with-Start and
// the preload.
func entityInit() map[string]any {
	return map[string]any{"vals": make([]int64, 10), "seen": []any{}}
}

// increment sends update incr via Update-with-Start; the request ID is the update ID.
func (t *temporalTarget) increment(ctx context.Context, c client.Client, op *Op) error {
	start := c.NewWithStartWorkflowOperation(client.StartWorkflowOptions{
		ID:                       op.Entity,
		TaskQueue:                tqEntities,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}, "entity", entityInit())
	h, err := c.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: start,
		UpdateOptions: client.UpdateWorkflowOptions{
			UpdateID:     op.ID,
			UpdateName:   "incr",
			Args:         []any{op.Idx, op.Delta},
			WaitForStage: client.WorkflowUpdateStageCompleted,
		},
	})
	if err != nil {
		return temporalError(err)
	}
	var v int64
	if err := h.Get(ctx, &v); err != nil {
		return temporalError(err)
	}
	return nil
}

// temporalError classifies an SDK error; ResourceExhausted is split by its cause (e.g. concurrent_limit).
func temporalError(err error) error {
	var re *serviceerror.ResourceExhausted
	var un *serviceerror.Unavailable
	var de *serviceerror.DeadlineExceeded
	var ia *serviceerror.InvalidArgument
	var wfe *temporal.WorkflowExecutionError
	var ae *temporal.ApplicationError
	switch {
	case errors.As(err, &re):
		cause := strings.ToLower(strings.TrimPrefix(re.Cause.String(), "RESOURCE_EXHAUSTED_CAUSE_"))
		return retryable("resource_exhausted:"+cause, err)
	case errors.As(err, &un):
		return retryable("unavailable", err)
	case errors.As(err, &de), errors.Is(err, context.DeadlineExceeded):
		return retryable("timeout", err)
	case errors.As(err, &ia):
		return permanent("invalid_argument", err)
	case errors.As(err, &wfe):
		return permanent("workflow_failed", err)
	case errors.As(err, &ae):
		return permanent("application_error", err)
	}
	return err
}

// Collect fetches the result of an asynchronously started workflow: the SDK's wait for the result (a long poll on
// its history for the close event), up to `wait`. With wait 0 it looks once: DescribeWorkflowExecution, and the
// result if the workflow has completed. A workflow Temporal doesn't know (a start that never arrived, or not yet) is
// errNotReady; one that failed, was terminated, canceled or timed out is workflow_error.
func (t *temporalTarget) Collect(ctx context.Context, workload string, op *Op, wait time.Duration) (Collected, error) {
	c := t.pick()
	timeout := wait
	if wait <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var nf *serviceerror.NotFound
	if wait <= 0 {
		d, err := c.DescribeWorkflowExecution(ctx, op.ID, "")
		switch {
		case errors.As(err, &nf):
			return Collected{}, errNotReady
		case err != nil:
			return Collected{}, temporalError(err)
		}
		switch d.GetWorkflowExecutionInfo().GetStatus() {
		case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
			return Collected{}, errNotReady
		case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		default:
			return Collected{Status: "workflow_error"}, nil
		}
	}
	var raw json.RawMessage
	err := c.GetWorkflow(ctx, op.ID, "").Get(ctx, &raw)
	var wfe *temporal.WorkflowExecutionError
	switch {
	case err == nil:
		return parseTimed(workload, raw), nil
	case errors.As(err, &wfe):
		return Collected{Status: "workflow_error"}, nil
	case errors.As(err, &nf):
		return Collected{}, errNotReady
	case wait > 0 && ctx.Err() != nil:
		return Collected{}, errNotReady
	}
	return Collected{}, temporalError(err)
}

func (t *temporalTarget) Close() {
	for _, c := range t.clients {
		c.Close()
	}
}
