package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// dbosTarget calls the DBOS app over HTTP (dbos/).
type dbosTarget struct {
	http  *http.Client
	base  string
	async bool // W1b, W4: start the timed variant, answered once the workflow is started (--async)
}

func newDBOSTarget(ctx context.Context, c *Config) (*dbosTarget, error) {
	return &dbosTarget{http: newHTTPClient(), base: strings.TrimRight(c.DBOSURL, "/"), async: c.Async}, nil
}

func (t *dbosTarget) Do(ctx context.Context, workload string, op *Op) error {
	if t.async {
		// The timed variant's start endpoint (WORKLOAD.md §3.5), which the app answers (202) once the workflow is
		// durably started, without waiting for the result. Idempotent on the workflow ID.
		path := "/w/fanoutRemoteTimed/start"
		switch workload {
		case W1b:
			path = "/w/seqTimed/" + strconv.Itoa(op.N) + "/start"
		case W4:
		default:
			return permanent("workload", fmt.Errorf("--async runs a timed variant, which W1b and W4 have, not %s", workload))
		}
		_, err := post(ctx, t.http, t.base+path, nil, op.ID)
		return err
	}
	switch workload {
	case W1a, W1b:
		body, err := post(ctx, t.http, t.base+"/w/seq/"+strconv.Itoa(op.N), nil, op.ID)
		if err != nil {
			return err
		}
		return checkResult(workload, body)
	case W2a, W2b:
		// Each step is a child workflow on queue "branch", which only the branch pods dequeue.
		body, err := post(ctx, t.http, t.base+"/w/seqRemote/"+strconv.Itoa(op.N), nil, op.ID)
		if err != nil {
			return err
		}
		return checkResult(workload, body)
	case W3a, W3b, W4:
		path := map[string]string{W3a: "/w/fanout", W4: "/w/fanoutRemote", W3b: "/w/fanoutLocal"}[workload]
		body, err := post(ctx, t.http, t.base+path, nil, op.ID)
		if err != nil {
			return err
		}
		return checkResult(workload, body)
	case A1:
		body, err := post(ctx, t.http, t.base+"/counter/"+url.PathEscape(op.Entity)+"/add",
			map[string]any{"idx": op.Idx, "delta": op.Delta}, op.ID)
		if err != nil {
			return err
		}
		return expectNumber(body)
	}
	return permanent("workload", fmt.Errorf("unsupported workload %s", workload))
}

// Collect asks the app for the result of an asynchronously started workflow (GET /w/result/<id>?timeoutMs=<wait>),
// which reads the workflow's status and, if it hasn't finished, waits up to `wait` for it with DBOS.getResult (wait
// 0: no waiting): 200 with the result; 204 if it hasn't finished; 404 if DBOS doesn't know the workflow (a start
// that never arrived, or not yet); 422 if it failed (status ERROR, CANCELLED or MAX_RECOVERY_ATTEMPTS_EXCEEDED):
// workflow_error. Anything else (a 503 while Postgres fails over, say) is retried.
func (t *dbosTarget) Collect(ctx context.Context, workload string, op *Op, wait time.Duration) (Collected, error) {
	ctx, cancel := context.WithTimeout(ctx, wait+10*time.Second)
	defer cancel()
	body, status, err := get(ctx, t.http, fmt.Sprintf("%s/w/result/%s?timeoutMs=%d", t.base, url.PathEscape(op.ID), wait.Milliseconds()))
	switch {
	case err != nil:
		return Collected{}, retryable("conn", err)
	case status == http.StatusNoContent || status == http.StatusNotFound:
		return Collected{}, errNotReady
	case status == http.StatusUnprocessableEntity:
		return Collected{Status: "workflow_error"}, nil
	case status/100 != 2:
		return Collected{}, retryable(fmt.Sprintf("http_%d", status), fmt.Errorf("result: %s", truncate(body)))
	}
	return parseTimed(workload, body), nil
}

func (t *dbosTarget) Close() {
	t.http.CloseIdleConnections()
}
