package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Results of W1–W4 workflows, and of the timed workflows of the asynchronous runs.
//
// Asynchronous runs (S3, S4, F1, F2: WORKLOAD.md §3.5) submit a timed variant of their workload: timed W1b (the
// default) or timed W4 (the backup), separate workflows in each app that return {start, end, result}: when the
// first step began (W4: the earliest of its 8 branches' first steps), recorded in that step, when the workflow had
// its last result (Unix ms), and the plain workload's result. W1b and W4 themselves are unchanged. The collectors
// fetch each submitted request's result with the system's own means (Restate: attach to the invocation; Temporal:
// wait for the workflow result; DBOS: DBOS.getResult through the app) and record the times it carries, so when a
// result is collected doesn't change the completion time.

// asyncWorkloads have a timed variant in every app.
var asyncWorkloads = []string{W1b, W4}

// timedResult is a workflow result with its start and end times.
type timedResult struct {
	Start  int64           `json:"start"`
	End    int64           `json:"end"`
	Result json.RawMessage `json:"result"`
}

// Collected is what the collection of one request found.
type Collected struct {
	StartMs, EndMs int64  // the workflow's start and end, Unix ms; 0 if unknown
	Status         string // ok, bad_result, workflow_error or not_completed
}

// errNotReady: the request hasn't finished (or the system doesn't know it, yet or at all); asked again later.
var errNotReady = errors.New("not finished yet")

// Collector fetches the result of a request that was submitted asynchronously, accepted or not (a request whose
// submission failed may still have reached the system). With wait > 0 it waits up to that long for the request to
// finish; with wait 0 it looks once without waiting. errNotReady (or the context's deadline) if there's no result
// yet; a failed workflow is a result (workflow_error). Other errors are retried.
type Collector interface {
	Collect(ctx context.Context, workload string, op *Op, wait time.Duration) (Collected, error)
}

// checkResult checks a W1–W4 result as the synchronous client does: a step's 128 bytes, or 8 of them (W3a–c).
func checkResult(workload string, raw []byte) error {
	switch workload {
	case W3a, W3b, W4:
		return expectArray(raw, 8)
	}
	return expectString(raw)
}

// parseTimed reads a collected workflow result. A result without times can't be placed in time: bad_result, as
// is a wrong result.
func parseTimed(workload string, body []byte) Collected {
	var tr timedResult
	if err := json.Unmarshal(body, &tr); err != nil || tr.Result == nil || tr.End <= 0 {
		return Collected{Status: "bad_result"}
	}
	c := Collected{StartMs: tr.Start, EndMs: tr.End, Status: "ok"}
	if checkResult(workload, tr.Result) != nil {
		c.Status = "bad_result"
	}
	return c
}
