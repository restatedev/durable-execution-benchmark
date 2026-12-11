package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// restateTarget calls the Restate ingress (restate/). The request ID is the idempotency key.
type restateTarget struct {
	pool    *clientPool
	ingress string
	scoped  bool // W1–W4: call the service in a per-request scope (--restate-scope request)
	async   bool // W1b, W4: send the timed variant instead of calling the workload (--async): the ingress answers once the invocation is accepted
}

func newRestateTarget(c *Config) *restateTarget {
	pool := newH2Pool(c.RestateConnections, c.RestateKeepAlive, c.RestateKeepAliveTO)
	return &restateTarget{pool: pool, ingress: strings.TrimRight(c.RestateIngress, "/"), scoped: c.RestateScope == "request", async: c.Async}
}

// service returns the ingress URL prefix for an unkeyed call to service W. An unscoped idempotent
// call is placed by Restate on one of a fixed set of partition keys per service (cluster feature
// controlled-idempotent-sharding); a scoped call is placed by the hash of its scope. A scope value
// is at most 36 characters of [a-zA-Z0-9_.-], so the scope is the first 32 hex digits of the
// SHA-256 of the request ID: unique per request and the same on every retry.
func (t *restateTarget) service(id string) string {
	if !t.scoped {
		return t.ingress + "/W/"
	}
	verb := "call"
	if t.async {
		verb = "send"
	}
	return t.ingress + "/restate/scope/" + scopeOf(id) + "/" + verb + "/W/"
}

// scopeOf is the scope of a scoped request: the first 32 hex digits of the SHA-256 of its ID.
func scopeOf(id string) string {
	h := sha256.Sum256([]byte(id))
	return hex.EncodeToString(h[:16])
}

// timedHandler is the handler of service W that runs the timed variant of an asynchronous run's workload
// (WORKLOAD.md §3.5): W1b (n steps) or W4.
func timedHandler(workload string) string {
	if workload == W1b {
		return "seqTimed"
	}
	return "fanoutRemoteTimed"
}

// handlerURL returns the URL of handler h of service W for request id: a call, or with --async a send, which
// the ingress answers (202) once the invocation is accepted: /W/<h>/send unscoped, /restate/scope/<s>/send/W/<h>
// scoped. With the idempotency key, a repeated send finds the same invocation (status PreviouslyAccepted).
func (t *restateTarget) handlerURL(id, h string) string {
	u := t.service(id) + h
	if t.async && !t.scoped {
		u += "/send"
	}
	return u
}

func (t *restateTarget) Do(ctx context.Context, workload string, op *Op) error {
	hc := t.pool.pick()
	switch workload {
	case W1a, W1b, W2a, W2b, W3a, W3b, W4:
		// W2a, W2b: each step is a call to service Branch; W4: 8 calls to it. Branch runs on the branch pods.
		handler := map[string]string{W1a: "seq", W1b: "seq", W2a: "seqRemote", W2b: "seqRemote",
			W3a: "fanout", W4: "fanoutRemote", W3b: "fanoutCo"}[workload]
		if t.async {
			if !slices.Contains(asyncWorkloads, workload) {
				return permanent("workload", fmt.Errorf("--async runs a timed variant, which W1b and W4 have, not %s", workload))
			}
			handler = timedHandler(workload) // WORKLOAD.md §3.5
		}
		var arg any
		if workload != W3a && workload != W4 && workload != W3b {
			arg = op.N
		}
		body, err := post(ctx, hc, t.handlerURL(op.ID, handler), arg, op.ID)
		if err != nil {
			return err
		}
		if t.async {
			// The send's answer names the invocation, to which the collector attaches.
			var sent struct {
				InvocationID string `json:"invocationId"`
			}
			if json.Unmarshal(body, &sent) != nil || sent.InvocationID == "" {
				return permanent("bad_send_response", fmt.Errorf("no invocation ID in %s", truncate(body)))
			}
			op.Handle = sent.InvocationID
			return nil
		}
		return checkResult(workload, body)
	case A1:
		body, err := post(ctx, hc, t.ingress+"/Counter/"+url.PathEscape(op.Entity)+"/add",
			map[string]any{"idx": op.Idx, "delta": op.Delta}, op.ID)
		if err != nil {
			return err
		}
		return expectNumber(body)
	}
	return permanent("workload", fmt.Errorf("unsupported workload %s", workload))
}

// Collect fetches the result of an asynchronously submitted request. An accepted request is found by the invocation
// ID from the send's answer (GET /restate/attach/<id>, which waits for the result); one whose send failed, by its
// idempotency key and scope (POST /restate/attach with the invocation target), since the send may still have
// reached Restate. With wait 0 it reads the output once instead (/restate/output: 470 while the invocation runs).
// Not found (404) or not finished: errNotReady. A failed invocation answers with an error that Restate marks as the
// invocation's own (x-restate-error-source: invocation): workflow_error. Other errors come from the ingress and are
// retried.
func (t *restateTarget) Collect(ctx context.Context, workload string, op *Op, wait time.Duration) (Collected, error) {
	verb, timeout := "attach", wait
	if wait <= 0 {
		verb, timeout = "output", 10*time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var (
		body   []byte
		status int
		hdr    http.Header
		err    error
	)
	if op.Handle != "" {
		body, status, hdr, err = fetch(ctx, t.pool.pick(), http.MethodGet, t.ingress+"/restate/"+verb+"/"+url.PathEscape(op.Handle), nil)
	} else {
		target := map[string]string{"target": "idempotentInvocation", "service": "W", "handler": timedHandler(workload), "idempotencyKey": op.ID}
		if t.scoped {
			target["scope"] = scopeOf(op.ID)
		}
		body, status, hdr, err = fetch(ctx, t.pool.pick(), http.MethodPost, t.ingress+"/restate/"+verb, target)
	}
	switch {
	case err != nil && wait > 0 && ctx.Err() != nil:
		return Collected{}, errNotReady
	case err != nil:
		return Collected{}, retryable("conn", err)
	case status == 470 || status == http.StatusNotFound:
		return Collected{}, errNotReady
	case status/100 != 2 && strings.EqualFold(hdr.Get("x-restate-error-source"), "invocation"):
		return Collected{Status: "workflow_error"}, nil
	case status/100 != 2:
		return Collected{}, retryable(fmt.Sprintf("http_%d", status), fmt.Errorf("%s: %s", verb, truncate(body)))
	}
	return parseTimed(workload, body), nil
}

func (t *restateTarget) Close() { t.pool.closeIdle() }
