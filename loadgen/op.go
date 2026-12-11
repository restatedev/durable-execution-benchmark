package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Workloads (WORKLOAD.md §1).
const (
	W1a = "w1a" // W1: inline steps
	W1b = "w1b"
	W2a = "w2a" // W2: activities, W1a and W1b with each step a durable call to the branch pods
	W2b = "w2b"
	W3a = "w3a" // W3: parallel steps
	W3b = "w3b"
	W4  = "w4" // W4: sub-workflows
	A1  = "a1" // A1: stateful actors
)

var workloads = []string{W1a, W1b, W2a, W2b, W3a, W3b, W4, A1}

// Op is one logical request. Its ID is what the system deduplicates on, so every retry reuses it.
type Op struct {
	ID        string
	Seq       uint64    // the request's sequence number in its instance (the ID's last part); 1, 2, … in scheduled order
	Scheduled time.Time // intended send time; latency is measured from here (open loop)
	Class     string    // latency class within a workload, e.g. "hot" / "uniform" for A1
	Handle    string    // asynchronous runs: what the collector needs besides the ID (Restate: the invocation ID)

	N int // W1a, W1b, W2a, W2b: number of steps

	Entity string // A1
	Idx    int
	Delta  int64
}

// Target runs one logical request against one system. Implementations return nil on success and an
// *OpError otherwise, so the driver can decide whether to retry.
type Target interface {
	Do(ctx context.Context, workload string, op *Op) error
	Close()
}

// OpError classifies a failed attempt. Cause names are reported in the results ("failures by cause").
type OpError struct {
	Cause     string
	Retryable bool
	Err       error
}

func (e *OpError) Error() string { return fmt.Sprintf("%s: %v", e.Cause, e.Err) }
func (e *OpError) Unwrap() error { return e.Err }

func retryable(cause string, err error) error {
	return &OpError{Cause: cause, Retryable: true, Err: err}
}
func permanent(cause string, err error) error {
	return &OpError{Cause: cause, Retryable: false, Err: err}
}

// classify turns any error into an *OpError. Requests are idempotent (same ID on every attempt), so
// unknown errors are retried until the request deadline.
func classify(ctx context.Context, err error) *OpError {
	var oe *OpError
	if errors.As(err, &oe) {
		return oe
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &OpError{Cause: "timeout", Retryable: true, Err: err}
	}
	if errors.Is(err, context.Canceled) {
		return &OpError{Cause: "canceled", Retryable: false, Err: err}
	}
	return &OpError{Cause: "other", Retryable: true, Err: err}
}
