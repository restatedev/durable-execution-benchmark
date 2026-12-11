package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// opSource creates the next request of a workload at its scheduled time.
type opSource interface {
	next(id string, at time.Time) *Op
	// done is called once per request with its final outcome (nil on success).
	done(op *Op, err *OpError)
}

// Driver sends requests open loop: arrivals follow the schedule whatever the latency, and latency is
// measured from the scheduled time, so a slow system can't hold back the load (no coordinated omission).
type Driver struct {
	cfg      *Config
	target   Target
	src      opSource
	stats    *Stats
	rng      *rand.Rand
	sem      chan struct{}
	wg       sync.WaitGroup
	inflight atomic.Int64
	phaseOut io.Writer // PHASE lines (logPhase); stdout

	base   context.Context // canceled when the drain times out
	cancel context.CancelFunc

	// Asynchronous runs (S3, S4, F1, F2): a fixed pool of collectors fetches the result of every submitted
	// request, accepted or not; nil without --async or with --collectors 0.
	collector Collector
	cq        *collectQueue
	cwg       sync.WaitGroup // submitted requests not yet collected or given up
}

func newDriver(cfg *Config, target Target, src opSource, stats *Stats) *Driver {
	base, cancel := context.WithCancel(context.Background())
	d := &Driver{
		cfg: cfg, target: target, src: src, stats: stats,
		rng:      rand.New(rand.NewPCG(uint64(cfg.Seed), hashString(cfg.Instance)^0x9e3779b97f4a7c15)),
		sem:      make(chan struct{}, cfg.MaxInflight),
		phaseOut: os.Stdout,
		base:     base, cancel: cancel,
	}
	if col, ok := target.(Collector); ok && cfg.Async && cfg.Collectors > 0 {
		d.collector, d.cq = col, newCollectQueue()
	}
	return d
}

// run executes the phases back to back. Each phase starts exactly where the previous one ended, so
// phase boundaries are at fixed offsets from the start. ctx stops the scheduling early (e.g. on
// SIGTERM); requests in flight then drain. It returns the number of requests still in flight when the
// drain timed out.
func (d *Driver) run(ctx context.Context, phases []phase) int64 {
	var seq uint64
	t0 := time.Now()
	d.stats.start(t0)
	if d.collector != nil {
		for range d.cfg.Collectors {
			go d.collectLoop()
		}
	}
	next := t0
	start := t0
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

schedule:
	for i, ph := range phases {
		d.stats.phaseStarted(i, start)
		d.logPhase(i, ph.kind(), ph.Name, ph.Rate, start)
		end := start.Add(ph.Duration)
		for next.Before(end) {
			if wait := time.Until(next); wait > 0 {
				timer.Reset(wait)
				select {
				case <-ctx.Done():
					now := time.Now()
					d.stats.phaseEnded(i, now)
					d.logPhase(len(phases), "end", "", 0, now)
					break schedule
				case <-timer.C:
				}
			}
			seq++
			op := d.src.next(requestID(d.cfg, seq), next)
			op.Seq = seq
			op.Scheduled = next
			d.dispatch(i, op)
			next = next.Add(d.gap(ph.Rate))
		}
		d.stats.phaseEnded(i, end)
		start = end
		if i == len(phases)-1 {
			d.logPhase(len(phases), "end", "", 0, end)
		}
	}

	// Drain: wait for the requests in flight, up to cfg.Drain, then cancel the rest.
	drained := make(chan struct{})
	go func() { d.wg.Wait(); close(drained) }()
	var unfinished int64
	select {
	case <-drained:
	case <-time.After(d.cfg.Drain):
		unfinished = d.inflight.Load()
		d.cancel()
		<-drained
	}
	d.cancel()
	// Collection: every submitted request is collected, or given up once its window has passed, so this ends by
	// itself, at the latest about --window after the last scheduled request.
	if d.collector != nil {
		d.cwg.Wait()
		d.cq.close()
	}
	return unfinished
}

// logPhase prints one line per phase boundary for the orchestrator, which schedules faults (F1, F2)
// and the S4 join from the start of the first measured phase:
//
//	PHASE <index> <warmup|settle|measured> name=<name> rate=<requests/s> t=<RFC 3339, UTC>
//	PHASE <number of phases> end t=<...>
//
// t is the boundary itself; the line is printed when the scheduler reaches it, at most one
// inter-arrival gap early.
func (d *Driver) logPhase(i int, kind, name string, rate float64, t time.Time) {
	if d.phaseOut == nil {
		return
	}
	ts := t.UTC().Format(time.RFC3339Nano)
	if kind == "end" {
		fmt.Fprintf(d.phaseOut, "PHASE %d end t=%s\n", i, ts)
		return
	}
	fmt.Fprintf(d.phaseOut, "PHASE %d %s name=%s rate=%g t=%s\n", i, kind, name, rate, ts)
}

// gap is the time to the next arrival at the given rate.
func (d *Driver) gap(rate float64) time.Duration {
	mean := float64(time.Second) / rate
	if d.cfg.Arrivals == "uniform" {
		return time.Duration(mean)
	}
	return time.Duration(-math.Log(1-d.rng.Float64()) * mean)
}

func (d *Driver) dispatch(phaseIdx int, op *Op) {
	d.stats.scheduled(phaseIdx)
	select {
	case d.sem <- struct{}{}:
	default:
		// Too many requests in flight: the request is not sent. Reported as dropped.
		d.stats.dropped(phaseIdx, op)
		d.src.done(op, &OpError{Cause: "dropped"})
		return
	}
	d.wg.Add(1)
	d.inflight.Add(1)
	go func() {
		defer func() {
			<-d.sem
			d.inflight.Add(-1)
			d.wg.Done()
		}()
		// How late the first attempt starts: near zero unless the load generator itself is short of CPU.
		d.stats.sendLag(phaseIdx, time.Since(op.Scheduled))
		attempts, reattaches, err := d.execute(phaseIdx, op)
		latency := time.Since(op.Scheduled)
		if d.collector != nil {
			// Accepted or not, the request is collected: a submission that timed out may still have reached the
			// system, which then runs it. Its row in the request log is written once it is collected.
			d.stats.count(phaseIdx, op, latency, attempts, err)
			if err != nil {
				d.src.done(op, err)
			}
			d.cwg.Add(1)
			d.cq.push(&collectItem{op: op, phase: phaseIdx, latency: latency, attempts: attempts, reattaches: reattaches, err: err})
			return
		}
		d.stats.record(phaseIdx, op, latency, attempts, reattaches, err)
		d.src.done(op, err)
	}()
}

// execute runs one request, retrying with the same ID until it succeeds, fails permanently, or
// reaches its deadline (RequestDeadline after the scheduled time). Failed attempts are retried after
// a jittered backoff that starts at 50 ms and doubles up to MaxBackoff.
//
// With ReattachAfter set (the F2 client, WORKLOAD.md §12), an attempt still unanswered after that
// long is cut and re-issued at once with the same ID. The system attaches the new attempt to the
// request already running (Restate: the idempotency key; Temporal: the workflow or update ID), so a
// request stuck on a connection to a lost node moves to a live one. Each further cut of the same
// request waits twice as long, up to ReattachMax, with ±10% jitter, so a system that stalls many
// requests at once doesn't get them all back every few seconds. Re-attaches are counted on their own,
// not as failed attempts or retries.
//
// It returns the attempts that ended in success or failure, and the re-attaches.
func (d *Driver) execute(phaseIdx int, op *Op) (attempts, reattaches int, _ *OpError) {
	deadline := op.Scheduled.Add(d.cfg.RequestDeadline)
	cutAfter := d.cfg.ReattachAfter // doubles after every cut, up to ReattachMax
	backoff := min(50*time.Millisecond, d.cfg.MaxBackoff)
	for {
		timeout := d.cfg.AttemptTimeout
		// cut: the attempt ends at the re-attach time, not at the request deadline
		cut := cutAfter > 0
		if cut {
			timeout = time.Duration(float64(cutAfter) * (0.9 + 0.2*rand.Float64()))
		}
		attemptDeadline := time.Now().Add(timeout)
		if attemptDeadline.After(deadline) {
			attemptDeadline = deadline
			cut = false
		}
		ctx, cancel := context.WithDeadline(d.base, attemptDeadline)
		err := d.target.Do(ctx, d.cfg.Workload, op)
		expired := errors.Is(ctx.Err(), context.DeadlineExceeded)
		var oe *OpError
		if err != nil {
			oe = classify(ctx, err)
			if d.base.Err() != nil {
				// Cut off by the drain timeout; SDKs report this in their own error types.
				oe = &OpError{Cause: "canceled", Err: err}
			}
		}
		cancel()
		if oe == nil {
			return attempts + 1, reattaches, nil
		}
		if cut && expired && d.base.Err() == nil {
			reattaches++
			d.stats.reattach(phaseIdx)
			cutAfter = min(2*cutAfter, max(d.cfg.ReattachMax, d.cfg.ReattachAfter))
			continue
		}
		attempts++
		d.stats.attemptError(phaseIdx, oe.Cause)
		if !oe.Retryable || d.base.Err() != nil {
			return attempts, reattaches, oe
		}
		sleep := backoff/2 + time.Duration(rand.Int64N(int64(backoff)))
		if time.Now().Add(sleep).After(deadline) {
			return attempts, reattaches, oe
		}
		select {
		case <-time.After(sleep):
		case <-d.base.Done():
			return attempts, reattaches, oe
		}
		backoff = min(2*backoff, d.cfg.MaxBackoff)
	}
}

func requestID(c *Config, seq uint64) string {
	return c.RunID + "-" + c.Instance + "-" + uitoa(seq)
}

func uitoa(v uint64) string {
	var b [20]byte
	i := len(b)
	for {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
		if v == 0 {
			return string(b[i:])
		}
	}
}

// hashString is FNV-1a, used to give each instance its own random stream.
func hashString(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// collectItem is a submitted asynchronous request waiting for its result.
type collectItem struct {
	op                   *Op
	phase                int
	latency              time.Duration // the submission's
	attempts, reattaches int
	err                  *OpError // the submission's failure; nil if it was accepted
}

// collectLoop is one collector: it takes the oldest request waiting to be collected and stays with it until it has
// its result or its window has passed (collect).
func (d *Driver) collectLoop() {
	for {
		it, ok := d.cq.pop()
		if !ok {
			return
		}
		d.finishCollect(it, d.collect(it))
	}
}

// collect waits for one request's result, in calls of up to CollectWait, until the result is there or the request's
// window has passed (Window after its scheduled time), and then looks once more without waiting. So a request that
// finished, even late, is recorded with the times from its result however late its collector got to it, and a
// collector is held at most until the request's window has passed: collectors take the oldest requests first, so
// collection trails the scheduled times by at most the window. The result's times, not the collection, give the
// completion time. A call answered at once without a result (the system doesn't know the request yet, or an error)
// is repeated after a backoff of 100 ms that doubles up to 5 s.
func (d *Driver) collect(it *collectItem) Collected {
	deadline := it.op.Scheduled.Add(d.cfg.Window)
	backoff := 100 * time.Millisecond
	pause := func() {
		if s := min(backoff, time.Until(deadline)); s > 0 {
			time.Sleep(s)
		}
		backoff = min(2*backoff, 5*time.Second)
	}
	for {
		wait := min(d.cfg.CollectWait, time.Until(deadline))
		if wait <= 0 {
			break
		}
		t0 := time.Now()
		c, err := d.collector.Collect(context.Background(), d.cfg.Workload, it.op, wait)
		switch {
		case err == nil:
			return c
		case errors.Is(err, errNotReady) || errors.Is(err, context.DeadlineExceeded):
			if time.Since(t0) >= wait/2 {
				backoff = 100 * time.Millisecond // it waited: ask again at once
				continue
			}
		default:
			d.stats.collectError(it.phase, classify(context.Background(), err).Cause)
		}
		pause()
	}
	// The window has passed: one last look without waiting (a few tries if it fails on an error).
	for range 3 {
		c, err := d.collector.Collect(context.Background(), d.cfg.Workload, it.op, 0)
		if err == nil {
			return c
		}
		if errors.Is(err, errNotReady) || errors.Is(err, context.DeadlineExceeded) {
			break
		}
		d.stats.collectError(it.phase, classify(context.Background(), err).Cause)
		time.Sleep(time.Second)
	}
	return Collected{Status: "not_completed"}
}

func (d *Driver) finishCollect(it *collectItem, c Collected) {
	d.stats.collected(it.phase, it.op, it.latency, it.attempts, it.reattaches, it.err, c)
	d.cwg.Done()
}

// collectQueue is an unbounded FIFO of requests waiting to be collected.
type collectQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	items  []*collectItem
	head   int
	closed bool
}

func newCollectQueue() *collectQueue {
	q := &collectQueue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *collectQueue) push(it *collectItem) {
	q.mu.Lock()
	q.items = append(q.items, it)
	q.mu.Unlock()
	q.cond.Signal()
}

// pop returns the oldest item, waiting for one; false once the queue is closed.
func (q *collectQueue) pop() (*collectItem, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.head == len(q.items) && !q.closed {
		q.cond.Wait()
	}
	if q.head == len(q.items) {
		return nil, false
	}
	it := q.items[q.head]
	q.items[q.head] = nil
	q.head++
	if q.head > 1024 && q.head*2 > len(q.items) {
		q.items = append(q.items[:0], q.items[q.head:]...)
		q.head = 0
	}
	return it, true
}

func (q *collectQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.cond.Broadcast()
}
