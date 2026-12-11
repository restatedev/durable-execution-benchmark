package main

import (
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// collectTarget accepts every submission at once, except those whose sequence number is in `reject` (a permanent
// error). Results finish `after` past the scheduled time, except for requests in `never`. A collection call with
// wait > 0 waits for the result up to `wait`; with wait 0 it looks once.
type collectTarget struct {
	after    time.Duration
	never    map[uint64]bool
	reject   map[uint64]bool
	attempts atomic.Int64
	mu       sync.Mutex
	maxWait  time.Duration
}

func (f *collectTarget) Do(ctx context.Context, _ string, op *Op) error {
	if f.reject[op.Seq] {
		return permanent("http_400", fmt.Errorf("rejected"))
	}
	return nil
}
func (f *collectTarget) Close() {}

func (f *collectTarget) Collect(ctx context.Context, workload string, op *Op, wait time.Duration) (Collected, error) {
	f.attempts.Add(1)
	f.mu.Lock()
	f.maxWait = max(f.maxWait, wait)
	f.mu.Unlock()
	end := op.Scheduled.Add(f.after)
	if f.never[op.Seq] || time.Until(end) > wait {
		select {
		case <-time.After(wait):
		case <-ctx.Done():
		}
		return Collected{}, errNotReady
	}
	time.Sleep(time.Until(end))
	body := fmt.Sprintf(`{"start":%d,"end":%d,"result":%s}`, op.Scheduled.UnixMilli()+1, end.UnixMilli(), eight())
	return parseTimed(workload, []byte(body)), nil
}

var b128 = strings.Repeat("x", 128)

// eight is a W4 result: 8 values of 128 bytes, as JSON.
func eight() string {
	return `["` + strings.Join([]string{b128, b128, b128, b128, b128, b128, b128, b128}, `","`) + `"]`
}

func TestCollectorsCollectEverySubmittedRequest(t *testing.T) {
	phases := []phase{{Name: "step1", Kind: kindMeasured, Rate: 100, Duration: 300 * time.Millisecond, Measured: true}}
	dir := t.TempDir()
	stats, err := newStats(dir, phases)
	if err != nil {
		t.Fatal(err)
	}
	if err := stats.enableRequestLog(dir); err != nil {
		t.Fatal(err)
	}
	cfg := &Config{System: "restate", Workload: W4, Instance: "i0", RunID: "r", MaxInflight: 1000, Arrivals: "uniform",
		AttemptTimeout: time.Second, RequestDeadline: time.Second, MaxBackoff: time.Second, Drain: time.Second,
		Async: true, Collectors: 3, CollectWait: 50 * time.Millisecond, Window: 600 * time.Millisecond}
	tg := &collectTarget{after: 150 * time.Millisecond, never: map[uint64]bool{2: true, 5: true}, reject: map[uint64]bool{3: true}}
	d := newDriver(cfg, tg, simpleSource{}, stats)
	d.phaseOut = io.Discard
	start := time.Now()
	if n := d.run(context.Background(), phases); n != 0 {
		t.Fatalf("%d unfinished", n)
	}
	el := time.Since(start)
	stats.close()

	p := stats.phases[0]
	if p.ok != p.scheduled-1 || p.failed != 1 || p.collectStatus["ok"] != p.scheduled-3 || p.collectStatus["not_completed"] != 2 ||
		p.notAccepted["ok"] != 1 {
		t.Fatalf("scheduled %d, accepted %d, failed %d, collected %v, not accepted %v", p.scheduled, p.ok, p.failed, p.collectStatus, p.notAccepted)
	}
	// a collector stays with a request that never finishes until its window has passed (its scheduled time + 600 ms)
	if el < 550*time.Millisecond || el > 3*time.Second {
		t.Errorf("run took %v", el)
	}
	if tg.maxWait > cfg.CollectWait {
		t.Errorf("a collection call waited %v, more than --collect-wait", tg.maxWait)
	}
	// completion time comes from the result: 150 ms after the scheduled time (accepted requests only)
	if c := summarize(p.completion); c.Count != p.scheduled-3 || c.P50Ms < 149 || c.MaxMs > 151 {
		t.Errorf("completion: %+v", c)
	}

	// request log: one row per request, with the collection's times and status, also for the rejected one
	f, _ := os.Open(filepath.Join(dir, "requests.csv.gz"))
	defer f.Close()
	zr, _ := gzip.NewReader(f)
	rows, err := csv.NewReader(zr).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(rows[0], ",") != "scheduled_unix_ms,latency_ms,attempts,reattaches,result,seq,start_unix_ms,end_unix_ms,collected" {
		t.Fatalf("header %v", rows[0])
	}
	statuses := map[string]int{}
	for _, r := range rows[1:] {
		statuses[r[4]+"/"+r[8]]++
		if r[8] == "ok" && (r[6] == "" || r[7] == "") {
			t.Errorf("row without times: %v", r)
		}
	}
	if int64(len(rows)-1) != p.scheduled || statuses["ok/not_completed"] != 2 || statuses["http_400/ok"] != 1 {
		t.Errorf("%d rows, statuses %v", len(rows)-1, statuses)
	}
	if _, err := os.Stat(filepath.Join(dir, "collect.csv")); err == nil {
		t.Error("collect.csv is no longer written")
	}
}

// A collector that gets to a request only after its window has passed still looks once, without waiting: a request
// that finished is recorded with its times, one that didn't as not completed.
func TestCollectLooksOnceAfterTheWindow(t *testing.T) {
	cfg := &Config{Window: 500 * time.Millisecond, CollectWait: 50 * time.Millisecond, Workload: W4}
	tg := &collectTarget{after: 200 * time.Millisecond, never: map[uint64]bool{2: true}}
	d := &Driver{cfg: cfg, collector: tg, stats: &Stats{}}
	past := time.Now().Add(-time.Second)
	start := time.Now()
	if c := d.collect(&collectItem{op: &Op{Seq: 1, Scheduled: past}}); c.Status != "ok" || c.EndMs != past.Add(200*time.Millisecond).UnixMilli() {
		t.Errorf("finished request: %+v", c)
	}
	if c := d.collect(&collectItem{op: &Op{Seq: 2, Scheduled: past}}); c.Status != "not_completed" {
		t.Errorf("unfinished request: %+v", c)
	}
	if el := time.Since(start); el > 200*time.Millisecond {
		t.Errorf("the last look waited: %v", el)
	}
}

func TestParseTimed(t *testing.T) {
	arr := `["` + strings.Join(strings.Split(strings.Repeat(b128+",", 8)[:8*129-1], ","), `","`) + `"]`
	if c := parseTimed(W4, []byte(`{"start":5,"end":9,"result":`+arr+`}`)); c.Status != "ok" || c.StartMs != 5 || c.EndMs != 9 {
		t.Errorf("parseTimed: %+v", c)
	}
	if c := parseTimed(W4, []byte(`{"start":5,"end":9,"result":["x"]}`)); c.Status != "bad_result" {
		t.Errorf("short result: %+v", c)
	}
	if c := parseTimed(W4, []byte(arr)); c.Status != "bad_result" {
		t.Errorf("a result without times: %+v", c)
	}
}

// Restate: an accepted request is collected by the invocation ID from the send's answer; one whose send failed, by its
// idempotency key and scope. Without waiting, the output is read instead of attaching.
func TestRestateCollect(t *testing.T) {
	var attaches atomic.Int32
	var mu sync.Mutex
	var targets []map[string]string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/send/W/fanoutRemoteTimed"):
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"invocationId":"inv_1abc","status":"Accepted"}`)
		case r.URL.Path == "/restate/attach/inv_1abc":
			if attaches.Add(1) == 1 {
				<-r.Context().Done() // still running: the collector's wait ends first
				return
			}
			_, _ = fmt.Fprintf(w, `{"start":1000,"end":2000,"result":%s}`, eight())
		case r.URL.Path == "/restate/output/inv_1abc":
			w.WriteHeader(470) // not ready
		case r.Method == http.MethodPost && (r.URL.Path == "/restate/attach" || r.URL.Path == "/restate/output"):
			var tgt map[string]string
			_ = json.NewDecoder(r.Body).Decode(&tgt)
			mu.Lock()
			targets = append(targets, tgt)
			mu.Unlock()
			switch tgt["idempotencyKey"] {
			case "unknown":
				w.Header().Set("x-restate-error-source", "ingress")
				w.WriteHeader(http.StatusNotFound)
			case "failed":
				w.Header().Set("x-restate-error-source", "invocation")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, `{"code":500,"message":"boom"}`)
			case "unavailable":
				w.Header().Set("x-restate-error-source", "ingress")
				w.WriteHeader(http.StatusServiceUnavailable)
			default:
				_, _ = fmt.Fprintf(w, `{"start":1,"end":2,"result":%s}`, eight())
			}
		default:
			http.NotFound(w, r)
		}
	})
	srv := newH2CServer(t, h, nil)
	tg := newRestateTarget(&Config{RestateIngress: srv.URL, RestateScope: "request", Async: true, RestateConnections: 2})
	op := &Op{ID: "req-1"}
	if err := tg.Do(context.Background(), W4, op); err != nil || op.Handle != "inv_1abc" {
		t.Fatalf("send: %v, handle %q", err, op.Handle)
	}
	if _, err := tg.Collect(context.Background(), W4, op, 50*time.Millisecond); err != errNotReady {
		t.Fatalf("first attach: %v, want errNotReady", err)
	}
	if c, err := tg.Collect(context.Background(), W4, op, time.Second); err != nil || c != (Collected{StartMs: 1000, EndMs: 2000, Status: "ok"}) {
		t.Fatalf("second attach: %+v, %v", c, err)
	}
	if _, err := tg.Collect(context.Background(), W4, op, 0); err != errNotReady {
		t.Fatalf("output while running: %v, want errNotReady", err)
	}
	// not accepted: by idempotency key and scope
	for key, want := range map[string]string{"req-2": "ok", "unknown": "not ready", "failed": "workflow_error", "unavailable": "error"} {
		c, err := tg.Collect(context.Background(), W4, &Op{ID: key}, time.Second)
		got := c.Status
		switch {
		case err == errNotReady:
			got = "not ready"
		case err != nil:
			got = "error"
		}
		if got != want {
			t.Errorf("%s: got %q (%v), want %q", key, got, err, want)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if tgt := targets[0]; tgt["target"] != "idempotentInvocation" || tgt["service"] != "W" || tgt["handler"] != "fanoutRemoteTimed" || tgt["scope"] != scopeOf(tgt["idempotencyKey"]) {
		t.Errorf("target %v", tgt)
	}
}

// Temporal: wait for the result; without waiting, describe the workflow first. Unknown workflows aren't ready.
func TestTemporalCollect(t *testing.T) {
	f := &collectTemporal{status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, result: `{"start":1,"end":2,"result":"` + b128 + `"}`}
	tg := &temporalTarget{clients: []client.Client{f}}
	if c, err := tg.Collect(context.Background(), W1b, &Op{ID: "a"}, time.Second); err != nil || c.Status != "ok" || c.EndMs != 2 {
		t.Errorf("wait: %+v, %v", c, err)
	}
	if c, err := tg.Collect(context.Background(), W1b, &Op{ID: "a"}, 0); err != nil || c.Status != "ok" {
		t.Errorf("look once, completed: %+v, %v", c, err)
	}
	f.status = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	if _, err := tg.Collect(context.Background(), W1b, &Op{ID: "a"}, 0); err != errNotReady {
		t.Errorf("look once, running: %v", err)
	}
	f.status = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	if c, err := tg.Collect(context.Background(), W1b, &Op{ID: "a"}, 0); err != nil || c.Status != "workflow_error" {
		t.Errorf("look once, terminated: %+v, %v", c, err)
	}
	f.notFound = true
	for _, wait := range []time.Duration{0, time.Second} {
		if _, err := tg.Collect(context.Background(), W1b, &Op{ID: "a"}, wait); err != errNotReady {
			t.Errorf("unknown workflow, wait %v: %v", wait, err)
		}
	}
}

type collectTemporal struct {
	client.Client
	status   enumspb.WorkflowExecutionStatus
	notFound bool
	result   string
}

func (f *collectTemporal) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if f.notFound {
		return nil, serviceerror.NewNotFound("workflow not found")
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: f.status}}, nil
}

func (f *collectTemporal) GetWorkflow(context.Context, string, string) client.WorkflowRun {
	return collectRun{f: f}
}

type collectRun struct {
	client.WorkflowRun
	f *collectTemporal
}

func (r collectRun) Get(_ context.Context, v any) error {
	if r.f.notFound {
		return serviceerror.NewNotFound("workflow not found")
	}
	return json.Unmarshal([]byte(r.f.result), v)
}

// DBOS: the app's result endpoint reads the status first and waits server-side; 204 not finished, 404 unknown, 422 failed.
func TestDBOSCollect(t *testing.T) {
	var calls atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/w/result/req-1" {
			http.Error(w, "unexpected "+r.URL.String(), http.StatusBadRequest)
			return
		}
		switch calls.Add(1) {
		case 1:
			if r.URL.Query().Get("timeoutMs") != "250" {
				http.Error(w, "timeoutMs "+r.URL.Query().Get("timeoutMs"), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case 2:
			w.WriteHeader(http.StatusNotFound)
		case 3:
			w.WriteHeader(http.StatusUnprocessableEntity)
		case 4:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"start": 1, "end": 3, "result": json.RawMessage(eight())})
		}
	})
	srv := newH2CServer(t, h, nil)
	tg := &dbosTarget{http: newHTTPClient(), base: srv.URL}
	op := &Op{ID: "req-1"}
	if _, err := tg.Collect(context.Background(), W4, op, 250*time.Millisecond); err != errNotReady {
		t.Fatalf("204: %v, want errNotReady", err)
	}
	if _, err := tg.Collect(context.Background(), W4, op, 0); err != errNotReady {
		t.Fatalf("404: %v, want errNotReady", err)
	}
	if c, err := tg.Collect(context.Background(), W4, op, 0); err != nil || c.Status != "workflow_error" {
		t.Fatalf("422: %+v, %v", c, err)
	}
	if _, err := tg.Collect(context.Background(), W4, op, 0); err == nil || err == errNotReady {
		t.Fatalf("503: %v, want an error", err)
	}
	if c, err := tg.Collect(context.Background(), W4, op, 0); err != nil || c.Status != "ok" || c.EndMs != 3 {
		t.Fatalf("200: %+v, %v", c, err)
	}
}
