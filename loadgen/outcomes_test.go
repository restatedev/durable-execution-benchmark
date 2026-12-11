package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestOutcomes classifies the requests of two instances from their request logs: collected on time, slower
// than 5 and 10 min, late, never completed, not accepted (and found completed anyway), not sent, with a wrong result
// and failed in the system.
func TestOutcomes(t *testing.T) {
	phases := []phase{
		{Name: "warmup", Kind: kindWarmup, Rate: 1, Duration: time.Minute},
		{Name: "step1", Kind: kindMeasured, Rate: 1, Duration: time.Minute, Measured: true},
	}
	root := t.TempDir()
	base := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	at := func(k int) time.Time { return base.Add(time.Duration(k) * time.Second) }
	ms := func(k int, d time.Duration) int64 { return at(k).Add(d).UnixMilli() }

	// instance writes one instance: request k (seq k) is scheduled at base + k s; seq 1 is the warmup.
	// outcome per seq: a Collected, an *OpError (submission failed, not collected), a notAcc (submission failed,
	// then collected), or "dropped".
	instance := func(name string, outcome map[int]any, n int) string {
		dir := filepath.Join(root, name)
		_ = os.MkdirAll(dir, 0o755)
		s, err := newStats(dir, phases)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.enableRequestLog(dir); err != nil {
			t.Fatal(err)
		}
		s.start(base)
		for k := 1; k <= n; k++ {
			ph := 0
			if k > 1 {
				ph = 1
			}
			if k == 2 {
				s.phaseEnded(0, base.Add(time.Minute))
				s.phaseStarted(1, base.Add(time.Minute))
			} else if k == 1 {
				s.phaseStarted(0, base)
			}
			s.scheduled(ph)
			op := &Op{Seq: uint64(k), Scheduled: at(k)}
			switch o := outcome[k].(type) {
			case Collected:
				s.count(ph, op, 5*time.Millisecond, 1, nil)
				s.collected(ph, op, 5*time.Millisecond, 1, 0, nil, o)
			case notAcc:
				s.count(ph, op, time.Minute, 4, o.err)
				s.collected(ph, op, time.Minute, 4, 3, o.err, o.c)
			case *OpError:
				s.record(ph, op, time.Minute, 3, 0, o)
			case string:
				s.dropped(ph, op)
			}
		}
		s.phaseEnded(1, base.Add(2*time.Minute))
		s.close()
		if err := s.writeSummary(filepath.Join(dir, "summary.json"), &Config{System: "restate", Workload: W4, RunID: "r", Instance: name}, 0); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	ok := func(k int, d time.Duration) Collected {
		return Collected{StartMs: ms(k, time.Second), EndMs: ms(k, d), Status: "ok"}
	}
	i0 := instance("i0", map[int]any{
		1:  ok(1, 10*time.Millisecond),
		2:  ok(2, 6*time.Minute),               // > 5 min
		3:  ok(3, 11*time.Minute),              // > 5 and > 10 min
		4:  ok(4, 31*time.Minute),              // after the window
		5:  Collected{Status: "not_completed"}, // accepted, never completed
		6:  &OpError{Cause: "http_503"},        // rejected until the submission deadline
		7:  "dropped",                          // the client's in-flight limit
		8:  Collected{EndMs: ms(8, 2*time.Second), Status: "bad_result"},
		9:  Collected{Status: "workflow_error"},
		10: notAcc{&OpError{Cause: "timeout"}, ok(10, 3*time.Second)}, // not accepted, run anyway
	}, 10)
	i1 := instance("i1", map[int]any{1: ok(1, time.Second), 2: ok(2, 7*time.Minute), 3: Collected{Status: "not_completed"}}, 3)

	out := filepath.Join(root, "out")
	c := &Config{Out: out, Window: 30 * time.Minute, SlowRaw: "5m,10m"}
	if err := outcomes(c, []string{i0, i1}); err != nil {
		t.Fatal(err)
	}
	var rep outcomeReport
	b, _ := os.ReadFile(filepath.Join(out, "outcomes.json"))
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	m := rep.Measured
	if m.Scheduled != 11 || m.Completed != 3 || m.Failed != 8 || m.NotAccepted != 2 || m.NotCompleted != 5 {
		t.Errorf("measured: %+v", m)
	}
	if m.NotAccBy["http_503"] != 1 || m.NotAccBy["timeout"] != 1 || m.NotAccFound["ok"] != 1 || m.NotAccFound["not_collected"] != 1 {
		t.Errorf("not accepted: by cause %v, found %v", m.NotAccBy, m.NotAccFound)
	}
	wantFailed := map[string]int64{"completed_late": 1, "accepted_not_completed": 2, "not_accepted": 2,
		"not_sent": 1, "bad_result": 1, "workflow_error": 1}
	for k, v := range wantFailed {
		if m.FailedBy[k] != v {
			t.Errorf("failed_by_reason[%s] = %d, want %d (%v)", k, m.FailedBy[k], v, m.FailedBy)
		}
	}
	if m.CompletedSlow["300"] != 3 || m.CompletedSlow["600"] != 1 {
		t.Errorf("slower than: %v", m.CompletedSlow)
	}
	if m.Share["failed"].(float64) != 8.0/11 || m.Share["not_accepted"].(float64) != 2.0/11 || m.Share["slower_than_300s"].(float64) != 3.0/11 {
		t.Errorf("shares: %v", m.Share)
	}
	if q := m.CompletionMs; q == nil || q.Max != (11*time.Minute).Milliseconds() || q.P50 != (7*time.Minute).Milliseconds() {
		t.Errorf("completion ms: %+v", q)
	}
	if q := m.StartDelayMs; q == nil || q.Max != 1000 {
		t.Errorf("start delay ms: %+v", q)
	}
	if rep.Phases[0].Name != "warmup" || rep.Phases[0].Completed != 2 || rep.Phases[0].Measured {
		t.Errorf("warmup: %+v", rep.Phases[0])
	}
	csv, _ := os.ReadFile(filepath.Join(out, "outcomes.csv"))
	if !strings.HasPrefix(string(csv), "unix_s,phase,scheduled,completed,failed,not_accepted,not_completed,slower_than_300s,slower_than_600s,p50_ms,p99_ms,max_ms\n") {
		t.Errorf("outcomes.csv:\n%s", csv)
	}

	// The summary carries the collectors' view per phase.
	var sum runSummary
	b, _ = os.ReadFile(filepath.Join(i0, "summary.json"))
	_ = json.Unmarshal(b, &sum)
	if cs := sum.Phases[1].Collection; cs == nil || cs.ByStatus["ok"] != 3 || cs.ByStatus["not_completed"] != 1 || cs.Completion.Count != 3 ||
		cs.NotAccepted["ok"] != 1 {
		t.Errorf("collection summary: %+v", cs)
	}
}

// notAcc is a request whose submission failed and which the collectors then looked for.
type notAcc struct {
	err *OpError
	c   Collected
}
