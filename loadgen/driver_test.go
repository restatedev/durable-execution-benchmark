package main

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeTarget hangs on the first `hang` calls until the attempt's context ends (like a request on a
// connection to a silent node), then fails `fail` calls fast with a retryable error, then succeeds.
type fakeTarget struct {
	hang, fail int32
	calls      atomic.Int32
}

func (f *fakeTarget) Do(ctx context.Context, _ string, _ *Op) error {
	n := f.calls.Add(1)
	switch {
	case n <= f.hang:
		<-ctx.Done()
		return retryable("timeout", ctx.Err())
	case n <= f.hang+f.fail:
		return retryable("http_503", errors.New("unavailable"))
	}
	return nil
}

func (f *fakeTarget) Close() {}

func newTestDriver(t *testing.T, cfg *Config, target Target) *Driver {
	t.Helper()
	stats, err := newStats(t.TempDir(), []phase{{Name: "measure", Rate: 1, Duration: time.Second, Measured: true}})
	if err != nil {
		t.Fatal(err)
	}
	stats.start(time.Now()) // close() waits for the interval goroutine that start launches
	t.Cleanup(stats.close)
	cfg.Instance = "i0"
	return newDriver(cfg, target, simpleSource{}, stats)
}

func TestReattachIsNotAFailedAttempt(t *testing.T) {
	cfg := &Config{AttemptTimeout: time.Minute, RequestDeadline: 5 * time.Second, MaxBackoff: time.Second,
		ReattachAfter: 50 * time.Millisecond}
	d := newTestDriver(t, cfg, &fakeTarget{hang: 2})
	start := time.Now()
	attempts, reattaches, err := d.execute(0, &Op{Scheduled: start})
	if err != nil || attempts != 1 || reattaches != 2 {
		t.Fatalf("got attempts %d, reattaches %d, err %v; want 1, 2, nil", attempts, reattaches, err)
	}
	// re-issued at once: two cut attempts of 50 ms, no backoff
	if el := time.Since(start); el > 400*time.Millisecond {
		t.Errorf("took %v, want about 100 ms", el)
	}
	p := d.stats.phases[0]
	if len(p.attemptErrors) != 0 || p.reattaches != 2 {
		t.Errorf("attempt errors %v, reattaches %d; want none, 2", p.attemptErrors, p.reattaches)
	}
}

func TestWithoutReattachATimeoutIsAFailedAttempt(t *testing.T) {
	cfg := &Config{AttemptTimeout: 50 * time.Millisecond, RequestDeadline: 5 * time.Second, MaxBackoff: time.Second}
	d := newTestDriver(t, cfg, &fakeTarget{hang: 1})
	attempts, reattaches, err := d.execute(0, &Op{Scheduled: time.Now()})
	if err != nil || attempts != 2 || reattaches != 0 {
		t.Fatalf("got attempts %d, reattaches %d, err %v; want 2, 0, nil", attempts, reattaches, err)
	}
	if got := d.stats.phases[0].attemptErrors["timeout"]; got != 1 {
		t.Errorf("timeout attempt errors %d, want 1", got)
	}
}

func TestRequestDeadlineEndsReattaching(t *testing.T) {
	cfg := &Config{AttemptTimeout: time.Minute, RequestDeadline: 250 * time.Millisecond, MaxBackoff: time.Second,
		ReattachAfter: 100 * time.Millisecond, ReattachMax: 100 * time.Millisecond}
	d := newTestDriver(t, cfg, &fakeTarget{hang: 1000})
	attempts, reattaches, err := d.execute(0, &Op{Scheduled: time.Now()})
	if err == nil || err.Cause != "timeout" {
		t.Fatalf("err %v, want a timeout failure", err)
	}
	// cuts at about 100 and 200 ms (±10%); the last attempt ends at the request deadline (250 ms), so it is a failure
	if attempts != 1 || reattaches != 2 {
		t.Errorf("got attempts %d, reattaches %d; want 1, 2", attempts, reattaches)
	}
}

func TestMaxBackoffCapsTheWait(t *testing.T) {
	cfg := &Config{AttemptTimeout: time.Minute, RequestDeadline: 5 * time.Second, MaxBackoff: 20 * time.Millisecond}
	d := newTestDriver(t, cfg, &fakeTarget{fail: 10})
	start := time.Now()
	attempts, _, err := d.execute(0, &Op{Scheduled: start})
	if err != nil || attempts != 11 {
		t.Fatalf("got attempts %d, err %v; want 11, nil", attempts, err)
	}
	// 10 backoffs of at most 1.5 × 20 ms; with the default 1 s cap this would take several seconds
	if el := time.Since(start); el > time.Second {
		t.Errorf("took %v, want well under 1 s", el)
	}
}

func TestRequestLog(t *testing.T) {
	dir := t.TempDir()
	s, err := newStats(dir, []phase{{Name: "measure", Rate: 1, Duration: time.Second, Measured: true}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.enableRequestLog(dir); err != nil {
		t.Fatal(err)
	}
	s.start(time.Now())
	at := time.UnixMilli(1_700_000_000_123)
	s.record(0, &Op{Scheduled: at, Seq: 7}, 12345*time.Microsecond, 2, 1, nil)
	s.record(0, &Op{Scheduled: at}, time.Second, 3, 0, &OpError{Cause: "http_503"})
	s.dropped(0, &Op{Scheduled: at})
	s.close()

	f, err := os.Open(filepath.Join(dir, "requests.csv.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	want := "scheduled_unix_ms,latency_ms,attempts,reattaches,result,seq,start_unix_ms,end_unix_ms,collected\n" +
		"1700000000123,12.345,2,1,ok,7,,,\n" +
		"1700000000123,1000.000,3,0,http_503,0,,,\n" +
		"1700000000123,0.000,0,0,dropped,0,,,\n"
	if string(b) != want {
		t.Errorf("request log:\n%s\nwant:\n%s", b, want)
	}
	att, err := os.ReadFile(filepath.Join(dir, "attempts.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(att), "unix_ms,phase,cause,count\n") {
		t.Errorf("attempts.csv header: %q", att)
	}
}
