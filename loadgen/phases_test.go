package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPhasesWithDurationsAndSettle(t *testing.T) {
	c := &Config{System: "restate", Workload: W1b, RatesRaw: "30,150,30", DurationsRaw: "5m, 3m,15m",
		Settle: time.Minute, Warmup: time.Minute, Duration: time.Hour, Arrivals: "poisson", MaxBackoff: time.Second}
	if err := c.validate(true); err != nil {
		t.Fatal(err)
	}
	got := phasesFor(c)
	want := []phase{
		{Name: "warmup", Kind: kindWarmup, Rate: 30, Duration: time.Minute},
		{Name: "step1", Kind: kindMeasured, Rate: 30, Duration: 5 * time.Minute, Measured: true},
		{Name: "settle2", Kind: kindSettle, Rate: 150, Duration: time.Minute},
		{Name: "step2", Kind: kindMeasured, Rate: 150, Duration: 3 * time.Minute, Measured: true},
		{Name: "settle3", Kind: kindSettle, Rate: 30, Duration: time.Minute},
		{Name: "step3", Kind: kindMeasured, Rate: 30, Duration: 15 * time.Minute, Measured: true},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d phases %+v, want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("phase %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestPhasesDefaultsUnchanged(t *testing.T) {
	// Without --durations and --settle the schedule is as before: warmup, then one phase per rate.
	c := &Config{System: "dbos", Workload: W1a, RatesRaw: "100", Warmup: 30 * time.Second, Duration: time.Minute,
		Arrivals: "poisson", MaxBackoff: time.Second}
	if err := c.validate(true); err != nil {
		t.Fatal(err)
	}
	got := phasesFor(c)
	if len(got) != 2 || got[0].kind() != kindWarmup || got[1].Name != "measure" || got[1].Duration != time.Minute || !got[1].Measured {
		t.Errorf("got %+v", got)
	}
}

func TestDurationsValidation(t *testing.T) {
	base := func() *Config {
		return &Config{System: "temporal", Workload: W1b, RatesRaw: "10,20", Arrivals: "poisson", MaxBackoff: time.Second}
	}
	c := base()
	c.DurationsRaw = "1m"
	if err := c.validate(true); err == nil {
		t.Error("one duration for two rates: want an error")
	}
	c = base()
	c.DurationsRaw = "1m,0s"
	if err := c.validate(true); err == nil {
		t.Error("zero duration: want an error")
	}
}

// TestRunPhaseBoundaries runs a short schedule and checks that each phase starts exactly where the
// previous one ended, that the PHASE lines carry those boundaries, and that summary.json records the
// kind and planned length of every phase.
func TestRunPhaseBoundaries(t *testing.T) {
	phases := []phase{
		{Name: "warmup", Kind: kindWarmup, Rate: 200, Duration: 100 * time.Millisecond},
		{Name: "step1", Kind: kindMeasured, Rate: 200, Duration: 200 * time.Millisecond, Measured: true},
		{Name: "settle2", Kind: kindSettle, Rate: 400, Duration: 100 * time.Millisecond},
		{Name: "step2", Kind: kindMeasured, Rate: 400, Duration: 150 * time.Millisecond, Measured: true},
	}
	dir := t.TempDir()
	stats, err := newStats(dir, phases)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &Config{System: "restate", Workload: W1a, Instance: "i0", RunID: "r", MaxInflight: 1000, Arrivals: "uniform",
		AttemptTimeout: time.Second, RequestDeadline: time.Second, MaxBackoff: time.Second, Drain: time.Second}
	d := newDriver(cfg, &fakeTarget{}, simpleSource{}, stats)
	var out bytes.Buffer
	d.phaseOut = &out
	if n := d.run(context.Background(), phases); n != 0 {
		t.Fatalf("%d unfinished", n)
	}
	stats.close()

	// boundaries: back to back, at the planned offsets
	t0 := stats.phases[0].start
	offset := time.Duration(0)
	for i, p := range stats.phases {
		if want := t0.Add(offset); !p.start.Equal(want) {
			t.Errorf("phase %d starts at +%v, want +%v", i, p.start.Sub(t0), offset)
		}
		offset += phases[i].Duration
		if want := t0.Add(offset); !p.end.Equal(want) {
			t.Errorf("phase %d ends at +%v, want +%v", i, p.end.Sub(t0), offset)
		}
	}
	// uniform arrivals: rate × duration requests per phase, give or take one
	for i, p := range stats.phases {
		want := int64(phases[i].Rate * phases[i].Duration.Seconds())
		if p.scheduled < want-1 || p.scheduled > want+1 {
			t.Errorf("phase %d: %d scheduled, want about %d", i, p.scheduled, want)
		}
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != len(phases)+1 {
		t.Fatalf("PHASE lines:\n%s", out.String())
	}
	kinds := []string{"warmup", "measured", "settle", "measured", "end"}
	for i, l := range lines {
		f := strings.Fields(l)
		if f[0] != "PHASE" || f[2] != kinds[i] {
			t.Errorf("line %d: %q, want kind %s", i, l, kinds[i])
		}
		ts, err := time.Parse(time.RFC3339Nano, strings.TrimPrefix(f[len(f)-1], "t="))
		if err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		var want time.Time
		if i < len(phases) {
			want = stats.phases[i].start
		} else {
			want = stats.phases[len(phases)-1].end
		}
		if !ts.Equal(want) {
			t.Errorf("line %d: t=%v, want %v", i, ts, want)
		}
	}
	if !strings.Contains(lines[1], "name=step1 rate=200 ") {
		t.Errorf("line 1: %q", lines[1])
	}

	if err := stats.writeSummary(filepath.Join(dir, "summary.json"), cfg, 0); err != nil {
		t.Fatal(err)
	}
	var sum runSummary
	b, _ := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err := json.Unmarshal(b, &sum); err != nil {
		t.Fatal(err)
	}
	for i, p := range sum.Phases {
		if p.Kind != phases[i].Kind || p.PlannedS != phases[i].Duration.Seconds() {
			t.Errorf("summary phase %d: kind %q planned %v", i, p.Kind, p.PlannedS)
		}
	}
}

// TestReportMergesAttemptsAndRequests writes two instances with settle phases, failed attempts and
// request logs, and checks the merged attempts.csv and requests.csv.gz.
func TestReportMergesAttemptsAndRequests(t *testing.T) {
	phases := []phase{
		{Name: "warmup", Kind: kindWarmup, Rate: 10, Duration: time.Second},
		{Name: "step1", Kind: kindMeasured, Rate: 10, Duration: 2 * time.Second, Measured: true},
		{Name: "settle2", Kind: kindSettle, Rate: 20, Duration: time.Second},
		{Name: "step2", Kind: kindMeasured, Rate: 20, Duration: 5 * time.Second, Measured: true},
	}
	root := t.TempDir()
	sec := time.Now().Truncate(time.Second).Add(-time.Hour)
	var dirs []string
	for n, inst := range []string{"i0", "i1"} {
		dir := filepath.Join(root, inst)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		s, err := newStats(dir, phases)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.enableRequestLog(dir); err != nil {
			t.Fatal(err)
		}
		s.start(sec)
		start := sec
		for i := range phases {
			s.phaseStarted(i, start)
			s.scheduled(i)
			s.record(i, &Op{Scheduled: start, Seq: uint64(i + 1)}, 5*time.Millisecond, 1, 0, nil)
			start = start.Add(phases[i].Duration)
			s.phaseEnded(i, start)
		}
		// two failed attempts and one re-attach in the same second, written by one flush
		s.attemptError(3, "http_503")
		s.attemptError(3, "http_503")
		s.reattach(3)
		s.flushInterval(sec.Add(10*time.Second + time.Duration(n)*100*time.Millisecond))
		s.close()
		c := &Config{System: "temporal", Workload: W1b, RunID: "r", Instance: inst}
		if err := s.writeSummary(filepath.Join(dir, "summary.json"), c, 0); err != nil {
			t.Fatal(err)
		}
		dirs = append(dirs, dir)
	}
	out := filepath.Join(root, "merged")
	if err := report(&Config{Out: out}, dirs); err != nil {
		t.Fatal(err)
	}

	var rep runReport
	b, _ := os.ReadFile(filepath.Join(out, "report.json"))
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	if len(rep.Phases) != 4 || rep.Phases[2].Kind != kindSettle || rep.Phases[3].PlannedS != 5 || rep.Phases[3].OK != 2 {
		t.Errorf("report phases: %+v", rep.Phases)
	}

	att, err := os.ReadFile(filepath.Join(out, "attempts.csv"))
	if err != nil {
		t.Fatal(err)
	}
	s10 := sec.Add(10 * time.Second).Unix()
	want := "unix_s,phase,cause,count\n" +
		itoa(s10) + ",step2,http_503,4\n" +
		itoa(s10) + ",step2,reattach,2\n"
	if string(att) != want {
		t.Errorf("attempts.csv:\n%s\nwant:\n%s", att, want)
	}

	f, err := os.Open(filepath.Join(out, "requests.csv.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(zr)
	var rows []string
	for sc.Scan() {
		rows = append(rows, sc.Text())
	}
	if len(rows) != 1+2*4 || rows[0] != "instance,scheduled_unix_ms,latency_ms,attempts,reattaches,result,seq,start_unix_ms,end_unix_ms,collected" ||
		!strings.HasPrefix(rows[1], "i0,") || !strings.HasPrefix(rows[8], "i1,") || !strings.HasSuffix(rows[8], ",5.000,1,0,ok,4,,,") {
		t.Errorf("requests.csv.gz rows:\n%s", strings.Join(rows, "\n"))
	}
}

func itoa(v int64) string { return uitoa(uint64(v)) }
