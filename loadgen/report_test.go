package main

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

var testPhases = []phase{
	{Name: "warmup", Rate: 10, Duration: time.Second},
	{Name: "measure", Rate: 10, Duration: time.Second, Measured: true},
}

// writeTestInstance records random latencies through Stats, as `run` does, and writes summary.json.
// It also records the measured phase's latencies into ref and refClass, for comparison.
func writeTestInstance(t *testing.T, dir, instance string, seed uint64, ref *hdr.Histogram, refClass map[string]*hdr.Histogram) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	s, err := newStats(dir, testPhases)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(seed, 7))
	t0 := time.Now()
	s.start(t0)
	for i := range testPhases {
		s.phaseStarted(i, t0.Add(time.Duration(i)*time.Second))
		for range 5000 {
			class := []string{"hot", "uniform"}[rng.IntN(2)]
			lat := time.Duration(rng.ExpFloat64()*float64(5*time.Millisecond)) + time.Millisecond
			if class == "hot" {
				lat *= 3
			}
			s.scheduled(i)
			s.record(i, &Op{Class: class}, lat, 1, 0, nil)
			if testPhases[i].Measured {
				recordUs(ref, lat)
				recordUs(refClass[class], lat)
			}
		}
		s.phaseEnded(i, t0.Add(time.Duration(i+1)*time.Second))
	}
	s.close()
	c := &Config{System: "restate", Workload: A1, RunID: "r1", Instance: instance}
	if err := s.writeSummary(filepath.Join(dir, "summary.json"), c, 0); err != nil {
		t.Fatal(err)
	}
}

func TestReportMergesExactly(t *testing.T) {
	root := t.TempDir()
	ref := newHist()
	refClass := map[string]*hdr.Histogram{"hot": newHist(), "uniform": newHist()}
	var dirs []string
	for i := range 3 {
		d := filepath.Join(root, fmt.Sprintf("i%d", i))
		writeTestInstance(t, d, fmt.Sprintf("i%d", i), uint64(i+1), ref, refClass)
		dirs = append(dirs, d)
	}
	out := filepath.Join(root, "report")
	if err := report(&Config{Out: out}, dirs); err != nil {
		t.Fatal(err)
	}
	var rep runReport
	b, _ := os.ReadFile(filepath.Join(out, "report.json"))
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	m := rep.Phases[1]
	if m.Name != "measure" || m.LatencySource != sourceExact || m.OK != 15000 || m.Scheduled != 15000 {
		t.Fatalf("unexpected measured phase: %+v", m)
	}
	if got, want := m.Latency, summarizeHDR(ref); got != want {
		t.Errorf("merged latency\n got %+v\nwant %+v", got, want)
	}
	for k, h := range refClass {
		if got, want := m.Classes[k], summarizeHDR(h); got != want {
			t.Errorf("class %s\n got %+v\nwant %+v", k, got, want)
		}
	}
	if len(m.InstanceP99Ms) != 3 {
		t.Errorf("instance_p99_ms: %v", m.InstanceP99Ms)
	}
	if _, err := os.Stat(filepath.Join(out, "intervals.csv")); err != nil {
		t.Error(err)
	}
}

func TestReportRejectsMixedRuns(t *testing.T) {
	root := t.TempDir()
	ref, refClass := newHist(), map[string]*hdr.Histogram{"hot": newHist(), "uniform": newHist()}
	a, b := filepath.Join(root, "a"), filepath.Join(root, "b")
	writeTestInstance(t, a, "i0", 1, ref, refClass)
	writeTestInstance(t, b, "i0", 2, ref, refClass)
	if err := report(&Config{Out: filepath.Join(root, "r")}, []string{a, b}); err == nil || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("expected a duplicate-instance error, got %v", err)
	}
}

// TestHlogFormats checks that logs from the current writer (timestamps relative to BaseTime) and from
// earlier loadgen versions (BaseTime line, but absolute timestamps) read back to the same absolute times.
func TestHlogFormats(t *testing.T) {
	dir := t.TempDir()
	s, err := newStats(dir, testPhases)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	s.start(t0)
	s.phaseStarted(0, t0)
	s.record(0, &Op{}, 5*time.Millisecond, 1, 0, nil)
	s.close()
	ivs, err := readHlog(filepath.Join(dir, "latency.hlog"))
	if err != nil {
		t.Fatal(err)
	}
	if len(ivs) != 1 || abs(ivs[0].startMs-t0.UnixMilli()) > 1 || ivs[0].h.TotalCount() != 1 || ivs[0].tag != "warmup" {
		t.Fatalf("current format: %+v (t0 %d)", ivs, t0.UnixMilli())
	}
	f, _ := os.Open(filepath.Join(dir, "latency.hlog"))
	defer f.Close()
	lh, err := hdr.NewHistogramLogReader(f).NextIntervalHistogram()
	if err != nil || lh == nil || abs(lh.StartTimeMs()-t0.UnixMilli()) > 1 {
		t.Fatalf("HdrHistogram's own log reader: %v, %v (t0 %d)", lh, err, t0.UnixMilli())
	}

	h := newHist()
	_ = h.RecordValue(5000)
	enc, _ := h.EncodeV2()
	old := fmt.Sprintf("#[BaseTime: 1794332462 (seconds since epoch)]\nTag=warmup,1794332462.500000,1.001000,0.005,%s\n", enc)
	path := filepath.Join(dir, "old.hlog")
	_ = os.WriteFile(path, []byte(old), 0o644)
	ivs, err = readHlog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(ivs) != 1 || ivs[0].startMs != 1794332462500 || ivs[0].endMs != 1794332463501 {
		t.Fatalf("old format: %+v", ivs)
	}
}

func TestPhaseOfUsesMidpoint(t *testing.T) {
	base := time.UnixMilli(1_000_000)
	phases := []phaseSummary{{Name: "warmup", Start: base}, {Name: "measure", Start: base.Add(10 * time.Second)}}
	iv := func(startMs, endMs int64) hlogInterval {
		return hlogInterval{startMs: base.UnixMilli() + startMs, endMs: base.UnixMilli() + endMs}
	}
	for _, c := range []struct {
		iv   hlogInterval
		want int
	}{
		{iv(9_000, 10_000), 0},  // the last warmup second
		{iv(9_400, 10_400), 0},  // straddles the boundary, mostly warmup
		{iv(9_600, 10_600), 1},  // straddles the boundary, mostly measured
		{iv(70_000, 71_000), 1}, // drain: belongs to the last phase
		{iv(-2_000, -1_000), -1},
	} {
		if got := phaseOf(phases, c.iv); got != c.want {
			t.Errorf("interval %d–%d: phase %d, want %d", c.iv.startMs, c.iv.endMs, got, c.want)
		}
	}
}

func abs(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}
