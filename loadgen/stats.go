package main

import (
	"bufio"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// Latencies are recorded in microseconds, from 1 µs to 30 min, with 3 significant digits.
const maxLatencyUs = int64(time.Hour / time.Microsecond) // completion times of asynchronous runs reach window + grace

func newHist() *hdr.Histogram { return hdr.New(1, maxLatencyUs, 3) }

func recordUs(h *hdr.Histogram, d time.Duration) {
	us := d.Microseconds()
	if us < 1 {
		us = 1
	}
	if us > maxLatencyUs {
		us = maxLatencyUs
	}
	_ = h.RecordValue(us)
}

// Phase kinds. Only measured phases count toward results; warmup and settle phases are recorded too.
const (
	kindWarmup   = "warmup"
	kindSettle   = "settle"
	kindMeasured = "measured"
)

type phase struct {
	Name     string
	Kind     string // kindWarmup, kindSettle or kindMeasured
	Rate     float64
	Duration time.Duration // planned length
	Measured bool
}

// kind returns the phase kind, also for phases built without one (tests, older code paths).
func (p phase) kind() string {
	switch {
	case p.Kind != "":
		return p.Kind
	case p.Measured:
		return kindMeasured
	}
	return kindWarmup
}

type phaseStats struct {
	phase
	start, end    time.Time
	scheduled     int64
	dropped       int64
	ok            int64
	failed        int64
	retries       int64
	reattaches    int64            // attempts cut and re-issued with the same ID (--reattach-after)
	failures      map[string]int64 // final failures by cause
	attemptErrors map[string]int64 // failed attempts by cause, including those that were retried
	hist          *hdr.Histogram   // latency of successful requests
	classHist     map[string]*hdr.Histogram
	sendLag       *hdr.Histogram // how late each sent request's first attempt started (load generator CPU)

	// Asynchronous runs: what the collectors found, by the phase each request was scheduled in.
	collectStatus map[string]int64 // accepted requests: ok, bad_result, workflow_error, not_completed
	notAccepted   map[string]int64 // requests whose submission failed, by the same statuses
	collectErrors map[string]int64 // failed collection calls by cause (retried)
	completion    *hdr.Histogram   // end − scheduled, of the requests collected ok
	startDelay    *hdr.Histogram   // start − scheduled
	execution     *hdr.Histogram   // end − start
}

// Stats collects results per phase and per one-second interval.
type Stats struct {
	mu     sync.Mutex
	phases []*phaseStats

	ivStart  time.Time
	ivHist   *hdr.Histogram
	ivOK     int64
	ivFailed int64
	ivDrop   int64
	ivPhase  string
	ivAtt    map[string]int64 // failed attempts by cause, and "reattach", in the current second
	ivLagMax time.Duration    // the largest send lag in the current second

	csvFile  *os.File
	csv      *csv.Writer
	attFile  *os.File
	att      *csv.Writer
	hlogFile *os.File
	hlog     *hdr.HistogramLogWriter
	stop     chan struct{}
	done     chan struct{}

	reqMu   sync.Mutex
	reqFile *os.File
	reqGz   *gzip.Writer
	reqBuf  *bufio.Writer // nil unless the request log is on
}

func newStats(out string, phases []phase) (*Stats, error) {
	s := &Stats{ivHist: newHist(), ivAtt: map[string]int64{}, stop: make(chan struct{}), done: make(chan struct{})}
	for _, p := range phases {
		s.phases = append(s.phases, &phaseStats{
			phase: p, failures: map[string]int64{}, attemptErrors: map[string]int64{},
			hist: newHist(), classHist: map[string]*hdr.Histogram{}, sendLag: newHist(),
			collectStatus: map[string]int64{}, notAccepted: map[string]int64{}, collectErrors: map[string]int64{},
			completion: newHist(), startDelay: newHist(), execution: newHist(),
		})
	}
	var err error
	if s.csvFile, err = os.Create(filepath.Join(out, "intervals.csv")); err != nil {
		return nil, err
	}
	s.csv = csv.NewWriter(s.csvFile)
	_ = s.csv.Write([]string{"unix_ms", "phase", "ok", "failed", "dropped", "p50_ms", "p99_ms", "max_ms", "send_lag_max_ms"})
	if s.attFile, err = os.Create(filepath.Join(out, "attempts.csv")); err != nil {
		return nil, err
	}
	s.att = csv.NewWriter(s.attFile)
	_ = s.att.Write([]string{"unix_ms", "phase", "cause", "count"})
	if s.hlogFile, err = os.Create(filepath.Join(out, "latency.hlog")); err != nil {
		return nil, err
	}
	s.hlog = hdr.NewHistogramLogWriter(s.hlogFile)
	_ = s.hlog.OutputLogFormatVersion()
	_ = s.hlog.OutputComment("latency of successful requests in microseconds, one histogram per second, tagged with the phase")
	_ = s.hlog.OutputLegend()
	return s, nil
}

// enableRequestLog writes one row per request to requests.csv.gz in out: the scheduled time, the
// latency (until success or the final failure; in asynchronous runs, of the submission), the attempts, the
// re-attaches, the result ("ok", the failure cause, or "dropped"), the sequence number, the request ID's last
// part (run ID, instance and sequence number make the ID), and in asynchronous runs what the collectors found:
// the workflow's start and end (Unix ms, from its result) and the collection's status (ok, bad_result,
// workflow_error, not_completed; empty if the request wasn't collected). Latency by scheduled second, the
// failover metrics of WORKLOAD.md §11–§12 and the outcomes of asynchronous runs (loadgen outcomes) come from it.
func (s *Stats) enableRequestLog(out string) error {
	f, err := os.Create(filepath.Join(out, "requests.csv.gz"))
	if err != nil {
		return err
	}
	s.reqFile = f
	s.reqGz = gzip.NewWriter(f)
	s.reqBuf = bufio.NewWriterSize(s.reqGz, 1<<20)
	_, err = s.reqBuf.WriteString("scheduled_unix_ms,latency_ms,attempts,reattaches,result,seq,start_unix_ms,end_unix_ms,collected\n")
	return err
}

func (s *Stats) logRequest(op *Op, latency time.Duration, attempts, reattaches int, result string, c *Collected) {
	if s.reqBuf == nil {
		return
	}
	var b []byte
	b = strconv.AppendInt(b, op.Scheduled.UnixMilli(), 10)
	b = append(b, ',')
	b = strconv.AppendFloat(b, float64(latency.Microseconds())/1000, 'f', 3, 64)
	b = append(b, ',')
	b = strconv.AppendInt(b, int64(attempts), 10)
	b = append(b, ',')
	b = strconv.AppendInt(b, int64(reattaches), 10)
	b = append(b, ',')
	b = append(b, result...)
	b = append(b, ',')
	b = strconv.AppendUint(b, op.Seq, 10)
	b = append(b, ',')
	if c != nil {
		if c.StartMs > 0 {
			b = strconv.AppendInt(b, c.StartMs, 10)
		}
		b = append(b, ',')
		if c.EndMs > 0 {
			b = strconv.AppendInt(b, c.EndMs, 10)
		}
		b = append(b, ',')
		b = append(b, c.Status...)
	} else {
		b = append(b, ",,"...)
	}
	b = append(b, '\n')
	s.reqMu.Lock()
	_, _ = s.reqBuf.Write(b)
	s.reqMu.Unlock()
}

// start begins the one-second interval reporting.
func (s *Stats) start(t time.Time) {
	s.mu.Lock()
	s.ivStart = t
	// Interval timestamps are written relative to the base time, which the log states in whole seconds.
	base := t.UnixMilli() / 1000 * 1000
	s.hlog.SetBaseTime(base)
	_ = s.hlog.OutputStartTime(base)
	_ = s.hlog.OutputBaseTime(base)
	s.mu.Unlock()
	go func() {
		defer close(s.done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				s.flushInterval(time.Now())
			case <-s.stop:
				s.flushInterval(time.Now())
				return
			}
		}
	}()
}

func (s *Stats) flushInterval(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.ivHist
	h.SetStartTimeMs(s.ivStart.UnixMilli())
	h.SetEndTimeMs(now.UnixMilli())
	h.SetTag(s.ivPhase)
	_ = s.csv.Write([]string{
		strconv.FormatInt(now.UnixMilli(), 10), s.ivPhase,
		strconv.FormatInt(s.ivOK, 10), strconv.FormatInt(s.ivFailed, 10), strconv.FormatInt(s.ivDrop, 10),
		ms(h.ValueAtQuantile(50)), ms(h.ValueAtQuantile(99)), ms(h.Max()), ms(s.ivLagMax.Microseconds()),
	})
	if h.TotalCount() > 0 {
		_ = s.hlog.OutputIntervalHistogram(h)
	}
	s.csv.Flush()
	for _, cause := range slices.Sorted(maps.Keys(s.ivAtt)) {
		_ = s.att.Write([]string{strconv.FormatInt(now.UnixMilli(), 10), s.ivPhase, cause, strconv.FormatInt(s.ivAtt[cause], 10)})
	}
	s.att.Flush()
	clear(s.ivAtt)
	s.ivHist = newHist()
	s.ivStart, s.ivOK, s.ivFailed, s.ivDrop, s.ivLagMax = now, 0, 0, 0, 0
}

func ms(us int64) string { return strconv.FormatFloat(float64(us)/1000, 'f', 3, 64) }

func (s *Stats) phaseStarted(i int, t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.phases[i].start = t
	s.ivPhase = s.phases[i].Name
}

func (s *Stats) phaseEnded(i int, t time.Time) {
	s.mu.Lock()
	s.phases[i].end = t
	s.mu.Unlock()
}

func (s *Stats) scheduled(i int) {
	s.mu.Lock()
	s.phases[i].scheduled++
	s.mu.Unlock()
}

func (s *Stats) dropped(i int, op *Op) {
	s.mu.Lock()
	s.phases[i].dropped++
	s.ivDrop++
	s.mu.Unlock()
	s.logRequest(op, 0, 0, 0, "dropped", nil)
}

func (s *Stats) attemptError(i int, cause string) {
	s.mu.Lock()
	s.phases[i].attemptErrors[cause]++
	s.ivAtt[cause]++
	s.mu.Unlock()
}

// sendLag records how late a request's first attempt started after its scheduled time. The driver
// sends open loop, so this stays near zero unless the load generator is short of CPU; then the
// latencies it reports include its own delay.
func (s *Stats) sendLag(i int, lag time.Duration) {
	s.mu.Lock()
	recordUs(s.phases[i].sendLag, lag)
	s.ivLagMax = max(s.ivLagMax, lag)
	s.mu.Unlock()
}

func (s *Stats) reattach(i int) {
	s.mu.Lock()
	s.phases[i].reattaches++
	s.ivAtt["reattach"]++
	s.mu.Unlock()
}

// record a finished request: err is nil on success. Latency runs from the scheduled send time.
// attempts counts the attempts that ended in success or failure; reattaches those cut and re-issued.
func (s *Stats) record(i int, op *Op, latency time.Duration, attempts, reattaches int, err *OpError) {
	result := "ok"
	if err != nil {
		result = err.Cause
	}
	s.logRequest(op, latency, attempts, reattaches, result, nil)
	s.count(i, op, latency, attempts, err)
}

// collected records what the collection of a submitted request found, in the phase the request was scheduled
// in, and writes its request log row. The submission itself was counted when it ended (count); subErr is its
// failure, nil if it was accepted. The completion histograms hold accepted requests only.
func (s *Stats) collected(i int, op *Op, latency time.Duration, attempts, reattaches int, subErr *OpError, c Collected) {
	result := "ok"
	if subErr != nil {
		result = subErr.Cause
	}
	s.logRequest(op, latency, attempts, reattaches, result, &c)
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.phases[i]
	if subErr != nil {
		p.notAccepted[c.Status]++
		return
	}
	p.collectStatus[c.Status]++
	if c.Status != "ok" {
		return
	}
	sched := op.Scheduled.UnixMilli()
	recordUs(p.completion, time.Duration(c.EndMs-sched)*time.Millisecond)
	if c.StartMs > 0 {
		recordUs(p.startDelay, time.Duration(c.StartMs-sched)*time.Millisecond)
		recordUs(p.execution, time.Duration(c.EndMs-c.StartMs)*time.Millisecond)
	}
}

// collectError counts a failed collection attempt (retried).
func (s *Stats) collectError(i int, cause string) {
	s.mu.Lock()
	s.phases[i].collectErrors[cause]++
	s.mu.Unlock()
}

func (s *Stats) count(i int, op *Op, latency time.Duration, attempts int, err *OpError) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.phases[i]
	p.retries += int64(attempts - 1)
	if err != nil {
		p.failed++
		p.failures[err.Cause]++
		s.ivFailed++
		return
	}
	p.ok++
	s.ivOK++
	recordUs(p.hist, latency)
	recordUs(s.ivHist, latency)
	if op.Class != "" {
		h := p.classHist[op.Class]
		if h == nil {
			h = newHist()
			p.classHist[op.Class] = h
		}
		recordUs(h, latency)
	}
}

func (s *Stats) close() {
	close(s.stop)
	<-s.done
	s.csv.Flush()
	_ = s.csvFile.Close()
	s.att.Flush()
	_ = s.attFile.Close()
	_ = s.hlogFile.Close()
	if s.reqBuf != nil {
		s.reqMu.Lock()
		_ = s.reqBuf.Flush()
		_ = s.reqGz.Close()
		_ = s.reqFile.Close()
		s.reqBuf = nil
		s.reqMu.Unlock()
	}
}

// ---------------------------------------------------------------------------------------------
// Summary

type latencySummary struct {
	Count  int64   `json:"count"`
	MeanMs float64 `json:"mean_ms"`
	P50Ms  float64 `json:"p50_ms"`
	P90Ms  float64 `json:"p90_ms"`
	P99Ms  float64 `json:"p99_ms"`
	P999Ms float64 `json:"p999_ms"`
	MaxMs  float64 `json:"max_ms"`
	// HDR is the full histogram (µs), HdrHistogram V2 compressed and base64 encoded, as in .hlog files.
	// `loadgen report` merges these across instances.
	HDR string `json:"hdr,omitempty"`
}

func summarize(h *hdr.Histogram) latencySummary {
	f := func(us int64) float64 { return float64(us) / 1000 }
	return latencySummary{
		Count: h.TotalCount(), MeanMs: h.Mean() / 1000,
		P50Ms: f(h.ValueAtQuantile(50)), P90Ms: f(h.ValueAtQuantile(90)), P99Ms: f(h.ValueAtQuantile(99)),
		P999Ms: f(h.ValueAtQuantile(99.9)), MaxMs: f(h.Max()),
	}
}

// summarizeHDR is summarize plus the encoded histogram.
func summarizeHDR(h *hdr.Histogram) latencySummary {
	l := summarize(h)
	if b, err := h.EncodeV2(); err == nil {
		l.HDR = string(b)
	}
	return l
}

type phaseSummary struct {
	Name          string                    `json:"name"`
	Kind          string                    `json:"kind"` // warmup, settle or measured
	Measured      bool                      `json:"measured"`
	PlannedS      float64                   `json:"planned_s"` // planned length in seconds (--warmup, --settle, --duration(s))
	OfferedRate   float64                   `json:"offered_rate"`
	Start         time.Time                 `json:"start"`
	End           time.Time                 `json:"end"`
	Scheduled     int64                     `json:"scheduled"`
	Dropped       int64                     `json:"dropped"`
	OK            int64                     `json:"ok"`
	Failed        int64                     `json:"failed"`
	Retries       int64                     `json:"retries"`
	Reattaches    int64                     `json:"reattaches"`
	Throughput    float64                   `json:"throughput"` // successful requests per second of phase time
	Failures      map[string]int64          `json:"failures_by_cause"`
	AttemptErrors map[string]int64          `json:"attempt_errors_by_cause"`
	Latency       latencySummary            `json:"latency"`
	Classes       map[string]latencySummary `json:"latency_by_class,omitempty"`
	SendLag       *latencySummary           `json:"send_lag,omitempty"` // first attempt's start after the scheduled time
	Collection    *collectionSummary        `json:"collection,omitempty"`
}

// collectionSummary: what the collectors found for the requests of one phase (asynchronous runs).
type collectionSummary struct {
	ByStatus    map[string]int64 `json:"by_status"`              // accepted: ok, bad_result, workflow_error, not_completed
	NotAccepted map[string]int64 `json:"not_accepted_by_status"` // submission failed: what the collectors found
	Errors      map[string]int64 `json:"collect_errors"`         // failed collection calls by cause, retried
	Completion  latencySummary   `json:"completion"`             // end − scheduled time, of the requests collected ok
	StartDelay  latencySummary   `json:"start_delay"`            // start − scheduled time
	Execution   latencySummary   `json:"execution"`              // end − start
}

type runSummary struct {
	System     string         `json:"system"`
	Workload   string         `json:"workload"`
	RunID      string         `json:"run_id"`
	Instance   string         `json:"instance"`
	Config     *Config        `json:"config"`
	Phases     []phaseSummary `json:"phases"`
	Unfinished int64          `json:"unfinished"` // still in flight when the drain timed out
}

func (s *Stats) writeSummary(path string, c *Config, unfinished int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := runSummary{System: c.System, Workload: c.Workload, RunID: c.RunID, Instance: c.Instance, Config: c, Unfinished: unfinished}
	for _, p := range s.phases {
		ps := phaseSummary{
			Name: p.Name, Kind: p.kind(), Measured: p.Measured, PlannedS: p.Duration.Seconds(), OfferedRate: p.Rate, Start: p.start, End: p.end,
			Scheduled: p.scheduled, Dropped: p.dropped, OK: p.ok, Failed: p.failed, Retries: p.retries,
			Reattaches: p.reattaches, Failures: p.failures, AttemptErrors: p.attemptErrors, Latency: summarizeHDR(p.hist),
		}
		if p.sendLag.TotalCount() > 0 {
			l := summarizeHDR(p.sendLag)
			ps.SendLag = &l
		}
		if len(p.collectStatus) > 0 || len(p.notAccepted) > 0 || len(p.collectErrors) > 0 {
			ps.Collection = &collectionSummary{ByStatus: p.collectStatus, NotAccepted: p.notAccepted, Errors: p.collectErrors,
				Completion: summarizeHDR(p.completion), StartDelay: summarizeHDR(p.startDelay), Execution: summarizeHDR(p.execution)}
		}
		if secs := p.end.Sub(p.start).Seconds(); secs > 0 {
			ps.Throughput = float64(p.ok) / secs
		}
		if len(p.classHist) > 0 {
			ps.Classes = map[string]latencySummary{}
			for _, k := range slices.Sorted(maps.Keys(p.classHist)) {
				ps.Classes[k] = summarizeHDR(p.classHist[k])
			}
		}
		sum.Phases = append(sum.Phases, ps)
	}
	b, err := json.MarshalIndent(sum, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// printSummary writes a one-line overview per phase to stdout.
func (s *Stats) printSummary() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.phases {
		l := summarize(p.hist)
		fmt.Printf("%-10s rate %8.1f/s  ok %8d  failed %6d  dropped %6d  retries %6d  p50 %8.2f ms  p99 %8.2f ms  max %8.2f ms\n",
			p.Name, p.Rate, p.ok, p.failed, p.dropped, p.retries, l.P50Ms, l.P99Ms, l.MaxMs)
		for _, k := range slices.Sorted(maps.Keys(p.classHist)) {
			cl := summarize(p.classHist[k])
			fmt.Printf("  %-8s ok %8d  p50 %8.2f ms  p99 %8.2f ms\n", k, cl.Count, cl.P50Ms, cl.P99Ms)
		}
		if len(p.failures) > 0 {
			fmt.Printf("  failures: %v\n", p.failures)
		}
		if len(p.attemptErrors) > 0 {
			fmt.Printf("  attempt errors: %v\n", p.attemptErrors)
		}
		if p.reattaches > 0 {
			fmt.Printf("  re-attaches: %d\n", p.reattaches)
		}
	}
}
