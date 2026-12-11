package main

import (
	"bufio"
	"cmp"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// report merges the results of all load-generator instances of one run (one directory per instance,
// each with summary.json, latency.hlog and intervals.csv) into report.json and intervals.csv. It also
// merges attempts.csv (failed attempts and re-attaches per second and cause, summed over the
// instances) and, where the instances wrote one, requests.csv.gz (all rows, with an instance column).
//
// Per phase, latencies are merged exactly from the histograms that summary.json embeds. Summaries
// written before those were embedded fall back to the one-second histograms of latency.hlog. That
// result is approximate: the log attributes a request to the second it finished in rather than to
// the phase it was scheduled in, and it has no per-class (A1 hot/uniform) histograms.

const (
	sourceExact = "exact"
	sourceHlog  = "hlog-approximate"
)

type reportPhase struct {
	Name          string                    `json:"name"`
	Kind          string                    `json:"kind,omitempty"` // warmup, settle or measured
	Measured      bool                      `json:"measured"`
	PlannedS      float64                   `json:"planned_s,omitempty"`
	OfferedRate   float64                   `json:"offered_rate"` // sum over the instances
	Start         time.Time                 `json:"start"`        // earliest instance
	End           time.Time                 `json:"end"`          // latest instance
	Scheduled     int64                     `json:"scheduled"`
	Dropped       int64                     `json:"dropped"`
	OK            int64                     `json:"ok"`
	Failed        int64                     `json:"failed"`
	Retries       int64                     `json:"retries"`
	Reattaches    int64                     `json:"reattaches"`
	Throughput    float64                   `json:"throughput"` // sum of the instances' throughputs
	Failures      map[string]int64          `json:"failures_by_cause"`
	AttemptErrors map[string]int64          `json:"attempt_errors_by_cause"`
	LatencySource string                    `json:"latency_source"`
	Latency       latencySummary            `json:"latency"`
	Classes       map[string]latencySummary `json:"latency_by_class,omitempty"`
	InstanceP99Ms map[string]float64        `json:"instance_p99_ms"`
	// SendLag: how late the first attempts started, over all instances. Near zero unless a load
	// generator was short of CPU; then its latencies include its own delay.
	SendLag *latencySummary `json:"send_lag,omitempty"`
	// Collection (asynchronous runs): what the collectors found, merged over the instances.
	Collection *collectionSummary `json:"collection,omitempty"`
}

type runReport struct {
	System     string        `json:"system"`
	Workload   string        `json:"workload"`
	RunID      string        `json:"run_id"`
	Instances  []string      `json:"instances"`
	Unfinished int64         `json:"unfinished"`
	Phases     []reportPhase `json:"phases"`
	Notes      []string      `json:"notes,omitempty"`
}

type instanceResult struct {
	dir       string
	sum       runSummary
	intervals []hlogInterval // nil if latency.hlog is missing
	rows      [][]string     // intervals.csv without its header; nil if missing
	attempts  [][]string     // attempts.csv without its header; nil if missing
}

func report(c *Config, args []string) error {
	var dirs []string
	if c.In != "" {
		dirs = strings.Split(c.In, ",")
	}
	dirs = append(dirs, args...)
	if len(dirs) == 0 {
		return errors.New("report needs the instance directories: --in a,b,c or as arguments")
	}
	var ins []*instanceResult
	for _, d := range dirs {
		r, err := loadInstance(strings.TrimSpace(d))
		if err != nil {
			return err
		}
		ins = append(ins, r)
	}
	rep, err := mergeReport(ins)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(c.Out, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(c.Out, "report.json"), append(b, '\n'), 0o644); err != nil {
		return err
	}
	if err := writeMergedIntervals(filepath.Join(c.Out, "intervals.csv"), ins); err != nil {
		return err
	}
	if err := writeMergedAttempts(filepath.Join(c.Out, "attempts.csv"), ins); err != nil {
		return err
	}
	if err := writeMergedRequests(filepath.Join(c.Out, "requests.csv.gz"), ins); err != nil {
		return err
	}
	printReport(rep)
	return nil
}

func loadInstance(dir string) (*instanceResult, error) {
	r := &instanceResult{dir: dir}
	b, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &r.sum); err != nil {
		return nil, fmt.Errorf("%s/summary.json: %w", dir, err)
	}
	if r.intervals, err = readHlog(filepath.Join(dir, "latency.hlog")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if r.rows, err = readIntervalsCSV(filepath.Join(dir, "intervals.csv")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if r.attempts, err = readIntervalsCSV(filepath.Join(dir, "attempts.csv")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return r, nil
}

func mergeReport(ins []*instanceResult) (*runReport, error) {
	first := ins[0].sum
	rep := &runReport{System: first.System, Workload: first.Workload, RunID: first.RunID}
	seen := map[string]bool{}
	for _, in := range ins {
		s := in.sum
		if s.System != first.System || s.Workload != first.Workload || s.RunID != first.RunID {
			return nil, fmt.Errorf("%s belongs to %s/%s/%s, %s to %s/%s/%s", in.dir, s.System, s.Workload, s.RunID,
				ins[0].dir, first.System, first.Workload, first.RunID)
		}
		if !slices.EqualFunc(s.Phases, first.Phases, func(a, b phaseSummary) bool { return a.Name == b.Name }) {
			return nil, fmt.Errorf("%s has different phases than %s", in.dir, ins[0].dir)
		}
		if seen[s.Instance] {
			return nil, fmt.Errorf("instance %s appears twice", s.Instance)
		}
		seen[s.Instance] = true
		rep.Instances = append(rep.Instances, s.Instance)
		rep.Unfinished += s.Unfinished
	}

	for pi, fp := range first.Phases {
		rp := reportPhase{
			Name: fp.Name, Kind: fp.Kind, Measured: fp.Measured, PlannedS: fp.PlannedS, Start: fp.Start, End: fp.End,
			Failures: map[string]int64{}, AttemptErrors: map[string]int64{}, InstanceP99Ms: map[string]float64{},
			LatencySource: sourceExact,
		}
		for _, in := range ins {
			p := in.sum.Phases[pi]
			rp.OfferedRate += p.OfferedRate
			if p.Start.Before(rp.Start) {
				rp.Start = p.Start
			}
			if p.End.After(rp.End) {
				rp.End = p.End
			}
			rp.Scheduled += p.Scheduled
			rp.Dropped += p.Dropped
			rp.OK += p.OK
			rp.Failed += p.Failed
			rp.Retries += p.Retries
			rp.Reattaches += p.Reattaches
			rp.Throughput += p.Throughput
			addCounts(rp.Failures, p.Failures)
			addCounts(rp.AttemptErrors, p.AttemptErrors)
			rp.InstanceP99Ms[in.sum.Instance] = p.Latency.P99Ms
			if p.Latency.HDR == "" && p.Latency.Count > 0 {
				rp.LatencySource = sourceHlog
			}
		}

		if rp.LatencySource == sourceExact {
			merged := newHist()
			classes := map[string]*hdr.Histogram{}
			for _, in := range ins {
				p := in.sum.Phases[pi]
				if err := mergeEncoded(merged, p.Latency.HDR); err != nil {
					return nil, fmt.Errorf("%s, phase %s: %w", in.dir, p.Name, err)
				}
				for k, l := range p.Classes {
					if classes[k] == nil {
						classes[k] = newHist()
					}
					if err := mergeEncoded(classes[k], l.HDR); err != nil {
						return nil, fmt.Errorf("%s, phase %s, class %s: %w", in.dir, p.Name, k, err)
					}
				}
			}
			rp.Latency = summarizeHDR(merged)
			lag, lagged := newHist(), false
			for _, in := range ins {
				if l := in.sum.Phases[pi].SendLag; l != nil {
					if err := mergeEncoded(lag, l.HDR); err != nil {
						return nil, fmt.Errorf("%s, phase %s, send lag: %w", in.dir, in.sum.Phases[pi].Name, err)
					}
					lagged = true
				}
			}
			if lagged {
				l := summarizeHDR(lag)
				rp.SendLag = &l
			}
			coll, err := mergeCollection(ins, pi)
			if err != nil {
				return nil, err
			}
			rp.Collection = coll
			if len(classes) > 0 {
				rp.Classes = map[string]latencySummary{}
				for k, h := range classes {
					rp.Classes[k] = summarizeHDR(h)
				}
			}
		} else {
			merged := newHist()
			for _, in := range ins {
				if in.intervals == nil {
					return nil, fmt.Errorf("%s: summary.json has no histograms and latency.hlog is missing", in.dir)
				}
				for _, iv := range in.intervals {
					if phaseOf(in.sum.Phases, iv) == pi {
						merged.Merge(iv.h)
					}
				}
			}
			rp.Latency = summarizeHDR(merged)
		}
		rep.Phases = append(rep.Phases, rp)
	}

	if slices.ContainsFunc(rep.Phases, func(p reportPhase) bool { return p.LatencySource == sourceHlog }) {
		rep.Notes = append(rep.Notes,
			"latency_source hlog-approximate: these summaries carry no histograms (written by a loadgen before `report` existed). "+
				"Latencies are merged from latency.hlog, which assigns each one-second interval to the phase its midpoint falls in, "+
				"so requests in flight at a phase boundary count toward the phase they finished in. "+
				"latency.count can therefore differ from ok, and no per-class latencies are available; "+
				"instance_p99_ms holds each instance's exact p99.")
	}
	return rep, nil
}

func addCounts(dst, src map[string]int64) {
	for k, v := range src {
		dst[k] += v
	}
}

func mergeEncoded(dst *hdr.Histogram, encoded string) error {
	if encoded == "" {
		return nil // no successful requests in this phase
	}
	h, err := hdr.Decode([]byte(encoded))
	if err != nil {
		return err
	}
	if dropped := dst.Merge(h); dropped > 0 {
		return fmt.Errorf("%d values out of range", dropped)
	}
	return nil
}

// phaseOf assigns a one-second interval to the phase in which its midpoint falls, using the instance's
// own phase start times. Intervals after the last phase started (the drain included) belong to it.
func phaseOf(phases []phaseSummary, iv hlogInterval) int {
	mid := time.UnixMilli((iv.startMs + iv.endMs) / 2)
	idx := -1
	for i, p := range phases {
		if !p.Start.IsZero() && !mid.Before(p.Start) {
			idx = i
		}
	}
	return idx
}

// ---------------------------------------------------------------------------------------------
// latency.hlog

type hlogInterval struct {
	tag            string
	startMs, endMs int64
	h              *hdr.Histogram
}

var (
	reHlogBaseTime  = regexp.MustCompile(`^#\[BaseTime: ([\d.]+)`)
	reHlogStartTime = regexp.MustCompile(`^#\[StartTime: ([\d.]+)`)
)

// readHlog reads an HdrHistogram interval log and returns its intervals with absolute times. Logs
// from loadgen versions before `report` state a BaseTime but carry absolute timestamps; timestamps
// that are already absolute (after 2001) are therefore taken as they are.
func readHlog(path string) ([]hlogInterval, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 64*1024*1024)
	var base, start float64
	var haveBase bool
	out := []hlogInterval{}
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		if line == "" || line[0] == '"' {
			continue
		}
		if line[0] == '#' {
			if m := reHlogBaseTime.FindStringSubmatch(line); m != nil {
				base, _ = strconv.ParseFloat(m[1], 64)
				haveBase = true
			} else if m := reHlogStartTime.FindStringSubmatch(line); m != nil {
				start, _ = strconv.ParseFloat(m[1], 64)
			}
			continue
		}
		tag := ""
		if strings.HasPrefix(line, "Tag=") {
			i := strings.IndexByte(line, ',')
			if i < 0 {
				return nil, fmt.Errorf("%s:%d: malformed tag", path, n)
			}
			tag, line = line[4:i], line[i+1:]
		}
		parts := strings.SplitN(line, ",", 4)
		if len(parts) != 4 {
			return nil, fmt.Errorf("%s:%d: expected 4 fields", path, n)
		}
		ts, err1 := strconv.ParseFloat(parts[0], 64)
		length, err2 := strconv.ParseFloat(parts[1], 64)
		if err := errors.Join(err1, err2); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n, err)
		}
		if ts < 1e9 { // relative to the base time (or, without one, to the start time)
			if haveBase {
				ts += base
			} else {
				ts += start
			}
		}
		h, err := hdr.Decode([]byte(parts[3]))
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n, err)
		}
		out = append(out, hlogInterval{
			tag: tag, startMs: int64(math.Round(ts * 1000)), endMs: int64(math.Round((ts + length) * 1000)), h: h,
		})
	}
	return out, sc.Err()
}

// ---------------------------------------------------------------------------------------------
// Merged per-second intervals

func readIntervalsCSV(path string) ([][]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	if _, err := r.Read(); err != nil { // header
		if err == io.EOF {
			return [][]string{}, nil
		}
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	rows, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return rows, nil
}

type secondBucket struct {
	phases              map[string]int
	ok, failed, dropped int64
	hist                *hdr.Histogram
	lagMaxMs            string // the instances' largest send_lag_max_ms; "" if no instance wrote the column
	lagMax              float64
}

// writeMergedIntervals merges the instances' one-second intervals by the wall-clock second in which
// each interval ended: counts from intervals.csv, latencies from latency.hlog. The phase column is
// the phase most instances were in.
func writeMergedIntervals(path string, ins []*instanceResult) error {
	buckets := map[int64]*secondBucket{}
	order := map[string]int{} // phase name → first appearance, to break ties
	get := func(sec int64) *secondBucket {
		b := buckets[sec]
		if b == nil {
			b = &secondBucket{phases: map[string]int{}, hist: newHist()}
			buckets[sec] = b
		}
		return b
	}
	for _, in := range ins {
		for _, row := range in.rows {
			if len(row) < 5 {
				continue
			}
			ms, err := strconv.ParseInt(row[0], 10, 64)
			if err != nil {
				return fmt.Errorf("%s/intervals.csv: %w", in.dir, err)
			}
			b := get(ms / 1000)
			if row[1] != "" {
				b.phases[row[1]]++
				if _, ok := order[row[1]]; !ok {
					order[row[1]] = len(order)
				}
			}
			ok, _ := strconv.ParseInt(row[2], 10, 64)
			failed, _ := strconv.ParseInt(row[3], 10, 64)
			dropped, _ := strconv.ParseInt(row[4], 10, 64)
			b.ok += ok
			b.failed += failed
			b.dropped += dropped
			if len(row) > 8 && row[8] != "" {
				if v, err := strconv.ParseFloat(row[8], 64); err == nil && (b.lagMaxMs == "" || v > b.lagMax) {
					b.lagMax, b.lagMaxMs = v, row[8]
				}
			}
		}
		for _, iv := range in.intervals {
			get(iv.endMs / 1000).hist.Merge(iv.h)
		}
	}

	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{"unix_s", "phase", "ok", "failed", "dropped", "p50_ms", "p99_ms", "max_ms", "send_lag_max_ms"})
	for _, sec := range slices.Sorted(maps.Keys(buckets)) {
		b := buckets[sec]
		phase := ""
		for _, name := range slices.Collect(maps.Keys(b.phases)) {
			if phase == "" || b.phases[name] > b.phases[phase] || (b.phases[name] == b.phases[phase] && order[name] < order[phase]) {
				phase = name
			}
		}
		_ = w.Write([]string{
			strconv.FormatInt(sec, 10), phase,
			strconv.FormatInt(b.ok, 10), strconv.FormatInt(b.failed, 10), strconv.FormatInt(b.dropped, 10),
			ms(b.hist.ValueAtQuantile(50)), ms(b.hist.ValueAtQuantile(99)), ms(b.hist.Max()), b.lagMaxMs,
		})
	}
	w.Flush()
	return errors.Join(w.Error(), f.Close())
}

// writeMergedAttempts sums the instances' attempts.csv rows by the wall-clock second they were written
// in and by cause (a failure cause, or "reattach"). The phase column is the phase most rows of that
// second and cause were in. Nothing is written if no instance has the file.
func writeMergedAttempts(path string, ins []*instanceResult) error {
	type key struct {
		sec   int64
		cause string
	}
	counts := map[key]int64{}
	phases := map[key]map[string]int{}
	found := false
	for _, in := range ins {
		if in.attempts == nil {
			continue
		}
		found = true
		for _, row := range in.attempts {
			if len(row) < 4 {
				continue
			}
			ms, err := strconv.ParseInt(row[0], 10, 64)
			if err != nil {
				return fmt.Errorf("%s/attempts.csv: %w", in.dir, err)
			}
			n, err := strconv.ParseInt(row[3], 10, 64)
			if err != nil {
				return fmt.Errorf("%s/attempts.csv: %w", in.dir, err)
			}
			k := key{ms / 1000, row[2]}
			counts[k] += n
			if phases[k] == nil {
				phases[k] = map[string]int{}
			}
			phases[k][row[1]]++
		}
	}
	if !found {
		return nil
	}
	keys := slices.SortedFunc(maps.Keys(counts), func(a, b key) int {
		return cmp.Or(cmp.Compare(a.sec, b.sec), strings.Compare(a.cause, b.cause))
	})
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{"unix_s", "phase", "cause", "count"})
	for _, k := range keys {
		phase := ""
		for _, name := range slices.Sorted(maps.Keys(phases[k])) {
			if phase == "" || phases[k][name] > phases[k][phase] {
				phase = name
			}
		}
		_ = w.Write([]string{strconv.FormatInt(k.sec, 10), phase, k.cause, strconv.FormatInt(counts[k], 10)})
	}
	w.Flush()
	return errors.Join(w.Error(), f.Close())
}

// writeMergedRequests concatenates the instances' request logs (requests.csv.gz, --request-log) into
// one, with the instance name as first column. Rows stay in each instance's completion order; it
// streams, so a 2 h log doesn't have to fit in memory. Nothing is written if no instance has one.
func writeMergedRequests(path string, ins []*instanceResult) error {
	var srcs []*instanceResult
	for _, in := range ins {
		if _, err := os.Stat(filepath.Join(in.dir, "requests.csv.gz")); err == nil {
			srcs = append(srcs, in)
		}
	}
	if len(srcs) == 0 {
		return nil
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	zw := gzip.NewWriter(f)
	bw := bufio.NewWriterSize(zw, 1<<20)
	header := ""
	for _, in := range srcs {
		if err := appendRequestLog(bw, in, &header); err != nil {
			_ = f.Close()
			return err
		}
	}
	return errors.Join(bw.Flush(), zw.Close(), f.Close())
}

func appendRequestLog(w *bufio.Writer, in *instanceResult, header *string) error {
	path := filepath.Join(in.dir, "requests.csv.gz")
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	if !sc.Scan() {
		return sc.Err() // empty log
	}
	if *header == "" {
		*header = sc.Text()
		if _, err := w.WriteString("instance," + *header + "\n"); err != nil {
			return err
		}
	} else if sc.Text() != *header {
		return fmt.Errorf("%s: header %q differs from %q", path, sc.Text(), *header)
	}
	prefix := in.sum.Instance + ","
	for sc.Scan() {
		if _, err := w.WriteString(prefix); err != nil {
			return err
		}
		if _, err := w.Write(sc.Bytes()); err != nil {
			return err
		}
		if err := w.WriteByte('\n'); err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		// a log cut off mid-stream (an instance killed before closing it) still contributes its rows
		if errors.Is(err, io.ErrUnexpectedEOF) {
			fmt.Fprintf(os.Stderr, "warning: %s ends early: %v\n", path, err)
			return nil
		}
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func printReport(r *runReport) {
	fmt.Printf("%s %s %s, instances %s\n", r.System, r.Workload, r.RunID, strings.Join(r.Instances, ","))
	for _, p := range r.Phases {
		l := p.Latency
		fmt.Printf("%-10s rate %8.1f/s  ok %8d  failed %6d  dropped %6d  p50 %8.2f ms  p99 %8.2f ms  p99.9 %8.2f ms  max %8.2f ms  (%s)\n",
			p.Name, p.OfferedRate, p.OK, p.Failed, p.Dropped, l.P50Ms, l.P99Ms, l.P999Ms, l.MaxMs, p.LatencySource)
		for _, k := range slices.Sorted(maps.Keys(p.Classes)) {
			cl := p.Classes[k]
			fmt.Printf("  %-8s ok %8d  p50 %8.2f ms  p99 %8.2f ms\n", k, cl.Count, cl.P50Ms, cl.P99Ms)
		}
	}
	if r.Unfinished > 0 {
		fmt.Printf("%d requests were still in flight when the drain timed out\n", r.Unfinished)
	}
	for _, n := range r.Notes {
		fmt.Println("note:", n)
	}
}

// mergeCollection merges the instances' collection summaries of phase pi; nil if none has one.
func mergeCollection(ins []*instanceResult, pi int) (*collectionSummary, error) {
	var out *collectionSummary
	hists := map[string]*hdr.Histogram{}
	for _, in := range ins {
		c := in.sum.Phases[pi].Collection
		if c == nil {
			continue
		}
		if out == nil {
			out = &collectionSummary{ByStatus: map[string]int64{}, NotAccepted: map[string]int64{}, Errors: map[string]int64{}}
		}
		addCounts(out.ByStatus, c.ByStatus)
		addCounts(out.NotAccepted, c.NotAccepted)
		addCounts(out.Errors, c.Errors)
		for name, l := range map[string]latencySummary{"completion": c.Completion, "start_delay": c.StartDelay, "execution": c.Execution} {
			if hists[name] == nil {
				hists[name] = newHist()
			}
			if err := mergeEncoded(hists[name], l.HDR); err != nil {
				return nil, fmt.Errorf("%s, phase %s, %s: %w", in.dir, in.sum.Phases[pi].Name, name, err)
			}
		}
	}
	if out != nil {
		out.Completion, out.StartDelay, out.Execution = summarizeHDR(hists["completion"]), summarizeHDR(hists["start_delay"]), summarizeHDR(hists["execution"])
	}
	return out, nil
}
