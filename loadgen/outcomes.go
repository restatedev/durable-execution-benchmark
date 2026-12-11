package main

import (
	"bufio"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// outcomes classifies every request of an asynchronous run (S3, S4, F1, F2: WORKLOAD.md §3.5) by what
// happened to it in the system, not at the client, from the instances' request logs (requests.csv.gz): the
// submission's result, and what the collectors found, the workflow's start and end times from its result.
// It writes outcomes.json and outcomes.csv to --out.
//
// Completion time runs from the scheduled send time to the workflow's end. Per request, in this order:
//   - not sent because the load generator's in-flight limit was full (not_sent: a client limit, reported apart);
//   - not accepted: the submission still failed at its deadline (60 s after the scheduled time in S3, S4, F1, F2),
//     the first kind of failure: the system doesn't accept work. By cause, and by what the collectors then found,
//     since a submission that timed out may still have reached the system (ok: it ran the request anyway);
//   - completed: accepted and collected with a complete result, at most --window after the scheduled time;
//     completions slower than each --slow threshold are counted as well;
//   - not completed, the second kind: accepted but completed after the window (completed_late), with an
//     incomplete result (bad_result), failed in the system (workflow_error), or never (accepted_not_completed).
//
// Requests belong to the phase they were scheduled in.

type outcomePhase struct {
	Name          string           `json:"name"`
	Kind          string           `json:"kind,omitempty"`
	Measured      bool             `json:"measured"`
	Start         time.Time        `json:"start"` // earliest instance
	End           time.Time        `json:"end"`   // latest instance
	Scheduled     int64            `json:"scheduled"`
	Completed     int64            `json:"completed"`
	Failed        int64            `json:"failed"`        // not_sent + not_accepted + not_completed
	NotAccepted   int64            `json:"not_accepted"`  // failure kind 1: the submission failed
	NotCompleted  int64            `json:"not_completed"` // failure kind 2: accepted, not completed within the window
	FailedBy      map[string]int64 `json:"failed_by_reason"`
	NotAccBy      map[string]int64 `json:"not_accepted_by_cause"`
	NotAccFound   map[string]int64 `json:"not_accepted_collected"` // what the collectors found for those (ok: run anyway)
	CompletedSlow map[string]int64 `json:"completed_slower_than"`  // key: threshold in seconds
	Share         map[string]any   `json:"share"`                  // of scheduled: failed, slower_than_<s>s
	CompletionMs  *quantiles       `json:"completion_ms"`          // end − scheduled, of the completed requests
	StartDelayMs  *quantiles       `json:"start_delay_ms"`         // start − scheduled, of the completed requests
	ExecutionMs   *quantiles       `json:"execution_ms"`           // end − start, of the completed requests
	times         []int64
	delays, execs []int64
}

type quantiles struct {
	P50  int64 `json:"p50"`
	P90  int64 `json:"p90"`
	P99  int64 `json:"p99"`
	P999 int64 `json:"p999"`
	Max  int64 `json:"max"`
}

type outcomeReport struct {
	RunID    string         `json:"run_id"`
	WindowS  float64        `json:"window_s"`
	SlowS    []float64      `json:"slow_s"`
	Phases   []outcomePhase `json:"phases"`
	Measured outcomePhase   `json:"measured"` // all measured phases together
}

type reqRow struct {
	sched      int64
	seq        uint64
	res        string // the submission's result
	start, end int64  // the workflow's, from its result; 0 if not collected
	coll       string // the collection's status; "" if not collected
}

func outcomes(c *Config, args []string) error {
	var dirs []string
	if c.In != "" {
		dirs = strings.Split(c.In, ",")
	}
	dirs = append(dirs, args...)
	if len(dirs) == 0 {
		return errors.New("outcomes needs the instance directories (--in a,b,c or as arguments)")
	}
	slow, err := parseDurations(c.SlowRaw)
	if err != nil {
		return fmt.Errorf("--slow: %w", err)
	}
	var ins []*instanceResult
	for _, d := range dirs {
		r, err := loadInstance(strings.TrimSpace(d))
		if err != nil {
			return err
		}
		ins = append(ins, r)
	}
	rep, perSec, err := computeOutcomes(ins, c.Window, slow)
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
	if err := os.WriteFile(filepath.Join(c.Out, "outcomes.json"), append(b, '\n'), 0o644); err != nil {
		return err
	}
	if err := writeOutcomesCSV(filepath.Join(c.Out, "outcomes.csv"), perSec, slow); err != nil {
		return err
	}
	m := rep.Measured
	fmt.Printf("measured: %d requests, %d completed, %d failed %v (not accepted %d, by cause %v, then found %v; not completed %d); slower than %v: %v\n",
		m.Scheduled, m.Completed, m.Failed, m.FailedBy, m.NotAccepted, m.NotAccBy, m.NotAccFound, m.NotCompleted, c.SlowRaw, m.CompletedSlow)
	return nil
}

func parseDurations(s string) ([]time.Duration, error) {
	var out []time.Duration
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		d, err := time.ParseDuration(p)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("bad duration %q", p)
		}
		out = append(out, d)
	}
	return out, nil
}

// secOutcome is one row of outcomes.csv: the requests scheduled in one second.
type secOutcome struct {
	sec                                                     int64
	phase                                                   string
	scheduled, completed, failed, notAccepted, notCompleted int64
	slow                                                    []int64
	times                                                   []int64
}

func computeOutcomes(ins []*instanceResult, window time.Duration, slow []time.Duration) (*outcomeReport, []*secOutcome, error) {
	rep := &outcomeReport{WindowS: window.Seconds()}
	for _, d := range slow {
		rep.SlowS = append(rep.SlowS, d.Seconds())
	}
	for _, in := range ins {
		if rep.RunID == "" {
			rep.RunID = in.sum.RunID
		} else if in.sum.RunID != rep.RunID {
			return nil, nil, fmt.Errorf("%s: run ID %q, others %q", in.dir, in.sum.RunID, rep.RunID)
		}
	}

	// Phases by name, in order; requests belong to a phase by sequence number (the phases' scheduled counts).
	var names []string
	byName := map[string]*outcomePhase{}
	for _, in := range ins {
		for _, p := range in.sum.Phases {
			op := byName[p.Name]
			if op == nil {
				op = &outcomePhase{Name: p.Name, Kind: p.Kind, Measured: p.Measured, Start: p.Start, End: p.End,
					FailedBy: map[string]int64{}, NotAccBy: map[string]int64{}, NotAccFound: map[string]int64{}, CompletedSlow: map[string]int64{}}
				byName[p.Name] = op
				names = append(names, p.Name)
			}
			if p.Start.Before(op.Start) {
				op.Start = p.Start
			}
			if p.End.After(op.End) {
				op.End = p.End
			}
		}
	}
	secs := map[int64]*secOutcome{}
	win := window.Milliseconds()

	for _, in := range ins {
		rows, err := readRequestRows(in)
		if err != nil {
			return nil, nil, err
		}
		bounds := make([]int64, len(in.sum.Phases)) // last seq of each phase
		var cum int64
		for k, p := range in.sum.Phases {
			cum += p.Scheduled
			bounds[k] = cum
		}
		for _, r := range rows {
			if r.seq == 0 || int64(r.seq) > cum {
				return nil, nil, fmt.Errorf("%s: request seq %d outside 1..%d", in.dir, r.seq, cum)
			}
			k, _ := slices.BinarySearch(bounds, int64(r.seq))
			ph := byName[in.sum.Phases[k].Name]
			sec := r.sched / 1000
			so := secs[sec]
			if so == nil {
				so = &secOutcome{sec: sec, phase: ph.Name, slow: make([]int64, len(slow))}
				secs[sec] = so
			}
			ph.Scheduled++
			so.scheduled++
			reason := ""
			switch {
			case r.res == "dropped":
				reason = "not_sent"
			case r.res != "ok":
				reason = "not_accepted"
				ph.NotAccepted++
				so.notAccepted++
				ph.NotAccBy[r.res]++
				found := r.coll
				if found == "" {
					found = "not_collected"
				}
				ph.NotAccFound[found]++
			case r.coll == "ok" && r.end-r.sched > win:
				reason = "completed_late"
			case r.coll == "ok":
				ct := max(r.end-r.sched, 0)
				ph.Completed++
				so.completed++
				ph.times = append(ph.times, ct)
				so.times = append(so.times, ct)
				if r.start > 0 {
					ph.delays = append(ph.delays, max(r.start-r.sched, 0))
					ph.execs = append(ph.execs, max(r.end-r.start, 0))
				}
				for j, s := range slow {
					if ct > s.Milliseconds() {
						ph.CompletedSlow[strconv.FormatFloat(s.Seconds(), 'f', -1, 64)]++
						so.slow[j]++
					}
				}
			case r.coll == "bad_result" || r.coll == "workflow_error":
				reason = r.coll
			default:
				reason = "accepted_not_completed"
			}
			if reason != "" {
				ph.Failed++
				ph.FailedBy[reason]++
				so.failed++
				if reason != "not_sent" && reason != "not_accepted" {
					ph.NotCompleted++
					so.notCompleted++
				}
			}
		}
	}

	all := outcomePhase{Name: "measured", Measured: true, FailedBy: map[string]int64{}, NotAccBy: map[string]int64{},
		NotAccFound: map[string]int64{}, CompletedSlow: map[string]int64{}}
	for _, n := range names {
		p := byName[n]
		if p.Measured {
			if all.Start.IsZero() || p.Start.Before(all.Start) {
				all.Start = p.Start
			}
			if p.End.After(all.End) {
				all.End = p.End
			}
			all.Scheduled += p.Scheduled
			all.Completed += p.Completed
			all.Failed += p.Failed
			all.NotAccepted += p.NotAccepted
			all.NotCompleted += p.NotCompleted
			addCounts(all.FailedBy, p.FailedBy)
			addCounts(all.NotAccBy, p.NotAccBy)
			addCounts(all.NotAccFound, p.NotAccFound)
			addCounts(all.CompletedSlow, p.CompletedSlow)
			all.times = append(all.times, p.times...)
			all.delays = append(all.delays, p.delays...)
			all.execs = append(all.execs, p.execs...)
		}
		finishPhase(p, slow)
		rep.Phases = append(rep.Phases, *p)
	}
	finishPhase(&all, slow)
	rep.Measured = all

	var perSec []*secOutcome
	for _, so := range secs {
		perSec = append(perSec, so)
	}
	slices.SortFunc(perSec, func(a, b *secOutcome) int { return int(a.sec - b.sec) })
	return rep, perSec, nil
}

func finishPhase(p *outcomePhase, slow []time.Duration) {
	p.Share = map[string]any{}
	if p.Scheduled > 0 {
		p.Share["failed"] = float64(p.Failed) / float64(p.Scheduled)
		p.Share["not_accepted"] = float64(p.NotAccepted) / float64(p.Scheduled)
		p.Share["not_completed"] = float64(p.NotCompleted) / float64(p.Scheduled)
		for _, s := range slow {
			k := strconv.FormatFloat(s.Seconds(), 'f', -1, 64)
			p.Share["slower_than_"+k+"s"] = float64(p.CompletedSlow[k]) / float64(p.Scheduled)
		}
	}
	p.CompletionMs = quantilesOf(p.times)
	p.StartDelayMs = quantilesOf(p.delays)
	p.ExecutionMs = quantilesOf(p.execs)
	p.times, p.delays, p.execs = nil, nil, nil
}

func quantilesOf(ts []int64) *quantiles {
	if len(ts) == 0 {
		return nil
	}
	slices.Sort(ts)
	at := func(q float64) int64 {
		i := int(q*float64(len(ts))+0.999999) - 1
		return ts[min(max(i, 0), len(ts)-1)]
	}
	return &quantiles{P50: at(0.5), P90: at(0.9), P99: at(0.99), P999: at(0.999), Max: ts[len(ts)-1]}
}

// readRequestRows reads one instance's requests.csv.gz.
func readRequestRows(in *instanceResult) ([]reqRow, error) {
	path := filepath.Join(in.dir, "requests.csv.gz")
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	cr := csv.NewReader(bufio.NewReaderSize(zr, 1<<20))
	cr.ReuseRecord = true
	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	col := map[string]int{}
	for i, h := range header {
		col[h] = i
	}
	idx := func(name string) int {
		if i, ok := col[name]; ok {
			return i
		}
		return -1
	}
	si, ri, qi, bi, ei, ci := idx("scheduled_unix_ms"), idx("result"), idx("seq"), idx("start_unix_ms"), idx("end_unix_ms"), idx("collected")
	if si < 0 || ri < 0 || qi < 0 || bi < 0 || ei < 0 || ci < 0 {
		return nil, fmt.Errorf("%s: header %v lacks a column of an asynchronous run with collectors", path, header)
	}
	interned := map[string]string{}
	intern := func(v string) string {
		s, ok := interned[v]
		if !ok {
			s = strings.Clone(v)
			interned[s] = s
		}
		return s
	}
	num := func(v string) int64 {
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	}
	var rows []reqRow
	for {
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				fmt.Fprintf(os.Stderr, "warning: %s ends early: %v\n", path, err)
				break
			}
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		sched, err := strconv.ParseInt(rec[si], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%s: bad scheduled time %q", path, rec[si])
		}
		row := reqRow{sched: sched, res: intern(rec[ri]), start: num(rec[bi]), end: num(rec[ei]), coll: intern(rec[ci])}
		if row.seq, err = strconv.ParseUint(rec[qi], 10, 64); err != nil {
			return nil, fmt.Errorf("%s: bad seq %q", path, rec[qi])
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func writeOutcomesCSV(path string, perSec []*secOutcome, slow []time.Duration) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	header := []string{"unix_s", "phase", "scheduled", "completed", "failed", "not_accepted", "not_completed"}
	for _, s := range slow {
		header = append(header, "slower_than_"+strconv.FormatFloat(s.Seconds(), 'f', -1, 64)+"s")
	}
	header = append(header, "p50_ms", "p99_ms", "max_ms")
	_ = w.Write(header)
	for _, so := range perSec {
		row := []string{strconv.FormatInt(so.sec, 10), so.phase, strconv.FormatInt(so.scheduled, 10),
			strconv.FormatInt(so.completed, 10), strconv.FormatInt(so.failed, 10),
			strconv.FormatInt(so.notAccepted, 10), strconv.FormatInt(so.notCompleted, 10)}
		for _, n := range so.slow {
			row = append(row, strconv.FormatInt(n, 10))
		}
		if q := quantilesOf(so.times); q != nil {
			row = append(row, strconv.FormatInt(q.P50, 10), strconv.FormatInt(q.P99, 10), strconv.FormatInt(q.Max, 10))
		} else {
			row = append(row, "", "", "")
		}
		_ = w.Write(row)
	}
	w.Flush()
	return errors.Join(w.Error(), f.Close())
}
