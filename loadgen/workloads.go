package main

import (
	"encoding/csv"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"
)

func newSource(c *Config, runStart time.Time) (opSource, error) {
	switch c.Workload {
	case W1a, W2a:
		return simpleSource{n: 3}, nil
	case W1b, W2b:
		return simpleSource{n: 10}, nil
	case W3a, W3b, W4:
		return simpleSource{}, nil
	case A1:
		return newA1Source(c), nil
	}
	return nil, fmt.Errorf("unknown workload %q", c.Workload)
}

// phasesFor builds the schedule: a warmup at the first rate, then one measured phase per rate, each
// --duration long or as long as its --durations value. With --settle, every measured phase after the
// first is preceded by an unmeasured settle phase at its rate.
func phasesFor(c *Config) []phase {
	rates := c.Rates
	durations := c.Durations
	if len(durations) != len(rates) {
		durations = make([]time.Duration, len(rates))
		for i := range durations {
			durations[i] = c.Duration
		}
	}
	var ps []phase
	if c.Warmup > 0 {
		ps = append(ps, phase{Name: "warmup", Kind: kindWarmup, Rate: rates[0], Duration: c.Warmup})
	}
	for i, r := range rates {
		name := "measure"
		if len(rates) > 1 {
			name = fmt.Sprintf("step%d", i+1)
		}
		if i > 0 && c.Settle > 0 {
			ps = append(ps, phase{Name: fmt.Sprintf("settle%d", i+1), Kind: kindSettle, Rate: r, Duration: c.Settle})
		}
		ps = append(ps, phase{Name: name, Kind: kindMeasured, Rate: r, Duration: durations[i], Measured: true})
	}
	return ps
}

// simpleSource: W1a/W1b/W2a/W2b (n steps) and W3a/b/c (no input).
type simpleSource struct{ n int }

func (s simpleSource) next(id string, _ time.Time) *Op { return &Op{ID: id, N: s.n} }
func (s simpleSource) done(*Op, *OpError)              {}

// ---------------------------------------------------------------------------------------------
// A1: 1M entities with 10 counters; 20% of requests on a fixed hot set of 100 entities.

func entityID(n int) string { return "e-" + strconv.Itoa(n) }

type a1Source struct {
	cfg      *Config
	rng      *rand.Rand
	hot      []int
	mu       sync.Mutex
	acked    map[string]*[10]int64 // acknowledged deltas
	unknown  map[string]*[10]int64 // deltas of failed requests: they may or may not have applied
	nAcked   int64
	nUnknown int64
}

// hotSet picks the hot entities. It depends only on the seed, so every instance uses the same set.
func hotSet(c *Config) []int {
	rng := rand.New(rand.NewPCG(uint64(c.Seed), 0x40d))
	seen := map[int]bool{}
	var hot []int
	for len(hot) < min(c.HotKeys, c.Entities) {
		n := rng.IntN(c.Entities)
		if !seen[n] {
			seen[n] = true
			hot = append(hot, n)
		}
	}
	return hot
}

func newA1Source(c *Config) *a1Source {
	return &a1Source{
		cfg: c, hot: hotSet(c),
		rng:   rand.New(rand.NewPCG(uint64(c.Seed), hashString(c.Instance))),
		acked: map[string]*[10]int64{}, unknown: map[string]*[10]int64{},
	}
}

func (s *a1Source) next(id string, _ time.Time) *Op {
	op := &Op{ID: id, Idx: s.rng.IntN(10), Delta: 1 + s.rng.Int64N(9)}
	if len(s.hot) > 0 && s.rng.Float64() < s.cfg.HotShare {
		op.Entity, op.Class = entityID(s.hot[s.rng.IntN(len(s.hot))]), "hot"
	} else {
		op.Entity, op.Class = entityID(s.rng.IntN(s.cfg.Entities)), "uniform"
	}
	return op
}

func (s *a1Source) done(op *Op, err *OpError) {
	if err != nil && err.Cause == "dropped" {
		return // never sent
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.acked
	if err != nil {
		m = s.unknown
		s.nUnknown++
	} else {
		s.nAcked++
	}
	v := m[op.Entity]
	if v == nil {
		v = &[10]int64{}
		m[op.Entity] = v
	}
	v[op.Idx] += op.Delta
}

// writeAcks writes entity,idx,acked,unknown for every counter this instance touched.
func (s *a1Source) writeAcks(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{"entity", "idx", "acked", "unknown"})
	keys := slices.Sorted(maps.Keys(s.acked))
	for k := range s.unknown {
		if s.acked[k] == nil {
			keys = append(keys, k)
		}
	}
	for _, e := range keys {
		for i := 0; i < 10; i++ {
			var a, u int64
			if v := s.acked[e]; v != nil {
				a = v[i]
			}
			if v := s.unknown[e]; v != nil {
				u = v[i]
			}
			if a != 0 || u != 0 {
				_ = w.Write([]string{e, strconv.Itoa(i), strconv.FormatInt(a, 10), strconv.FormatInt(u, 10)})
			}
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	return f.Close()
}
