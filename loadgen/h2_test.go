package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newH2CServer serves h over HTTP/1.1 and HTTP/2 without TLS (prior knowledge), as Restate's ingress does.
func newH2CServer(t *testing.T, h http.Handler, connState func(net.Conn, http.ConnState)) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &p
	srv.Config.ConnState = connState
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

// deadlineTarget hangs on the first `hang` calls until the attempt's context ends and records how long
// each attempt was given; later calls succeed.
type deadlineTarget struct {
	hang  int
	mu    sync.Mutex
	given []time.Duration
}

func (d *deadlineTarget) Do(ctx context.Context, _ string, _ *Op) error {
	dl, _ := ctx.Deadline()
	d.mu.Lock()
	d.given = append(d.given, time.Until(dl))
	n := len(d.given)
	d.mu.Unlock()
	if n <= d.hang {
		<-ctx.Done()
		return retryable("timeout", ctx.Err())
	}
	return nil
}

func (d *deadlineTarget) Close() {}

func TestReattachBackoffDoubles(t *testing.T) {
	cfg := &Config{AttemptTimeout: time.Minute, RequestDeadline: 10 * time.Second, MaxBackoff: time.Second,
		ReattachAfter: 40 * time.Millisecond, ReattachMax: 120 * time.Millisecond}
	tg := &deadlineTarget{hang: 4}
	d := newTestDriver(t, cfg, tg)
	attempts, reattaches, err := d.execute(0, &Op{Scheduled: time.Now()})
	if err != nil || attempts != 1 || reattaches != 4 {
		t.Fatalf("got attempts %d, reattaches %d, err %v; want 1, 4, nil", attempts, reattaches, err)
	}
	// 40, 80, then capped at 120 ms; each ±10%
	for i, want := range []time.Duration{40, 80, 120, 120, 120} {
		want *= time.Millisecond
		if got := tg.given[i]; got < want*85/100 || got > want*111/100 {
			t.Errorf("attempt %d was given %v, want %v ±10%%", i+1, got, want)
		}
	}
}

func TestReattachMaxValidation(t *testing.T) {
	c := &Config{System: "restate", Workload: W4, RatesRaw: "1", Arrivals: "poisson", MaxInflight: 1,
		RestateConnections: 1, ReattachAfter: 10 * time.Second, ReattachMax: 5 * time.Second}
	if err := c.validate(true); err == nil {
		t.Error("--reattach-max shorter than --reattach-after was accepted")
	}
}

// A cut attempt resets its HTTP/2 stream; the connection stays and carries the re-attach.
func TestRestateCutKeepsTheConnection(t *testing.T) {
	var conns atomic.Int32
	var reset atomic.Bool
	var calls atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			http.Error(w, "want HTTP/2", http.StatusHTTPVersionNotSupported)
			return
		}
		if calls.Add(1) == 1 {
			<-r.Context().Done() // the client resets the stream
			reset.Store(true)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"invocationId":"inv_1","status":"PreviouslyAccepted"}`)
	})
	srv := newH2CServer(t, h, func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	})
	cfg := &Config{RestateIngress: srv.URL, Async: true, RestateConnections: 1, Workload: W4,
		AttemptTimeout: time.Minute, RequestDeadline: 10 * time.Second, MaxBackoff: time.Second,
		ReattachAfter: 50 * time.Millisecond, ReattachMax: time.Second}
	d := newTestDriver(t, cfg, newRestateTarget(cfg))
	attempts, reattaches, err := d.execute(0, &Op{ID: "req-1", Scheduled: time.Now()})
	if err != nil || attempts != 1 || reattaches != 1 {
		t.Fatalf("got attempts %d, reattaches %d, err %v; want 1, 1, nil", attempts, reattaches, err)
	}
	time.Sleep(50 * time.Millisecond)
	if !reset.Load() {
		t.Error("the server didn't see the cut attempt's stream end")
	}
	if n := conns.Load(); n != 1 {
		t.Errorf("%d connections, want 1: the cut closed the connection", n)
	}
}

// The pool's connections are spread round-robin: n clients, n connections.
func TestRestatePoolOpensOneConnectionPerClient(t *testing.T) {
	var conns atomic.Int32
	srv := newH2CServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"invocationId":"inv_1","status":"Accepted"}`)
	}), func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	})
	tg := newRestateTarget(&Config{RestateIngress: srv.URL, Async: true, RestateConnections: 4})
	for range 40 {
		if err := tg.Do(context.Background(), W4, &Op{ID: "req-1"}); err != nil {
			t.Fatal(err)
		}
	}
	if n := conns.Load(); n != 4 {
		t.Errorf("%d connections, want 4", n)
	}
}

// A connection that goes silent (a lost node: no RST, no answers) is closed by the ping, so its
// requests fail within keepalive + timeout instead of hanging until their attempt ends.
func TestRestatePingClosesASilentConnection(t *testing.T) {
	srv := newH2CServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"invocationId":"inv_1","status":"Accepted"}`)
	}), nil)
	proxy := newFreezableProxy(t, srv.Listener.Addr().String())
	tg := newRestateTarget(&Config{RestateIngress: "http://" + proxy.addr, Async: true, RestateConnections: 1,
		RestateKeepAlive: 100 * time.Millisecond, RestateKeepAliveTO: 100 * time.Millisecond})
	if err := tg.Do(context.Background(), W4, &Op{ID: "req-1"}); err != nil {
		t.Fatal(err)
	}
	proxy.frozen.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	err := tg.Do(ctx, W4, &Op{ID: "req-2"})
	var oe *OpError
	if err == nil || !errors.As(err, &oe) || !oe.Retryable || ctx.Err() != nil {
		t.Fatalf("err %v (ctx %v), want a retryable connection error before the attempt's timeout", err, ctx.Err())
	}
	if el := time.Since(start); el > 2*time.Second {
		t.Errorf("failed after %v, want within about 0.2–1 s", el)
	}
}

// freezableProxy forwards TCP connections to a backend until frozen; then it stops forwarding in both
// directions without closing anything, like a node whose traffic is dropped.
type freezableProxy struct {
	addr   string
	frozen atomic.Bool
}

func newFreezableProxy(t *testing.T, backend string) *freezableProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	p := &freezableProxy{addr: ln.Addr().String()}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", backend)
			if err != nil {
				_ = c.Close()
				continue
			}
			go p.pipe(c, b)
			go p.pipe(b, c)
		}
	}()
	return p
}

func (p *freezableProxy) pipe(src, dst net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		if p.frozen.Load() {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		_ = src.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		n, err := src.Read(buf)
		if n > 0 && !p.frozen.Load() {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return
		}
	}
}
