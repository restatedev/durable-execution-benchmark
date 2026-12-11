package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"syscall"
	"time"
)

// newHTTPClient: HTTP/1.1 keep-alive with an unlimited connection pool. Behind a Kubernetes Service,
// each new connection may go to another pod, so load spreads over the pods as connections open.
func newHTTPClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        0,
		MaxIdleConnsPerHost: 10000,
		MaxConnsPerHost:     0,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}}
}

// clientPool spreads requests round-robin over HTTP clients. Restate's ingress is reached over HTTP/2
// (h2c, prior knowledge), the protocol the Restate operator declares for its ingress port: each client
// has its own transport, so it keeps its own connection and opens another only when the server's
// concurrent-stream limit is reached. Behind a Kubernetes Service, each connection goes to the pod the
// Service picks when it opens, so a pool of connections spreads over the pods. A cut attempt
// (--reattach-after) resets its stream; the connection stays. A connection that answers no frame for
// keepAlive is pinged and closed if the ping gets no answer within keepAliveTimeout, like the gRPC
// keepalive of Temporal's client; its requests then fail and are retried on another connection.
type clientPool struct {
	clients []*http.Client
	next    atomic.Uint64
}

func newH2Pool(n int, keepAlive, keepAliveTimeout time.Duration) *clientPool {
	p := &clientPool{}
	for range max(1, n) {
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		p.clients = append(p.clients, &http.Client{Transport: &http.Transport{
			Proxy:              nil,
			DialContext:        (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			Protocols:          &protocols,
			HTTP2:              &http.HTTP2Config{SendPingTimeout: keepAlive, PingTimeout: keepAliveTimeout},
			DisableCompression: true,
		}})
	}
	return p
}

func (p *clientPool) pick() *http.Client {
	return p.clients[p.next.Add(1)%uint64(len(p.clients))]
}

func (p *clientPool) closeIdle() {
	for _, c := range p.clients {
		c.CloseIdleConnections()
	}
}

// post sends a JSON body (nil for none) with the request ID as idempotency key and returns the
// response body of a 2xx response, or a classified error.
func post(ctx context.Context, c *http.Client, url string, body any, idempotencyKey string) ([]byte, error) {
	var rd io.Reader = http.NoBody
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, permanent("encode", err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, rd)
	if err != nil {
		return nil, permanent("request", err)
	}
	req.Header.Set("content-type", "application/json")
	if idempotencyKey != "" {
		req.Header.Set("idempotency-key", idempotencyKey)
	}
	resp, err := c.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, retryable("timeout", err)
		}
		if errors.Is(err, syscall.EADDRNOTAVAIL) {
			// The load generator ran out of local ports: every request in flight holds one connection,
			// and one destination (the Service's address) allows one per local port. A client limit,
			// reported apart from the system's own connection errors.
			return nil, retryable("client_ports", err)
		}
		return nil, retryable("conn", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, retryable("conn", err)
	}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return respBody, nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		// Requests are idempotent, so server errors are retried with the same ID.
		return nil, retryable(fmt.Sprintf("http_%d", resp.StatusCode), fmt.Errorf("%s", truncate(respBody)))
	default:
		return nil, permanent(fmt.Sprintf("http_%d", resp.StatusCode), fmt.Errorf("%s", truncate(respBody)))
	}
}

// get sends a GET and returns the response body and status; errors only for failures before a response.
func get(ctx context.Context, c *http.Client, url string) ([]byte, int, error) {
	body, status, _, err := fetch(ctx, c, http.MethodGet, url, nil)
	return body, status, err
}

// fetch sends one request (a JSON body if body isn't nil) and returns the response's body, status and headers.
// It doesn't classify the status; the caller does.
func fetch(ctx context.Context, c *http.Client, method, url string, body any) ([]byte, int, http.Header, error) {
	var rd io.Reader = http.NoBody
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, 0, nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return nil, 0, nil, err
	}
	if body != nil {
		req.Header.Set("content-type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, 0, nil, err
	}
	return b, resp.StatusCode, resp.Header, nil
}

func truncate(b []byte) string {
	if len(b) > 200 {
		return string(b[:200]) + "…"
	}
	return string(b)
}

// Result checks: a wrong result is a permanent failure ("bad_result").

func expectString(body []byte) error {
	var s string
	if err := json.Unmarshal(body, &s); err != nil || len(s) != 128 {
		return permanent("bad_result", fmt.Errorf("expected a 128-byte string, got %s", truncate(body)))
	}
	return nil
}

func expectArray(body []byte, n int) error {
	var a []string
	if err := json.Unmarshal(body, &a); err != nil || len(a) != n {
		return permanent("bad_result", fmt.Errorf("expected %d results, got %s", n, truncate(body)))
	}
	return nil
}

func expectNumber(body []byte) error {
	var v json.Number
	if err := json.Unmarshal(body, &v); err != nil {
		return permanent("bad_result", fmt.Errorf("expected a number, got %s", truncate(body)))
	}
	return nil
}
