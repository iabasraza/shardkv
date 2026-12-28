package proxy

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultCircuitThreshold is the number of consecutive proxy errors before
	// a backend is passively ejected from rotation until its next healthy probe.
	DefaultCircuitThreshold int32 = 3

	defaultBaseBackoff = 50 * time.Millisecond
	defaultMaxBackoff  = 500 * time.Millisecond
)

// Backend represents a single upstream HTTP server.
type Backend struct {
	URL                 *url.URL
	healthy             atomic.Bool
	consecutiveFailures atomic.Int32
	proxy               *httputil.ReverseProxy
}

// Healthy reports whether the backend is currently in rotation.
func (b *Backend) Healthy() bool {
	return b.healthy.Load()
}

// SetHealthy updates backend health status atomically and clears failures when healthy.
func (b *Backend) SetHealthy(ok bool) {
	b.healthy.Store(ok)
	if ok {
		b.consecutiveFailures.Store(0)
	}
}

func (b *Backend) recordFailure(threshold int32, logger *slog.Logger) {
	if threshold <= 0 {
		return
	}
	fails := b.consecutiveFailures.Add(1)
	if fails >= threshold && b.healthy.Swap(false) {
		logger.Warn("backend tripped circuit breaker",
			"backend", b.URL.String(),
			"consecutive_failures", fails,
		)
	}
}

// Balancer routes requests across healthy backends using round-robin selection.
type Balancer struct {
	backends         []*Backend
	counter          atomic.Uint64
	logger           *slog.Logger
	client           *http.Client
	circuitThreshold int32
}

// NewBalancer builds a reverse-proxying round-robin load balancer.
// Each backend shares a tuned http.Transport wrapped with RetryTransport.
func NewBalancer(rawURLs []string, maxRetries int, logger *slog.Logger) (*Balancer, error) {
	if len(rawURLs) == 0 {
		return nil, fmt.Errorf("at least one backend URL is required")
	}
	if logger == nil {
		logger = slog.Default()
	}

	baseTransport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   2 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	}

	rt := NewRetryTransport(baseTransport, maxRetries)
	bal := &Balancer{
		logger:           logger,
		circuitThreshold: DefaultCircuitThreshold,
		// Health checks always need an explicit client timeout; http.DefaultClient has none.
		client: &http.Client{
			Transport: baseTransport,
			Timeout:   2 * time.Second,
		},
	}

	backends := make([]*Backend, 0, len(rawURLs))
	for _, raw := range rawURLs {
		u, err := url.Parse(raw)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("invalid backend URL %q", raw)
		}

		b := &Backend{URL: u}
		b.healthy.Store(true)

		rp := httputil.NewSingleHostReverseProxy(u)
		rp.Transport = rt
		rp.ModifyResponse = func(resp *http.Response) error {
			if resp.StatusCode >= http.StatusInternalServerError {
				b.recordFailure(bal.circuitThreshold, logger)
			} else {
				b.consecutiveFailures.Store(0)
			}
			return nil
		}
		rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
			b.recordFailure(bal.circuitThreshold, logger)
			logger.Warn("upstream proxy error", "backend", u.String(), "path", r.URL.Path, "err", err)
			http.Error(w, "bad gateway", http.StatusBadGateway)
		}
		b.proxy = rp
		backends = append(backends, b)
	}
	bal.backends = backends
	return bal, nil
}

// Next picks the next healthy backend in round-robin order, or nil if all are down.
func (b *Balancer) Next() *Backend {
	n := uint64(len(b.backends))
	start := b.counter.Add(1) - 1
	for i := range n {
		cand := b.backends[(start+i)%n]
		if cand.healthy.Load() {
			return cand
		}
	}
	return nil
}

// ServeHTTP satisfies http.Handler by forwarding to the next healthy backend.
func (b *Balancer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	target := b.Next()
	if target == nil {
		http.Error(w, "no healthy upstreams available", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("X-Upstream", target.URL.Host)
	target.proxy.ServeHTTP(w, r)
}

// RunHealthChecks probes each backend's /healthz endpoint concurrently until ctx is cancelled.
func (b *Balancer) RunHealthChecks(ctx context.Context, interval, timeout time.Duration) {
	b.probeAll(ctx, timeout)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.probeAll(ctx, timeout)
		}
	}
}

func (b *Balancer) probeAll(ctx context.Context, timeout time.Duration) {
	var wg sync.WaitGroup
	wg.Add(len(b.backends))
	for _, be := range b.backends {
		go func(be *Backend) {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()

			req, err := http.NewRequestWithContext(pctx, http.MethodGet, be.URL.String()+"/healthz", nil)
			if err != nil {
				be.SetHealthy(false)
				return
			}
			resp, err := b.client.Do(req)
			if err != nil {
				if be.Healthy() {
					b.logger.Warn("backend marked unhealthy", "backend", be.URL.String(), "err", err)
				}
				be.SetHealthy(false)
				return
			}
			// Drain and close body so net/http can reuse the TCP keep-alive connection.
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()

			ok := resp.StatusCode >= 200 && resp.StatusCode < 300
			if ok != be.Healthy() {
				b.logger.Info("backend health changed", "backend", be.URL.String(), "healthy", ok, "status", resp.StatusCode)
			}
			be.SetHealthy(ok)
		}(be)
	}
	wg.Wait()
}

// RetryTransport wraps an http.RoundTripper to retry idempotent GET/HEAD requests
// on transport errors or 502/503/504 responses using exponential backoff with jitter.
type RetryTransport struct {
	base        http.RoundTripper
	maxRetries  int
	baseBackoff time.Duration
	maxBackoff  time.Duration
}

// NewRetryTransport creates a RoundTripper retrying up to maxRetries times.
func NewRetryTransport(base http.RoundTripper, maxRetries int) *RetryTransport {
	if base == nil {
		base = http.DefaultTransport
	}
	if maxRetries < 0 {
		maxRetries = 0
	}
	return &RetryTransport{
		base:        base,
		maxRetries:  maxRetries,
		baseBackoff: defaultBaseBackoff,
		maxBackoff:  defaultMaxBackoff,
	}
}

func (rt *RetryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	idempotent := req.Method == http.MethodGet || req.Method == http.MethodHead
	attempts := 1
	if idempotent {
		attempts += rt.maxRetries
	}

	var (
		resp *http.Response
		err  error
	)
	for i := range attempts {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		resp, err = rt.base.RoundTrip(req)
		if err == nil && resp.StatusCode != http.StatusBadGateway && resp.StatusCode != http.StatusServiceUnavailable && resp.StatusCode != http.StatusGatewayTimeout {
			return resp, nil
		}
		if i < attempts-1 {
			if resp != nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
			if waitErr := sleepBackoff(req.Context(), rt.backoffDelay(i)); waitErr != nil {
				return nil, waitErr
			}
		}
	}
	return resp, err
}

func (rt *RetryTransport) backoffDelay(attempt int) time.Duration {
	if rt.baseBackoff <= 0 {
		return 0
	}
	delay := rt.baseBackoff << attempt
	if rt.maxBackoff > 0 && delay > rt.maxBackoff {
		delay = rt.maxBackoff
	}
	// Equal jitter: [delay/2, delay) spreads retries to avoid retry storms.
	half := delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)))
}

func sleepBackoff(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
