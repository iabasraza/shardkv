package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iabasraza/shardkv/internal/inspector"
	"github.com/iabasraza/shardkv/pkg/kvdb"
)

func TestMiddlewareChainAndRateLimit(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/panic" {
			panic("boom")
		}
		if RequestIDFromContext(r.Context()) == "" {
			t.Error("missing request ID in context")
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	h := Chain(base, RequestID, Recover(logger), AccessLog(logger), RateLimit(1, 2))

	// First two requests succeed within burst=2.
	for i := range 2 {
		req := httptest.NewRequest(http.MethodGet, "/ok", nil)
		req.RemoteAddr = "10.0.0.1:1234"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("req %d: got %d, want 200", i, rec.Code)
		}
		if rec.Header().Get("X-Request-ID") == "" {
			t.Fatalf("req %d: missing X-Request-ID header", i)
		}
	}

	// Third immediate request hits rate limit.
	req := httptest.NewRequest(http.MethodGet, "/ok", nil)
	req.RemoteAddr = "10.0.0.1:1234"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec.Code)
	}

	// Different client IP can trigger panic recovery cleanly.
	preq := httptest.NewRequest(http.MethodGet, "/panic", nil)
	preq.RemoteAddr = "10.0.0.2:5678"
	prec := httptest.NewRecorder()
	h.ServeHTTP(prec, preq)
	if prec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 from recover middleware, got %d", prec.Code)
	}
}

func TestBalancerRoundRobinAndHealthRecovery(t *testing.T) {
	var b1Healthy atomic.Bool
	b1Healthy.Store(true)

	b1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			if !b1Healthy.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte("b1"))
	}))
	defer b1.Close()

	b2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte("b2"))
	}))
	defer b2.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bal, err := NewBalancer([]string{b1.URL, b2.URL}, 0, logger)
	if err != nil {
		t.Fatalf("NewBalancer: %v", err)
	}

	// Round-robin alternates b1 -> b2.
	rec1 := httptest.NewRecorder()
	bal.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/", nil))
	rec2 := httptest.NewRecorder()
	bal.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec1.Body.String() != "b1" || rec2.Body.String() != "b2" {
		t.Fatalf("expected b1 then b2, got %q and %q", rec1.Body.String(), rec2.Body.String())
	}

	// Mark b1 unhealthy and run one probe cycle; all traffic shifts to b2.
	b1Healthy.Store(false)
	bal.probeAll(context.Background(), time.Second)

	for range 3 {
		rec := httptest.NewRecorder()
		bal.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Body.String() != "b2" {
			t.Fatalf("expected b2 while b1 unhealthy, got %q", rec.Body.String())
		}
	}

	// Recover b1 and probe again.
	b1Healthy.Store(true)
	bal.probeAll(context.Background(), time.Second)
	if !bal.backends[0].Healthy() {
		t.Fatal("expected b1 to recover to healthy")
	}
}

func TestRetryTransportOnlyRetriesIdempotent(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("recovered"))
	}))
	defer srv.Close()

	rt := NewRetryTransport(http.DefaultTransport, 2)
	client := &http.Client{Transport: rt}

	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || hits.Load() != 2 {
		t.Fatalf("expected retry to succeed on attempt 2, got status=%d hits=%d", resp.StatusCode, hits.Load())
	}

	// Reset and verify POST is NOT retried on 502.
	hits.Store(0)
	resp2, err := client.Post(srv.URL, "text/plain", nil)
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadGateway || hits.Load() != 1 {
		t.Fatalf("expected POST not to retry, got status=%d hits=%d", resp2.StatusCode, hits.Load())
	}
}

func TestInspectorEndpointsAndSSECancel(t *testing.T) {
	db, err := kvdb.Open(kvdb.Options{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	_ = db.Set("lang", []byte("go"), 0)

	h := inspector.NewHandler(db, 20*time.Millisecond)

	for _, path := range []string{"/healthz", "/stats", "/keys?limit=10", "/metrics"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s returned %d", path, rec.Code)
		}
	}

	// SSE stream must exit cleanly when request context is cancelled.
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/events", nil).WithContext(ctx)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rec, req)
	}()

	time.Sleep(35 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("SSE handler did not exit after context cancellation")
	}
}

func TestBalancerPassiveCircuitBreaker(t *testing.T) {
	var failTraffic atomic.Bool
	failTraffic.Store(true)

	b1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if failTraffic.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte("b1-ok"))
	}))
	defer b1.Close()

	b2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte("b2-ok"))
	}))
	defer b2.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bal, err := NewBalancer([]string{b1.URL, b2.URL}, 0, logger)
	if err != nil {
		t.Fatalf("NewBalancer: %v", err)
	}

	// Trip b1's circuit breaker with DefaultCircuitThreshold consecutive 502s.
	for range DefaultCircuitThreshold {
		rec := httptest.NewRecorder()
		bal.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		// Keep sending directly to b1 if round-robin picked b2.
		if rec.Header().Get("X-Upstream") != bal.backends[0].URL.Host {
			rec = httptest.NewRecorder()
			bal.backends[0].proxy.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		}
	}

	if bal.backends[0].Healthy() {
		t.Fatal("expected b1 to be ejected by passive circuit breaker")
	}

	// Healthy probe restores b1.
	failTraffic.Store(false)
	bal.probeAll(context.Background(), time.Second)
	if !bal.backends[0].Healthy() {
		t.Fatal("expected b1 to recover after healthy probe")
	}
}

func TestRateLimitIdleEviction(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := RateLimitWithTTL(1, 1, 25*time.Millisecond)(base)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "10.0.0.9:4321"

	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first request got %d, want 200", rec1.Code)
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("second immediate request got %d, want 429", rec2.Code)
	}

	// Waiting past idleTTL sweeps the old bucket so the client gets a fresh burst.
	time.Sleep(35 * time.Millisecond)
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req)
	if rec3.Code != http.StatusOK {
		t.Fatalf("post-TTL request got %d, want 200", rec3.Code)
	}
}

func TestRetryTransportCancelDuringBackoff(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	rt := NewRetryTransport(http.DefaultTransport, 3)
	rt.baseBackoff = 5 * time.Second
	rt.maxBackoff = 5 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}

	start := time.Now()
	_, err = rt.RoundTrip(req)
	if err == nil {
		t.Fatal("expected context deadline error")
	}
	if time.Since(start) > time.Second {
		t.Fatalf("retry backoff ignored context cancellation: took %v", time.Since(start))
	}
}
