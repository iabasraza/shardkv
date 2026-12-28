package proxy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
)

// Middleware wraps an http.Handler with cross-cutting behavior.
// Every Go router (stdlib, chi, and conceptually Gin) is built on this pattern.
type Middleware func(http.Handler) http.Handler

// Chain applies middlewares so the first argument runs outermost (first on the
// way in, last on the way out).
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

// Unexported key type prevents collisions with other packages using context.
type ctxKey string

const requestIDKey ctxKey = "request_id"

// RequestIDFromContext extracts the request ID set by RequestID middleware.
func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

// RequestID attaches an X-Request-ID header and stores it in the request context.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			var b [8]byte
			_, _ = rand.Read(b[:])
			id = hex.EncodeToString(b[:])
		}
		w.Header().Set("X-Request-ID", id)
		ctx := context.WithValue(r.Context(), requestIDKey, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Recover catches panics in downstream handlers and returns HTTP 500 instead
// of letting the goroutine crash silently without a response.
func Recover(logger *slog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					logger.Error("handler panic recovered",
						"request_id", RequestIDFromContext(r.Context()),
						"path", r.URL.Path,
						"panic", rec,
					)
					http.Error(w, "internal server error", http.StatusInternalServerError)
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

// statusWriter wraps http.ResponseWriter so AccessLog can record status & bytes.
// Gin uses this exact same idea in its internal responseWriter.
type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (sw *statusWriter) WriteHeader(code int) {
	sw.status = code
	sw.ResponseWriter.WriteHeader(code)
}

func (sw *statusWriter) Write(p []byte) (int, error) {
	n, err := sw.ResponseWriter.Write(p)
	sw.bytes += n
	return n, err
}

// Flush forwards streaming writes (SSE, chunked responses) to the underlying writer.
func (sw *statusWriter) Flush() {
	if f, ok := sw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap lets http.ResponseController reach the underlying ResponseWriter for
// per-route deadlines even when wrapped by AccessLog.
func (sw *statusWriter) Unwrap() http.ResponseWriter {
	return sw.ResponseWriter
}

// AccessLog emits a structured slog line for every completed request.
func AccessLog(logger *slog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r)
			logger.Info("http request",
				"request_id", RequestIDFromContext(r.Context()),
				"method", r.Method,
				"path", r.URL.Path,
				"status", sw.status,
				"bytes", sw.bytes,
				"duration_ms", time.Since(start).Milliseconds(),
			)
		})
	}
}

type bucket struct {
	tokens float64
	last   time.Time
}

// RateLimit enforces a per-client-IP token bucket (rps = refill rate/sec)
// with lazy eviction of idle client buckets so memory stays bounded.
func RateLimit(rps, burst float64) Middleware {
	return RateLimitWithTTL(rps, burst, 5*time.Minute)
}

// RateLimitWithTTL behaves like RateLimit and evicts client buckets that have
// been idle for longer than idleTTL.
func RateLimitWithTTL(rps, burst float64, idleTTL time.Duration) Middleware {
	if idleTTL <= 0 {
		idleTTL = 5 * time.Minute
	}
	var (
		mu        sync.Mutex
		clients   = make(map[string]*bucket)
		lastSweep = time.Now()
	)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			host, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				host = r.RemoteAddr
			}

			now := time.Now()
			mu.Lock()
			if now.Sub(lastSweep) >= idleTTL {
				for ip, b := range clients {
					if now.Sub(b.last) >= idleTTL {
						delete(clients, ip)
					}
				}
				lastSweep = now
			}

			b, ok := clients[host]
			if !ok {
				b = &bucket{tokens: burst, last: now}
				clients[host] = b
			} else {
				elapsed := now.Sub(b.last).Seconds()
				b.tokens = min(burst, b.tokens+elapsed*rps)
				b.last = now
			}
			allowed := b.tokens >= 1
			if allowed {
				b.tokens--
			}
			mu.Unlock()

			if !allowed {
				w.Header().Set("Retry-After", "1")
				http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
