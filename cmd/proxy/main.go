package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof/ on http.DefaultServeMux
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/iabasraza/shardkv/internal/inspector"
	"github.com/iabasraza/shardkv/internal/proxy"
	"github.com/iabasraza/shardkv/pkg/kvdb"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "proxy listen address")
	debugAddr := flag.String("debug-addr", "127.0.0.1:6060", "pprof debug listen address (empty to disable)")
	backendsFlag := flag.String("backends", "", "comma-separated upstream URLs (required)")
	rateRPS := flag.Float64("rate-rps", 20, "per-IP token bucket refill rate (requests/sec)")
	rateBurst := flag.Float64("rate-burst", 40, "per-IP token bucket burst capacity")
	maxRetries := flag.Int("retries", 1, "max retries for idempotent GET/HEAD requests")
	healthInterval := flag.Duration("health-interval", 5*time.Second, "upstream health check interval")
	healthTimeout := flag.Duration("health-timeout", 2*time.Second, "upstream health check timeout")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	var urls []string
	for _, raw := range strings.Split(*backendsFlag, ",") {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			urls = append(urls, trimmed)
		}
	}
	if len(urls) == 0 {
		logger.Error("missing -backends flag (e.g. -backends=http://127.0.0.1:9001,http://127.0.0.1:9002)")
		os.Exit(1)
	}

	// Embed shardkv in-process to power the live /inspect/* endpoints.
	db, err := kvdb.Open(kvdb.Options{ReaperInterval: 5 * time.Second})
	if err != nil {
		logger.Error("failed to open embedded kvdb", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	bal, err := proxy.NewBalancer(urls, *maxRetries, logger)
	if err != nil {
		logger.Error("failed to build balancer", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		bal.RunHealthChecks(ctx, *healthInterval, *healthTimeout)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("/inspect/", http.StripPrefix("/inspect", inspector.NewHandler(db, time.Second)))
	mux.Handle("/", bal)

	handler := proxy.Chain(
		mux,
		proxy.RequestID,
		proxy.Recover(logger),
		proxy.AccessLog(logger),
		proxy.RateLimit(*rateRPS, *rateBurst),
	)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	if *debugAddr != "" {
		dbg := &http.Server{Addr: *debugAddr, Handler: http.DefaultServeMux}
		go func() {
			logger.Info("pprof listening", "addr", *debugAddr)
			if err := dbg.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Warn("pprof server error", "err", err)
			}
		}()
		defer func() {
			sdCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = dbg.Shutdown(sdCtx)
		}()
	}

	go func() {
		<-ctx.Done()
		sdCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sdCtx)
	}()

	logger.Info("proxy listening", "addr", *addr, "backends", urls)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("proxy exited with error", "err", err)
		os.Exit(1)
	}

	stop()
	wg.Wait()
	logger.Info("proxy shut down cleanly")
}
