package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/iabasraza/shardkv/internal/inspector"
	"github.com/iabasraza/shardkv/internal/kv"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "TCP listen address")
	httpAddr := flag.String("http-addr", "", "optional HTTP inspector listen address (e.g. 127.0.0.1:8081)")
	dataDir := flag.String("data-dir", "", "directory for write-ahead log persistence (empty = in-memory only)")
	fsyncStr := flag.String("fsync", "everysec", "WAL fsync mode: always, everysec, or none")
	shards := flag.Int("shards", kv.DefaultShards, "number of lock shards (rounded up to power of 2)")
	maxBytes := flag.Int64("max-bytes", 0, "approximate max memory in bytes with LRU eviction (0 = unlimited)")
	maxConns := flag.Int("max-conns", 1024, "maximum concurrent client connections (0 = unlimited)")
	readTimeout := flag.Duration("read-timeout", 0, "per-read client idle timeout (0 = disabled)")
	writeTimeout := flag.Duration("write-timeout", 10*time.Second, "per-write client timeout (0 = disabled)")
	reapEvery := flag.Duration("reap-interval", 2*time.Second, "expired key reaper interval")
	compactEvery := flag.Duration("compact-interval", 5*time.Minute, "WAL compaction interval (0 = disabled)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	storeOpts := []kv.Option{
		kv.WithShards(*shards),
		kv.WithMaxBytes(*maxBytes),
	}

	if *dataDir != "" {
		fsyncMode, err := kv.ParseFsyncMode(*fsyncStr)
		if err != nil {
			logger.Error("invalid flag", "err", err)
			os.Exit(1)
		}
		walPath := filepath.Join(*dataDir, "kvstore.wal")
		wal, err := kv.OpenWAL(walPath, fsyncMode)
		if err != nil {
			logger.Error("failed to open WAL", "path", walPath, "err", err)
			os.Exit(1)
		}
		storeOpts = append(storeOpts, kv.WithWAL(wal))
	}

	store := kv.NewStore(storeOpts...)
	defer func() {
		if err := store.Close(); err != nil {
			logger.Error("failed to close store", "err", err)
		}
	}()

	if *dataDir != "" {
		res, err := store.ReplayWAL()
		if err != nil {
			logger.Error("WAL replay failed", "err", err)
			os.Exit(1)
		}
		logger.Info("WAL replayed", "applied", res.Applied, "truncated_bytes", res.TruncatedBytes)
	}

	var bg sync.WaitGroup
	bg.Add(1)
	go func() {
		defer bg.Done()
		store.RunReaper(ctx, *reapEvery)
	}()

	if *dataDir != "" && *compactEvery > 0 {
		bg.Add(1)
		go func() {
			defer bg.Done()
			ticker := time.NewTicker(*compactEvery)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := store.Compact(); err != nil {
						logger.Warn("WAL compaction failed", "err", err)
					} else {
						logger.Info("WAL compacted")
					}
				}
			}
		}()
	}

	if *httpAddr != "" {
		adminSrv := &http.Server{
			Addr:              *httpAddr,
			Handler:           inspector.NewHandler(store, time.Second),
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		bg.Add(1)
		go func() {
			defer bg.Done()
			logger.Info("kvstore inspector listening", "addr", *httpAddr)
			if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Warn("inspector server error", "err", err)
			}
		}()
		bg.Add(1)
		go func() {
			defer bg.Done()
			<-ctx.Done()
			sdCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = adminSrv.Shutdown(sdCtx)
		}()
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("failed to listen", "addr", *addr, "err", err)
		stop()
		bg.Wait()
		os.Exit(1)
	}

	logger.Info("kvstore listening",
		"addr", ln.Addr().String(),
		"http_addr", *httpAddr,
		"shards", *shards,
		"max_bytes", *maxBytes,
		"max_conns", *maxConns,
		"data_dir", *dataDir,
	)

	srv := kv.NewServer(
		store,
		logger,
		kv.WithMaxConns(*maxConns),
		kv.WithReadTimeout(*readTimeout),
		kv.WithWriteTimeout(*writeTimeout),
	)

	if err := srv.Serve(ctx, ln); err != nil {
		logger.Error("server exited with error", "err", err)
		stop()
		bg.Wait()
		os.Exit(1)
	}

	stop()
	bg.Wait()
	logger.Info("kvstore shut down cleanly")
}
