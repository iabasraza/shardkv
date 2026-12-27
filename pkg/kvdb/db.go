// Package kvdb exposes an embeddable, concurrency-safe key-value database
// with optional LRU memory bounds and CRC32 write-ahead log durability.
//
// External Go applications can import this package directly (in-process,
// like SQLite) or run cmd/kvstore as a standalone TCP server.
package kvdb

import (
	"context"
	"path/filepath"
	"time"

	"github.com/iabasraza/shardkv/internal/kv"
)

// ErrNotFound is returned when a key does not exist or has expired.
var ErrNotFound = kv.ErrNotFound

// InvalidArgError reports invalid command arguments (extract via errors.As).
type InvalidArgError = kv.InvalidArgError

// KeyInfo describes metadata for a live key.
type KeyInfo = kv.KeyInfo

// Stats reports memory and operation counters.
type Stats = kv.Stats

// FsyncMode controls durability vs. throughput for the WAL.
type FsyncMode = kv.FsyncMode

const (
	FsyncAlways   = kv.FsyncAlways
	FsyncEverySec = kv.FsyncEverySec
	FsyncNone     = kv.FsyncNone
)

// Options configures an embedded DB instance.
type Options struct {
	// Dir enables WAL persistence inside Dir/kvstore.wal when non-empty.
	Dir string
	// Fsync controls how often WAL writes are flushed to disk.
	Fsync FsyncMode
	// Shards sets lock bucket count (0 uses DefaultShards).
	Shards int
	// MaxBytes caps approximate key+value bytes with LRU eviction (0 = unlimited).
	MaxBytes int64
	// ReaperInterval controls periodic expired-key cleanup (0 disables background reaper).
	ReaperInterval time.Duration
}

// DB is a concurrency-safe embedded key-value database.
type DB struct {
	store  *kv.Store
	cancel context.CancelFunc
}

// Open initializes a DB and replays any existing WAL in opts.Dir.
func Open(opts Options) (*DB, error) {
	var storeOpts []kv.Option
	if opts.Shards > 0 {
		storeOpts = append(storeOpts, kv.WithShards(opts.Shards))
	}
	if opts.MaxBytes > 0 {
		storeOpts = append(storeOpts, kv.WithMaxBytes(opts.MaxBytes))
	}
	if opts.Dir != "" {
		wal, err := kv.OpenWAL(filepath.Join(opts.Dir, "kvstore.wal"), opts.Fsync)
		if err != nil {
			return nil, err
		}
		storeOpts = append(storeOpts, kv.WithWAL(wal))
	}

	store := kv.NewStore(storeOpts...)
	if _, err := store.ReplayWAL(); err != nil {
		_ = store.Close()
		return nil, err
	}

	var cancel context.CancelFunc
	if opts.ReaperInterval > 0 {
		ctx, c := context.WithCancel(context.Background())
		cancel = c
		go store.RunReaper(ctx, opts.ReaperInterval)
	}

	return &DB{store: store, cancel: cancel}, nil
}

func (db *DB) Set(key string, value []byte, ttl time.Duration) error {
	return db.store.Set(key, value, ttl)
}

func (db *DB) SetNX(key string, value []byte, ttl time.Duration) (bool, error) {
	return db.store.SetNX(key, value, ttl)
}

func (db *DB) Get(key string) ([]byte, error) {
	return db.store.Get(key)
}

func (db *DB) Delete(key string) bool {
	return db.store.Delete(key)
}

func (db *DB) Incr(key string) (int64, error) {
	return db.store.Incr(key)
}

func (db *DB) Expire(key string, ttl time.Duration) (bool, error) {
	return db.store.Expire(key, ttl)
}

func (db *DB) TTL(key string) int64 {
	return db.store.TTL(key)
}

func (db *DB) Keys() []string {
	return db.store.Keys()
}

func (db *DB) Scan(limit int) []KeyInfo {
	return db.store.Scan(limit)
}

func (db *DB) Stats() Stats {
	return db.store.Stats()
}

func (db *DB) Compact() error {
	return db.store.Compact()
}

func (db *DB) Close() error {
	if db.cancel != nil {
		db.cancel()
	}
	return db.store.Close()
}
