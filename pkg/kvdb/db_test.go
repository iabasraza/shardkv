package kvdb_test

import (
	"errors"
	"testing"
	"time"

	"github.com/iabasraza/shardkv/pkg/kvdb"
)

func TestEmbeddedDBLifecycle(t *testing.T) {
	dir := t.TempDir()

	db, err := kvdb.Open(kvdb.Options{
		Dir:            dir,
		Fsync:          kvdb.FsyncAlways,
		Shards:         8,
		ReaperInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := db.Set("user:1", []byte("alice"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if n, err := db.Incr("visits"); err != nil || n != 1 {
		t.Fatalf("Incr = %d, %v", n, err)
	}
	if err := db.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify durability.
	db2, err := kvdb.Open(kvdb.Options{Dir: dir, Fsync: kvdb.FsyncAlways})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()

	val, err := db2.Get("user:1")
	if err != nil || string(val) != "alice" {
		t.Fatalf("Get user:1 = %q, %v", val, err)
	}
	if _, err := db2.Get("missing"); !errors.Is(err, kvdb.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
