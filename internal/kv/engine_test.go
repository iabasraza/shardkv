package kv

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestProtocolHardeningAndNewCommands(t *testing.T) {
	store := NewStore()
	input := strings.Join([]string{
		`SET msg "hello world" 60`,
		`GET msg`,
		`SETNX msg other`,
		`SETNX fresh ok`,
		`INCR hits`,
		`EXPIRE hits 30`,
		`INCR hits`,
		`TTL hits`,
		`PING extra`,
		`QUIT extra`,
		`SET badkey val 999999999999999`,
		`SET unclosed "oops`,
		`QUIT`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := HandleStream(context.Background(), strings.NewReader(input), &out, store); err != nil {
		t.Fatalf("HandleStream error: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{
		"OK",
		"hello world",
		"0",
		"1",
		"1",
		"1",
		"2",
		"", // TTL checked separately (29..30)
		"ERR usage: PING",
		"ERR usage: QUIT",
		fmt.Sprintf("ERR ttl_seconds exceeds maximum (%d)", maxTTLSeconds),
		"ERR unterminated quoted string",
		"BYE",
	}

	if len(lines) != len(want) {
		t.Fatalf("got %d lines: %q\nwant %d lines", len(lines), lines, len(want))
	}
	for i := range want {
		if i == 7 {
			if lines[i] != "30" && lines[i] != "29" {
				t.Fatalf("line %d (TTL): got %q, want 29 or 30", i, lines[i])
			}
			continue
		}
		if lines[i] != want[i] {
			t.Fatalf("line %d: got %q, want %q", i, lines[i], want[i])
		}
	}
}

func TestProtocolRejectsOversizedLine(t *testing.T) {
	store := NewStore()
	oversized := "SET k " + strings.Repeat("a", 200) + "\n"
	var out bytes.Buffer
	err := HandleStreamWithOptions(
		context.Background(),
		strings.NewReader(oversized),
		&out,
		store,
		StreamOptions{MaxLineBytes: 64},
	)
	if !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("expected ErrLineTooLong, got %v", err)
	}
	if !strings.Contains(out.String(), "command line too long") {
		t.Fatalf("expected error reply, got %q", out.String())
	}
}

func TestStoreLRUEviction(t *testing.T) {
	// Single shard so eviction order is deterministic across keys.
	s := NewStore(WithShards(1), WithMaxBytes(20))

	// Each entry is len("k1") + len("123456") = 8 bytes.
	if err := s.Set("k1", []byte("123456"), 0); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	if err := s.Set("k2", []byte("123456"), 0); err != nil {
		t.Fatalf("set k2: %v", err)
	}
	// Touch k1 so k2 becomes least recently used.
	if _, err := s.Get("k1"); err != nil {
		t.Fatalf("get k1: %v", err)
	}
	// Inserting k3 (8 bytes) pushes total to 24 > 20, evicting k2.
	if err := s.Set("k3", []byte("123456"), 0); err != nil {
		t.Fatalf("set k3: %v", err)
	}

	if _, err := s.Get("k2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected k2 to be evicted, got err=%v", err)
	}
	if _, err := s.Get("k1"); err != nil {
		t.Fatalf("expected k1 to remain, got err=%v", err)
	}
	if _, err := s.Get("k3"); err != nil {
		t.Fatalf("expected k3 to remain, got err=%v", err)
	}
	if st := s.Stats(); st.Evictions != 1 {
		t.Fatalf("expected 1 eviction, got %d", st.Evictions)
	}
}

func TestWALReplayRecoveryAndCompaction(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "kvstore.wal")

	w, err := OpenWAL(walPath, FsyncAlways)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	s := NewStore(WithWAL(w))

	if err := s.Set("persist", []byte("v1"), 0); err != nil {
		t.Fatalf("Set persist: %v", err)
	}
	for i := range 20 {
		if err := s.Set("persist", []byte(fmt.Sprintf("v%d", i)), 0); err != nil {
			t.Fatalf("Set overwrite: %v", err)
		}
	}
	if err := s.Set("gone", []byte("temp"), 0); err != nil {
		t.Fatalf("Set gone: %v", err)
	}
	s.Delete("gone")
	if err := s.Set("short", []byte("bye"), 20*time.Millisecond); err != nil {
		t.Fatalf("Set short: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate crash leaving torn trailing bytes at EOF.
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open for corruption: %v", err)
	}
	_, _ = f.Write([]byte("CORRUPT-TAIL"))
	_ = f.Close()

	beforeCompact, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat before compact: %v", err)
	}

	time.Sleep(30 * time.Millisecond)

	w2, err := OpenWAL(walPath, FsyncAlways)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	s2 := NewStore(WithWAL(w2))
	defer s2.Close()

	res, err := s2.ReplayWAL()
	if err != nil {
		t.Fatalf("ReplayWAL: %v", err)
	}
	if res.TruncatedBytes != int64(len("CORRUPT-TAIL")) {
		t.Fatalf("TruncatedBytes = %d, want %d", res.TruncatedBytes, len("CORRUPT-TAIL"))
	}

	got, err := s2.Get("persist")
	if err != nil || string(got) != "v19" {
		t.Fatalf("persist = %q (err=%v), want v19", got, err)
	}
	if _, err := s2.Get("gone"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted key gone to stay missing, got %v", err)
	}
	if _, err := s2.Get("short"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected expired key short to be skipped, got %v", err)
	}

	if err := s2.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	afterCompact, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat after compact: %v", err)
	}
	if afterCompact.Size() >= beforeCompact.Size() {
		t.Fatalf("expected compacted WAL (%d) < original (%d)", afterCompact.Size(), beforeCompact.Size())
	}
}

func TestServerMaxConns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewServer(NewStore(), nil, WithMaxConns(1))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()

	// Hold the single connection slot open.
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()
	rd1 := bufio.NewReader(c1)
	fmt.Fprintf(c1, "PING\n")
	if line, _ := rd1.ReadString('\n'); strings.TrimSpace(line) != "PONG" {
		t.Fatalf("c1 PING = %q", line)
	}

	// Second connection should be rejected immediately.
	c2, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()
	rd2 := bufio.NewReader(c2)
	line, _ := rd2.ReadString('\n')
	if !strings.Contains(line, "max connections") {
		t.Fatalf("expected max connections rejection, got %q", line)
	}
	if st := srv.Stats(); st.RejectedConns != 1 {
		t.Fatalf("RejectedConns = %d, want 1", st.RejectedConns)
	}

	cancel()
	<-done
}

func BenchmarkStoreSetParallel1Shard(b *testing.B) {
	benchmarkSetParallel(b, 1)
}

func BenchmarkStoreSetParallel16Shards(b *testing.B) {
	benchmarkSetParallel(b, 16)
}

func benchmarkSetParallel(b *testing.B, shards int) {
	s := NewStore(WithShards(shards))
	val := []byte("value-payload")
	var seq sync.Mutex
	var n int
	b.RunParallel(func(pb *testing.PB) {
		seq.Lock()
		id := n
		n++
		seq.Unlock()
		key := fmt.Sprintf("k-%d", id)
		for pb.Next() {
			_ = s.Set(key, val, 0)
		}
	})
}
