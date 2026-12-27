package kv

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultShards is the default number of independent lock buckets.
const DefaultShards = 16

// Sentinel error: callers check with errors.Is(err, kv.ErrNotFound).
var ErrNotFound = errors.New("key not found")

// Typed error: callers extract structured context with errors.As.
type InvalidArgError struct {
	Command string
	Reason  string
}

func (e *InvalidArgError) Error() string {
	return fmt.Sprintf("%s: %s", e.Command, e.Reason)
}

// KeyInfo describes metadata for a live key (used by inspectors and scans).
type KeyInfo struct {
	Key       string        `json:"key"`
	Size      int           `json:"size"`
	ExpiresAt time.Time     `json:"expires_at,omitzero"`
	TTL       time.Duration `json:"ttl_ns"`
}

// Stats captures a snapshot of store memory and operation counters.
type Stats struct {
	Keys        int    `json:"keys"`
	ApproxBytes int64  `json:"approx_bytes"`
	MaxBytes    int64  `json:"max_bytes"`
	Shards      int    `json:"shards"`
	Hits        uint64 `json:"hits"`
	Misses      uint64 `json:"misses"`
	Sets        uint64 `json:"sets"`
	Deletes     uint64 `json:"deletes"`
	Evictions   uint64 `json:"evictions"`
}

// Option customizes Store construction.
type Option func(*Store)

// WithShards sets the number of lock shards (rounded up to a power of two).
func WithShards(n int) Option {
	return func(s *Store) {
		if n > 0 {
			s.shardCount = nextPow2(n)
		}
	}
}

// WithMaxBytes caps approximate key+value memory across the store (0 = unlimited).
// When exceeded, least-recently-used keys inside the target shard are evicted.
func WithMaxBytes(n int64) Option {
	return func(s *Store) {
		if n >= 0 {
			s.maxBytes = n
		}
	}
}

// WithWAL attaches a write-ahead log for durable persistence and replay.
func WithWAL(w *WAL) Option {
	return func(s *Store) {
		s.wal = w
	}
}

type entry struct {
	key       string
	value     []byte
	expiresAt time.Time // zero value means no expiry
}

func (e entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && now.After(e.expiresAt)
}

func (e entry) size() int64 {
	return int64(len(e.key) + len(e.value))
}

type shard struct {
	mu       sync.RWMutex
	data     map[string]*list.Element
	lru      *list.List
	bytes    int64
	maxBytes int64
}

func newShard(maxBytes int64) *shard {
	return &shard{
		data:     make(map[string]*list.Element),
		lru:      list.New(),
		maxBytes: maxBytes,
	}
}

// Store is a concurrency-safe, sharded in-memory key-value store with
// optional LRU memory bounds and write-ahead log durability.
//
// Lock ordering (to prevent deadlocks): walGate -> shard.mu -> wal.mu.
type Store struct {
	shardCount int
	mask       uint64
	shards     []*shard
	maxBytes   int64

	walGate sync.RWMutex
	wal     *WAL

	hits      atomic.Uint64
	misses    atomic.Uint64
	sets      atomic.Uint64
	deletes   atomic.Uint64
	evictions atomic.Uint64
}

// NewStore creates a Store with the given options.
// If a WAL is attached, call ReplayWAL before serving traffic.
func NewStore(opts ...Option) *Store {
	s := &Store{
		shardCount: DefaultShards,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.mask = uint64(s.shardCount - 1)
	s.shards = make([]*shard, s.shardCount)

	var perShardMax int64
	if s.maxBytes > 0 {
		perShardMax = s.maxBytes / int64(s.shardCount)
		if perShardMax < 1 {
			perShardMax = 1
		}
	}
	for i := range s.shards {
		s.shards[i] = newShard(perShardMax)
	}
	return s
}

func (s *Store) shardFor(key string) *shard {
	return s.shards[fnv1a64(key)&s.mask]
}

// ReplayWAL restores all valid persisted records from the attached WAL.
// Records already expired at replay time are skipped.
func (s *Store) ReplayWAL() (ReplayResult, error) {
	if s.wal == nil {
		return ReplayResult{}, nil
	}
	now := time.Now()
	return s.wal.Replay(func(rec walRecord) error {
		switch rec.op {
		case opSet:
			if !rec.expiresAt.IsZero() && now.After(rec.expiresAt) {
				s.deleteNoWAL(rec.key)
				return nil
			}
			return s.setNoWAL(rec.key, rec.value, rec.expiresAt)
		case opDelete:
			s.deleteNoWAL(rec.key)
			return nil
		default:
			return fmt.Errorf("unknown WAL op: %d", rec.op)
		}
	})
}

// Close closes the attached WAL, if any.
func (s *Store) Close() error {
	if s.wal == nil {
		return nil
	}
	return s.wal.Close()
}

// Set stores a COPY of value so caller mutations to the slice later
// cannot corrupt internal state (shared backing array protection).
func (s *Store) Set(key string, value []byte, ttl time.Duration) error {
	if key == "" {
		return &InvalidArgError{Command: "SET", Reason: "key cannot be empty"}
	}
	if ttl < 0 {
		return &InvalidArgError{Command: "SET", Reason: "ttl cannot be negative"}
	}
	if s.maxBytes > 0 && int64(len(key)+len(value)) > s.maxBytes {
		return &InvalidArgError{Command: "SET", Reason: "entry exceeds maxmemory"}
	}

	var exp time.Time
	if ttl > 0 {
		exp = time.Now().Add(ttl)
	}
	copied := slices.Clone(value)

	s.walGate.RLock()
	sh := s.shardFor(key)
	sh.mu.Lock()
	if s.wal != nil {
		if err := s.wal.AppendSet(key, copied, exp); err != nil {
			sh.mu.Unlock()
			s.walGate.RUnlock()
			return err
		}
	}
	s.putLocked(sh, key, copied, exp)
	sh.mu.Unlock()
	s.walGate.RUnlock()

	s.sets.Add(1)
	return nil
}

// SetNX sets key only if it does not currently exist (or has expired).
func (s *Store) SetNX(key string, value []byte, ttl time.Duration) (bool, error) {
	if key == "" {
		return false, &InvalidArgError{Command: "SETNX", Reason: "key cannot be empty"}
	}
	if ttl < 0 {
		return false, &InvalidArgError{Command: "SETNX", Reason: "ttl cannot be negative"}
	}
	if s.maxBytes > 0 && int64(len(key)+len(value)) > s.maxBytes {
		return false, &InvalidArgError{Command: "SETNX", Reason: "entry exceeds maxmemory"}
	}

	var exp time.Time
	now := time.Now()
	if ttl > 0 {
		exp = now.Add(ttl)
	}
	copied := slices.Clone(value)

	s.walGate.RLock()
	sh := s.shardFor(key)
	sh.mu.Lock()
	if elem, ok := sh.data[key]; ok {
		e := elem.Value.(*entry)
		if !e.expired(now) {
			sh.mu.Unlock()
			s.walGate.RUnlock()
			return false, nil
		}
		s.removeElemLocked(sh, elem)
	}
	if s.wal != nil {
		if err := s.wal.AppendSet(key, copied, exp); err != nil {
			sh.mu.Unlock()
			s.walGate.RUnlock()
			return false, err
		}
	}
	s.putLocked(sh, key, copied, exp)
	sh.mu.Unlock()
	s.walGate.RUnlock()

	s.sets.Add(1)
	return true, nil
}

// Get returns a COPY of the stored value or ErrNotFound.
func (s *Store) Get(key string) ([]byte, error) {
	sh := s.shardFor(key)
	now := time.Now()

	// Fast path: when LRU eviction is disabled, reads never mutate the list
	// and can run concurrently under RLock().
	if sh.maxBytes == 0 {
		sh.mu.RLock()
		elem, ok := sh.data[key]
		if !ok {
			sh.mu.RUnlock()
			s.misses.Add(1)
			return nil, ErrNotFound
		}
		e := elem.Value.(*entry)
		if e.expired(now) {
			sh.mu.RUnlock()
			// Lazy eviction under a write lock.
			sh.mu.Lock()
			if cur, stillThere := sh.data[key]; stillThere && cur.Value.(*entry).expired(time.Now()) {
				s.removeElemLocked(sh, cur)
			}
			sh.mu.Unlock()
			s.misses.Add(1)
			return nil, ErrNotFound
		}
		val := slices.Clone(e.value)
		sh.mu.RUnlock()
		s.hits.Add(1)
		return val, nil
	}

	// LRU path: MoveToFront mutates the doubly linked list, so hold Lock().
	sh.mu.Lock()
	elem, ok := sh.data[key]
	if !ok {
		sh.mu.Unlock()
		s.misses.Add(1)
		return nil, ErrNotFound
	}
	e := elem.Value.(*entry)
	if e.expired(now) {
		s.removeElemLocked(sh, elem)
		sh.mu.Unlock()
		s.misses.Add(1)
		return nil, ErrNotFound
	}
	sh.lru.MoveToFront(elem)
	val := slices.Clone(e.value)
	sh.mu.Unlock()
	s.hits.Add(1)
	return val, nil
}

// Delete removes key and reports whether it existed.
func (s *Store) Delete(key string) bool {
	s.walGate.RLock()
	sh := s.shardFor(key)
	sh.mu.Lock()
	elem, existed := sh.data[key]
	if !existed {
		sh.mu.Unlock()
		s.walGate.RUnlock()
		return false
	}
	if s.wal != nil {
		if err := s.wal.AppendDelete(key); err != nil {
			sh.mu.Unlock()
			s.walGate.RUnlock()
			return false
		}
	}
	s.removeElemLocked(sh, elem)
	sh.mu.Unlock()
	s.walGate.RUnlock()

	s.deletes.Add(1)
	return true
}

// Incr atomically increments an integer key by 1, preserving any existing TTL.
// Missing or expired keys start from 0 and become 1.
func (s *Store) Incr(key string) (int64, error) {
	if key == "" {
		return 0, &InvalidArgError{Command: "INCR", Reason: "key cannot be empty"}
	}

	now := time.Now()
	s.walGate.RLock()
	sh := s.shardFor(key)
	sh.mu.Lock()

	var cur int64
	var exp time.Time
	if elem, ok := sh.data[key]; ok {
		e := elem.Value.(*entry)
		if !e.expired(now) {
			parsed, err := strconv.ParseInt(string(e.value), 10, 64)
			if err != nil {
				sh.mu.Unlock()
				s.walGate.RUnlock()
				return 0, &InvalidArgError{Command: "INCR", Reason: "value is not an integer"}
			}
			cur = parsed
			exp = e.expiresAt
		}
	}
	next := cur + 1
	val := []byte(strconv.FormatInt(next, 10))
	if s.maxBytes > 0 && int64(len(key)+len(val)) > s.maxBytes {
		sh.mu.Unlock()
		s.walGate.RUnlock()
		return 0, &InvalidArgError{Command: "INCR", Reason: "entry exceeds maxmemory"}
	}
	if s.wal != nil {
		if err := s.wal.AppendSet(key, val, exp); err != nil {
			sh.mu.Unlock()
			s.walGate.RUnlock()
			return 0, err
		}
	}
	s.putLocked(sh, key, val, exp)
	sh.mu.Unlock()
	s.walGate.RUnlock()

	s.sets.Add(1)
	return next, nil
}

// Expire sets a TTL on an existing key. Passing ttl <= 0 deletes it immediately.
func (s *Store) Expire(key string, ttl time.Duration) (bool, error) {
	if key == "" {
		return false, &InvalidArgError{Command: "EXPIRE", Reason: "key cannot be empty"}
	}
	now := time.Now()

	s.walGate.RLock()
	sh := s.shardFor(key)
	sh.mu.Lock()
	elem, ok := sh.data[key]
	if !ok {
		sh.mu.Unlock()
		s.walGate.RUnlock()
		return false, nil
	}
	e := elem.Value.(*entry)
	if e.expired(now) {
		s.removeElemLocked(sh, elem)
		sh.mu.Unlock()
		s.walGate.RUnlock()
		return false, nil
	}
	if ttl <= 0 {
		if s.wal != nil {
			if err := s.wal.AppendDelete(key); err != nil {
				sh.mu.Unlock()
				s.walGate.RUnlock()
				return false, err
			}
		}
		s.removeElemLocked(sh, elem)
		sh.mu.Unlock()
		s.walGate.RUnlock()
		s.deletes.Add(1)
		return true, nil
	}

	exp := now.Add(ttl)
	if s.wal != nil {
		if err := s.wal.AppendSet(key, e.value, exp); err != nil {
			sh.mu.Unlock()
			s.walGate.RUnlock()
			return false, err
		}
	}
	e.expiresAt = exp
	sh.mu.Unlock()
	s.walGate.RUnlock()
	return true, nil
}

// TTL returns remaining whole seconds (rounded up) using Redis conventions:
// -2 if the key is missing/expired, -1 if the key has no expiry, >=0 otherwise.
func (s *Store) TTL(key string) int64 {
	sh := s.shardFor(key)
	now := time.Now()
	sh.mu.RLock()
	elem, ok := sh.data[key]
	if !ok {
		sh.mu.RUnlock()
		return -2
	}
	e := elem.Value.(*entry)
	if e.expired(now) {
		sh.mu.RUnlock()
		return -2
	}
	exp := e.expiresAt
	sh.mu.RUnlock()

	if exp.IsZero() {
		return -1
	}
	rem := exp.Sub(now)
	if rem <= 0 {
		return -2
	}
	return int64((rem + time.Second - 1) / time.Second)
}

// Keys returns all non-expired keys in sorted order.
// Map iteration order in Go is intentionally randomized on every run.
func (s *Store) Keys() []string {
	now := time.Now()
	var out []string
	for _, sh := range s.shards {
		sh.mu.RLock()
		for k, elem := range sh.data {
			if !elem.Value.(*entry).expired(now) {
				out = append(out, k)
			}
		}
		sh.mu.RUnlock()
	}
	slices.Sort(out)
	return out
}

// Scan returns sorted metadata for up to limit live keys (0 = all).
func (s *Store) Scan(limit int) []KeyInfo {
	now := time.Now()
	var out []KeyInfo
	for _, sh := range s.shards {
		sh.mu.RLock()
		for _, elem := range sh.data {
			e := elem.Value.(*entry)
			if e.expired(now) {
				continue
			}
			var ttl time.Duration
			if !e.expiresAt.IsZero() {
				ttl = e.expiresAt.Sub(now)
			}
			out = append(out, KeyInfo{
				Key:       e.key,
				Size:      len(e.value),
				ExpiresAt: e.expiresAt,
				TTL:       ttl,
			})
		}
		sh.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b KeyInfo) int {
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
	if limit > 0 && len(out) > limit {
		return out[:limit]
	}
	return out
}

// Len returns the raw entry count across all shards (including not-yet-reaped expired entries).
func (s *Store) Len() int {
	total := 0
	for _, sh := range s.shards {
		sh.mu.RLock()
		total += len(sh.data)
		sh.mu.RUnlock()
	}
	return total
}

// Stats returns a point-in-time snapshot of store metrics.
func (s *Store) Stats() Stats {
	var keys int
	var bytes int64
	for _, sh := range s.shards {
		sh.mu.RLock()
		keys += len(sh.data)
		bytes += sh.bytes
		sh.mu.RUnlock()
	}
	return Stats{
		Keys:        keys,
		ApproxBytes: bytes,
		MaxBytes:    s.maxBytes,
		Shards:      s.shardCount,
		Hits:        s.hits.Load(),
		Misses:      s.misses.Load(),
		Sets:        s.sets.Load(),
		Deletes:     s.deletes.Load(),
		Evictions:   s.evictions.Load(),
	}
}

// Compact atomically rewrites the attached WAL with only live, non-expired entries.
// Reads continue without blocking while compaction snapshots and replaces the file.
func (s *Store) Compact() error {
	if s.wal == nil {
		return nil
	}
	now := time.Now()
	s.walGate.Lock()
	defer s.walGate.Unlock()

	var snapshot []walRecord
	for _, sh := range s.shards {
		sh.mu.RLock()
		for _, elem := range sh.data {
			e := elem.Value.(*entry)
			if e.expired(now) {
				continue
			}
			snapshot = append(snapshot, walRecord{
				op:        opSet,
				key:       e.key,
				value:     slices.Clone(e.value),
				expiresAt: e.expiresAt,
			})
		}
		sh.mu.RUnlock()
	}
	return s.wal.Rewrite(snapshot)
}

// RunReaper periodically deletes expired keys until ctx is cancelled.
// Always tie background goroutines to a context so they can't leak.
func (s *Store) RunReaper(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			for _, sh := range s.shards {
				sh.mu.Lock()
				for _, elem := range sh.data {
					if elem.Value.(*entry).expired(now) {
						s.removeElemLocked(sh, elem)
					}
				}
				sh.mu.Unlock()
			}
		}
	}
}

func (s *Store) setNoWAL(key string, value []byte, expiresAt time.Time) error {
	sh := s.shardFor(key)
	sh.mu.Lock()
	s.putLocked(sh, key, slices.Clone(value), expiresAt)
	sh.mu.Unlock()
	return nil
}

func (s *Store) deleteNoWAL(key string) {
	sh := s.shardFor(key)
	sh.mu.Lock()
	if elem, ok := sh.data[key]; ok {
		s.removeElemLocked(sh, elem)
	}
	sh.mu.Unlock()
}

func (s *Store) putLocked(sh *shard, key string, value []byte, exp time.Time) {
	if elem, ok := sh.data[key]; ok {
		e := elem.Value.(*entry)
		sh.bytes -= e.size()
		e.value = value
		e.expiresAt = exp
		sh.bytes += e.size()
		sh.lru.MoveToFront(elem)
	} else {
		e := &entry{key: key, value: value, expiresAt: exp}
		elem := sh.lru.PushFront(e)
		sh.data[key] = elem
		sh.bytes += e.size()
	}
	s.evictLocked(sh)
}

func (s *Store) removeElemLocked(sh *shard, elem *list.Element) {
	e := elem.Value.(*entry)
	delete(sh.data, e.key)
	sh.lru.Remove(elem)
	sh.bytes -= e.size()
}

func (s *Store) evictLocked(sh *shard) {
	if sh.maxBytes <= 0 {
		return
	}
	now := time.Now()
	// First drop expired tail entries, then evict LRU while keeping at least the newest item.
	for sh.bytes > sh.maxBytes && sh.lru.Len() > 1 {
		tail := sh.lru.Back()
		if tail == nil {
			return
		}
		wasExpired := tail.Value.(*entry).expired(now)
		s.removeElemLocked(sh, tail)
		if !wasExpired {
			s.evictions.Add(1)
		}
	}
}

func fnv1a64(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}
