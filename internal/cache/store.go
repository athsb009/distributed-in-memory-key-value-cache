package cache

import (
	"sync"
	"time"
)

// entry holds a value and optional expiry.
type entry struct {
	value     []byte
	expiresAt time.Time // zero means no expiry
}

func (e entry) expired() bool {
	return !e.expiresAt.IsZero() && time.Now().After(e.expiresAt)
}

// Store is a concurrent in-memory key-value store.
// It uses a sharded RWMutex design to reduce lock contention:
// keys are distributed across N shards by hash, so writers
// on different shards never block each other.
const numShards = 256

type shard struct {
	mu   sync.RWMutex
	data map[string]entry
}

type Store struct {
	shards [numShards]*shard
}

func NewStore() *Store {
	s := &Store{}
	for i := range s.shards {
		s.shards[i] = &shard{data: make(map[string]entry)}
	}
	// Background goroutine to evict expired keys.
	go s.evictLoop()
	return s
}

// shardFor returns the shard responsible for key.
// FNV-1a is fast and has good distribution for short keys.
func (s *Store) shardFor(key string) *shard {
	h := fnv1a(key)
	return s.shards[h%numShards]
}

func fnv1a(key string) uint32 {
	const (
		offset32 uint32 = 2166136261
		prime32  uint32 = 16777619
	)
	h := offset32
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= prime32
	}
	return h
}

// Set stores key -> value. ttl=0 means no expiry.
func (s *Store) Set(key string, value []byte, ttl time.Duration) {
	sh := s.shardFor(key)
	e := entry{value: value}
	if ttl > 0 {
		e.expiresAt = time.Now().Add(ttl)
	}
	sh.mu.Lock()
	sh.data[key] = e
	sh.mu.Unlock()
}

// Get retrieves the value for key. Returns (nil, false) on miss or expiry.
func (s *Store) Get(key string) ([]byte, bool) {
	sh := s.shardFor(key)
	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()
	if !ok || e.expired() {
		return nil, false
	}
	return e.value, true
}

// Delete removes key. Returns true if the key existed.
func (s *Store) Delete(key string) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	_, ok := sh.data[key]
	if ok {
		delete(sh.data, key)
	}
	sh.mu.Unlock()
	return ok
}

// Len returns the total number of keys across all shards (including expired).
func (s *Store) Len() int {
	total := 0
	for _, sh := range s.shards {
		sh.mu.RLock()
		total += len(sh.data)
		sh.mu.RUnlock()
	}
	return total
}

// evictLoop scans all shards every 5 seconds and removes expired entries.
func (s *Store) evictLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		s.evictExpired()
	}
}

func (s *Store) evictExpired() {
	now := time.Now()
	for _, sh := range s.shards {
		sh.mu.Lock()
		for k, e := range sh.data {
			if !e.expiresAt.IsZero() && now.After(e.expiresAt) {
				delete(sh.data, k)
			}
		}
		sh.mu.Unlock()
	}
}
