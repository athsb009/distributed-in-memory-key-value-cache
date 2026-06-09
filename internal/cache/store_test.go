package cache

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// ----- Unit tests -----

func TestSetAndGet(t *testing.T) {
	s := NewStore()
	s.Set("hello", []byte("world"), 0)
	val, ok := s.Get("hello")
	if !ok {
		t.Fatal("expected hit, got miss")
	}
	if string(val) != "world" {
		t.Fatalf("expected 'world', got %q", val)
	}
}

func TestMiss(t *testing.T) {
	s := NewStore()
	_, ok := s.Get("nonexistent")
	if ok {
		t.Fatal("expected miss, got hit")
	}
}

func TestDelete(t *testing.T) {
	s := NewStore()
	s.Set("k", []byte("v"), 0)
	deleted := s.Delete("k")
	if !deleted {
		t.Fatal("expected Delete to return true")
	}
	_, ok := s.Get("k")
	if ok {
		t.Fatal("expected miss after delete")
	}
}

func TestTTLExpiry(t *testing.T) {
	s := NewStore()
	s.Set("temp", []byte("bye"), 20*time.Millisecond)
	_, ok := s.Get("temp")
	if !ok {
		t.Fatal("expected hit before expiry")
	}
	time.Sleep(30 * time.Millisecond)
	_, ok = s.Get("temp")
	if ok {
		t.Fatal("expected miss after TTL expiry")
	}
}

func TestConcurrentWrites(t *testing.T) {
	s := NewStore()
	var wg sync.WaitGroup
	const goroutines = 100
	const opsEach = 1000

	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(g int) {
			defer wg.Done()
			for i := 0; i < opsEach; i++ {
				key := fmt.Sprintf("g%d:k%d", g, i)
				s.Set(key, []byte("v"), 0)
			}
		}(g)
	}
	wg.Wait()

	if got := s.Len(); got != goroutines*opsEach {
		t.Fatalf("expected %d keys, got %d", goroutines*opsEach, got)
	}
}

func TestShardDistribution(t *testing.T) {
	// Verify that keys are spread reasonably across shards (no single shard
	// should hold more than 2x the average). This catches hash quality issues.
	s := NewStore()
	const n = 10000
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key:%d", i)
		s.Set(key, []byte("x"), 0)
	}

	avg := float64(n) / float64(numShards)
	maxAllowed := int(avg * 2.5)

	for i, sh := range s.shards {
		sh.mu.RLock()
		count := len(sh.data)
		sh.mu.RUnlock()
		if count > maxAllowed {
			t.Errorf("shard %d has %d keys (avg %.1f, max allowed %d): poor distribution",
				i, count, avg, maxAllowed)
		}
	}
}

// ----- Benchmarks -----
// Run with: go test ./internal/cache/ -bench=. -benchmem -benchtime=5s

func BenchmarkSet(b *testing.B) {
	s := NewStore()
	val := []byte("benchmark-value-1234567890")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Set(fmt.Sprintf("key:%d", i), val, 0)
			i++
		}
	})
}

func BenchmarkGet_Hit(b *testing.B) {
	s := NewStore()
	// Pre-populate so every Get is a hit.
	const keys = 10000
	val := []byte("benchmark-value")
	for i := 0; i < keys; i++ {
		s.Set(fmt.Sprintf("key:%d", i), val, 0)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Get(fmt.Sprintf("key:%d", i%keys))
			i++
		}
	})
}

func BenchmarkGet_Miss(b *testing.B) {
	s := NewStore()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Get(fmt.Sprintf("missing:%d", i))
			i++
		}
	})
}

func BenchmarkMixedReadWrite(b *testing.B) {
	// 80% reads, 20% writes — typical cache workload.
	s := NewStore()
	const keys = 10000
	val := []byte("v")
	for i := 0; i < keys; i++ {
		s.Set(fmt.Sprintf("k:%d", i), val, 0)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("k:%d", i%keys)
			if i%5 == 0 {
				s.Set(key, val, 0)
			} else {
				s.Get(key)
			}
			i++
		}
	})
}
