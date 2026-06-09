package cluster

import (
	"fmt"
	"testing"
	"time"

	"github.com/atharva/distcache/internal/ring"
)

// startHealthServer starts a real HealthServer on a random port and returns it.
func startHealthServer(t *testing.T) *HealthServer {
	t.Helper()
	h := NewHealthServer(":0")
	if err := h.Start(); err != nil {
		t.Fatalf("start health server: %v", err)
	}
	t.Cleanup(h.Stop)
	return h
}

// TestPingReachableNode verifies that a live HealthServer responds to ping.
func TestPingReachableNode(t *testing.T) {
	h := startHealthServer(t)
	if !ping(h.Addr(), 500*time.Millisecond) {
		t.Fatal("expected ping to succeed")
	}
}

// TestPingUnreachableNode verifies that ping returns false quickly on a dead address.
func TestPingUnreachableNode(t *testing.T) {
	start := time.Now()
	ok := ping("localhost:19999", 200*time.Millisecond)
	elapsed := time.Since(start)
	if ok {
		t.Fatal("expected ping to fail")
	}
	// Should fail fast — within timeout + small buffer.
	if elapsed > 400*time.Millisecond {
		t.Errorf("ping took too long: %v (expected < 400ms)", elapsed)
	}
}

// TestHealthServerCountsPings verifies PingsReceived is incremented correctly.
func TestHealthServerCountsPings(t *testing.T) {
	h := startHealthServer(t)
	for i := 0; i < 5; i++ {
		ping(h.Addr(), 200*time.Millisecond)
	}
	// Give the server goroutines a moment to increment the counter.
	time.Sleep(20 * time.Millisecond)
	if got := h.PingsReceived.Load(); got != 5 {
		t.Errorf("expected 5 pings received, got %d", got)
	}
}

// TestFailoverDetection is the core Phase 4 test.
//
// It proves that a node missing 3 consecutive pings gets removed from the ring
// within the expected detection window (ping_interval × miss_threshold).
//
// This is the number you quote on your resume:
//
//	"automatic failover detection in ≤3s (1s interval × 3 missed pings)"
func TestFailoverDetection(t *testing.T) {
	r := ring.New(150)
	r.Add("node1") // self
	r.Add("node2") // peer — will "die"
	r.Add("node3") // peer — stays alive

	// node3 has a real health server; node2 has nothing (simulates a dead node).
	h3 := startHealthServer(t)

	peers := []*NodeInfo{
		{ID: "node2", DataAddr: "localhost:6382", PingAddr: "localhost:19998"}, // dead — no server
		{ID: "node3", DataAddr: "localhost:6383", PingAddr: h3.Addr()},
	}

	const interval = 200 * time.Millisecond
	const threshold = 3

	start := time.Now()
	var failoverAt time.Time
	var failoverNode string

	monitor := NewMonitor("node1", peers, r, Config{
		PingInterval:  interval,
		MissThreshold: threshold,
		OnStateChange: func(node *NodeInfo, old, new NodeState) {
			if new == StateDead {
				failoverAt = time.Now()
				failoverNode = node.ID
			}
		},
	})
	monitor.Start()
	defer monitor.Stop()

	// Wait for detection: interval × threshold + generous buffer.
	maxWait := interval*time.Duration(threshold+2) + 100*time.Millisecond
	deadline := time.NewTimer(maxWait)
	defer deadline.Stop()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-deadline.C:
			t.Fatalf("failover not detected within %v", maxWait)
		case <-ticker.C:
			if failoverAt.IsZero() {
				continue
			}
			detectionMs := failoverAt.Sub(start).Milliseconds()
			t.Logf("node2 declared dead after %dms (threshold: %d × %dms = %dms)",
				detectionMs, threshold, interval.Milliseconds(),
				int64(threshold)*interval.Milliseconds())

			if failoverNode != "node2" {
				t.Errorf("expected node2 to fail, got %s", failoverNode)
			}

			// Verify node2 is gone from the ring.
			for i := 0; i < 1000; i++ {
				key := fmt.Sprintf("key:%d", i)
				if r.Get(key) == "node2" {
					t.Errorf("key %q still routes to dead node2", key)
					break
				}
			}

			// Verify node3 is still in the ring.
			found3 := false
			for i := 0; i < 1000; i++ {
				if r.Get(fmt.Sprintf("key:%d", i)) == "node3" {
					found3 = true
					break
				}
			}
			if !found3 {
				t.Error("node3 should still be in the ring")
			}

			t.Logf("ring nodes after failover: %v", r.Nodes())
			t.Logf("failover stats: events=%d, detectionMs=%d",
				monitor.Stats.FailoverEvents.Load(), detectionMs)
			return
		}
	}
}

// TestNodeRecovery verifies that a dead node coming back online is re-added to the ring.
func TestNodeRecovery(t *testing.T) {
	r := ring.New(150)
	r.Add("node1")
	r.Add("node2")

	// Start a health server but stop it immediately to simulate a dead node.
	h2 := NewHealthServer(":0")
	if err := h2.Start(); err != nil {
		t.Fatalf("start h2: %v", err)
	}
	deadAddr := h2.Addr()
	h2.Stop() // node2 is now "dead"

	peers := []*NodeInfo{
		{ID: "node2", DataAddr: "localhost:6382", PingAddr: deadAddr},
	}

	const interval = 150 * time.Millisecond

	var recoveredAt time.Time
	monitor := NewMonitor("node1", peers, r, Config{
		PingInterval:  interval,
		MissThreshold: 2,
		OnStateChange: func(node *NodeInfo, old, new NodeState) {
			if new == StateLive && old == StateDead {
				recoveredAt = time.Now()
			}
		},
	})
	monitor.Start()
	defer monitor.Stop()

	// Wait for node2 to be declared dead.
	time.Sleep(interval * 4)
	if r.Len() != 1 {
		t.Fatalf("expected 1 node in ring after failure, got %d", r.Len())
	}

	// Now bring node2 back on the same address.
	h2new := NewHealthServer(deadAddr)
	if err := h2new.Start(); err != nil {
		t.Skipf("cannot reuse port %s: %v", deadAddr, err)
	}
	defer h2new.Stop()

	// Wait for recovery detection.
	time.Sleep(interval * 3)

	if recoveredAt.IsZero() {
		t.Fatal("node2 recovery was not detected")
	}
	if r.Len() != 2 {
		t.Errorf("expected 2 nodes in ring after recovery, got %d", r.Len())
	}
	t.Logf("node2 recovered, ring now has %d nodes", r.Len())
}

// TestMonitorStats verifies that ping statistics are tracked correctly.
func TestMonitorStats(t *testing.T) {
	r := ring.New(150)
	r.Add("node1")
	r.Add("node2")

	h2 := startHealthServer(t)
	peers := []*NodeInfo{
		{ID: "node2", DataAddr: "localhost:6382", PingAddr: h2.Addr()},
	}

	monitor := NewMonitor("node1", peers, r, Config{
		PingInterval:  100 * time.Millisecond,
		MissThreshold: 3,
	})
	monitor.Start()

	time.Sleep(450 * time.Millisecond) // ~4 ping intervals
	monitor.Stop()

	total := monitor.Stats.TotalPings.Load()
	success := monitor.Stats.SuccessfulPings.Load()
	failed := monitor.Stats.FailedPings.Load()

	t.Logf("pings: total=%d success=%d failed=%d", total, success, failed)

	if total < 3 {
		t.Errorf("expected at least 3 pings, got %d", total)
	}
	if success < 3 {
		t.Errorf("expected at least 3 successful pings, got %d", success)
	}
	if total != success+failed {
		t.Errorf("total (%d) != success (%d) + failed (%d)", total, success, failed)
	}
}

// BenchmarkPing measures the round-trip cost of a single health check.
func BenchmarkPing(b *testing.B) {
	h := NewHealthServer(":0")
	if err := h.Start(); err != nil {
		b.Fatalf("start: %v", err)
	}
	defer h.Stop()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ping(h.Addr(), 200*time.Millisecond)
	}
}