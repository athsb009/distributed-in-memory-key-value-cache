package ring

import (
	"fmt"
	"math"
	"sort"
	"testing"
)

// TestBasicRouting verifies that Get returns a node and is deterministic.
func TestBasicRouting(t *testing.T) {
	r := New(150)
	r.Add("node1")
	r.Add("node2")
	r.Add("node3")

	key := "user:42"
	first := r.Get(key)
	if first == "" {
		t.Fatal("Get returned empty string")
	}
	// Deterministic: same key always routes to the same node.
	for i := 0; i < 100; i++ {
		if got := r.Get(key); got != first {
			t.Fatalf("Get is not deterministic: got %q then %q", first, got)
		}
	}
}

// TestEmptyRing verifies Get returns "" on an empty ring.
func TestEmptyRing(t *testing.T) {
	r := New(150)
	if got := r.Get("anykey"); got != "" {
		t.Fatalf("expected empty string, got %q", got)
	}
}

// TestRemoveNode verifies that after removal the node is never returned.
func TestRemoveNode(t *testing.T) {
	r := New(150)
	r.Add("node1")
	r.Add("node2")
	r.Add("node3")
	r.Remove("node2")

	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("key:%d", i)
		if got := r.Get(key); got == "node2" {
			t.Fatalf("removed node2 but key %q still routes there", key)
		}
	}
}

// TestAddIdempotent verifies adding the same node twice doesn't duplicate vnodes.
func TestAddIdempotent(t *testing.T) {
	r := New(150)
	r.Add("node1")
	r.Add("node1") // duplicate
	if got := len(r.vnodes); got != 150 {
		t.Fatalf("expected 150 vnodes, got %d", got)
	}
}

// TestVNodesSorted verifies the internal vnode slice stays sorted after adds.
func TestVNodesSorted(t *testing.T) {
	r := New(150)
	r.Add("node1")
	r.Add("node2")
	r.Add("node3")
	for i := 1; i < len(r.vnodes); i++ {
		if r.vnodes[i].pos < r.vnodes[i-1].pos {
			t.Fatalf("vnodes not sorted at index %d: %d < %d",
				i, r.vnodes[i].pos, r.vnodes[i-1].pos)
		}
	}
}

// TestKeyDistribution checks that no single node owns more than 2x its fair share.
// With 150 vnodes per node, real-world deviation is typically under 10%.
func TestKeyDistribution(t *testing.T) {
	r := New(150)
	nodes := []string{"node1", "node2", "node3", "node4"}
	for _, n := range nodes {
		r.Add(n)
	}

	const numKeys = 100_000
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%d", i)
	}

	dist := r.Distribution(keys)
	ideal := float64(numKeys) / float64(len(nodes))

	for node, count := range dist {
		deviation := math.Abs(float64(count)-ideal) / ideal * 100
		if deviation > 50 {
			t.Errorf("node %s owns %d keys (%.1f%% deviation from ideal %.0f)",
				node, count, deviation, ideal)
		}
		t.Logf("node %-8s owns %6d keys  (%.1f%% deviation)", node, count, deviation)
	}
}

// TestConsistentHashingMigration is THE key test for Phase 2.
//
// It proves that adding a node only moves ~1/N keys, not all of them.
// This is what makes consistent hashing worth using over naive modulo routing.
//
// Expected result:
//   - With consistent hashing: ~25% of keys move when adding a 4th node to 3
//   - With naive % routing:    ~75% of keys would move
func TestConsistentHashingMigration(t *testing.T) {
	const numKeys = 100_000

	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%d", i)
	}

	// Step 1: 3-node ring, record initial assignments.
	r := New(150)
	r.Add("node1")
	r.Add("node2")
	r.Add("node3")

	before := make(map[string]string, numKeys)
	for _, k := range keys {
		before[k] = r.Get(k)
	}

	// Step 2: add a 4th node.
	r.Add("node4")

	// Step 3: count how many keys moved.
	moved := 0
	for _, k := range keys {
		if r.Get(k) != before[k] {
			moved++
		}
	}

	pct := float64(moved) / float64(numKeys) * 100
	ideal := 100.0 / 4.0 // 25% — one node's fair share

	t.Logf("Keys moved after adding node4: %d / %d (%.1f%%)", moved, numKeys, pct)
	t.Logf("Ideal (1/N): %.1f%%", ideal)
	t.Logf("Naive modulo would move: ~75%%")

	// Allow up to 2x the ideal — in practice it's usually within 30% of ideal.
	if pct > ideal*2 {
		t.Errorf("too many keys moved: %.1f%% (expected ~%.1f%%)", pct, ideal)
	}
	if pct < ideal*0.5 {
		t.Errorf("suspiciously few keys moved: %.1f%% (expected ~%.1f%%)", pct, ideal)
	}
}

// TestNaiveVsConsistentMigration runs both approaches side by side so the
// difference is visible in test output. Not a pass/fail test — just a reporter.
func TestNaiveVsConsistentMigration(t *testing.T) {
	const numKeys = 100_000
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%d", i)
	}

	// --- Consistent hashing ---
	r := New(150)
	r.Add("node1"); r.Add("node2"); r.Add("node3")
	before := make(map[string]string, numKeys)
	for _, k := range keys {
		before[k] = r.Get(k)
	}
	r.Add("node4")
	consistentMoved := 0
	for _, k := range keys {
		if r.Get(k) != before[k] {
			consistentMoved++
		}
	}

	// --- Naive modulo hashing ---
	naiveBefore := make(map[string]int, numKeys)
	for _, k := range keys {
		naiveBefore[k] = int(fnv1a32(k)) % 3
	}
	naiveMoved := 0
	for _, k := range keys {
		if int(fnv1a32(k))%4 != naiveBefore[k] {
			naiveMoved++
		}
	}

	t.Logf("============================================")
	t.Logf("  Adding node 4 to a 3-node cluster")
	t.Logf("  Keys total: %d", numKeys)
	t.Logf("  Consistent hashing moved: %d (%.1f%%)",
		consistentMoved, float64(consistentMoved)/numKeys*100)
	t.Logf("  Naive modulo moved:       %d (%.1f%%)",
		naiveMoved, float64(naiveMoved)/numKeys*100)
	t.Logf("  Reduction in migrations:  %.1fx fewer",
		float64(naiveMoved)/float64(consistentMoved))
	t.Logf("============================================")
}

// BenchmarkGet measures ring lookup speed under concurrent load.
func BenchmarkGet(b *testing.B) {
	r := New(150)
	for i := 0; i < 10; i++ {
		r.Add(fmt.Sprintf("node%d", i))
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			r.Get(fmt.Sprintf("key:%d", i))
			i++
		}
	})
}

// BenchmarkAdd measures the cost of adding a new node (re-sort of vnodes).
func BenchmarkAdd(b *testing.B) {
	for n := 0; n < b.N; n++ {
		r := New(150)
		for i := 0; i < 10; i++ {
			r.Add(fmt.Sprintf("node%d", i))
		}
	}
}

// TestDistributionReport prints a visual distribution table — useful when
// tuning the vnodesPerNode constant. Run with -v to see output.
func TestDistributionReport(t *testing.T) {
	for _, vnodes := range []int{10, 50, 150} {
		r := New(vnodes)
		for i := 1; i <= 4; i++ {
			r.Add(fmt.Sprintf("node%d", i))
		}
		const numKeys = 100_000
		keys := make([]string, numKeys)
		for i := range keys {
			keys[i] = fmt.Sprintf("key:%d", i)
		}
		dist := r.Distribution(keys)

		counts := make([]int, 0, len(dist))
		for _, c := range dist {
			counts = append(counts, c)
		}
		sort.Ints(counts)

		ideal := float64(numKeys) / 4
		maxDev := math.Abs(float64(counts[len(counts)-1])-ideal) / ideal * 100
		minDev := math.Abs(float64(counts[0])-ideal) / ideal * 100

		t.Logf("vnodes=%3d  min=%d  max=%d  max_deviation=%.1f%%  min_deviation=%.1f%%",
			vnodes, counts[0], counts[len(counts)-1], maxDev, minDev)
	}
}