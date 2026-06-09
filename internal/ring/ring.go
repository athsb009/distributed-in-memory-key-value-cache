// Package ring implements a consistent hash ring with virtual nodes.
//
// Design:
//   - Each physical node is represented by V virtual nodes (default 150).
//   - Virtual node positions are computed by hashing "<nodeID>:<i>" for i in [0, V).
//   - Positions are stored in a sorted slice; key lookup is a binary search.
//   - All mutations are protected by a sync.RWMutex so the ring is safe for
//     concurrent use from many goroutines.
//
// Complexity:
//   - Lookup : O(log V*N)  — binary search over sorted positions
//   - Add    : O(V log V*N) — insert V positions + re-sort
//   - Remove : O(V*N)       — linear scan to filter out the node's vnodes
package ring

import (
	"fmt"
	"sort"
	"sync"
)

const DefaultVNodes = 150

// vnode is one slot on the ring.
type vnode struct {
	pos    uint32 // position on the ring [0, 2^32)
	nodeID string // which physical node owns this slot
}

// Ring is a consistent hash ring.
type Ring struct {
	mu      sync.RWMutex
	vnodes  []vnode // sorted by pos
	nodes   map[string]struct{}
	vnodesN int // virtual nodes per physical node
}

// New creates an empty ring.
func New(vnodesPerNode int) *Ring {
	if vnodesPerNode <= 0 {
		vnodesPerNode = DefaultVNodes
	}
	return &Ring{
		nodes:   make(map[string]struct{}),
		vnodesN: vnodesPerNode,
	}
}

// Add registers a new physical node on the ring.
// Calling Add with an already-present nodeID is a no-op.
func (r *Ring) Add(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[nodeID]; exists {
		return
	}
	r.nodes[nodeID] = struct{}{}

	for i := 0; i < r.vnodesN; i++ {
		key := fmt.Sprintf("%s:%d", nodeID, i)
		pos := fnv1a32(key)
		r.vnodes = append(r.vnodes, vnode{pos: pos, nodeID: nodeID})
	}

	sort.Slice(r.vnodes, func(i, j int) bool {
		return r.vnodes[i].pos < r.vnodes[j].pos
	})
}

// Remove deregisters a physical node and all its virtual nodes.
// Calling Remove with an unknown nodeID is a no-op.
func (r *Ring) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[nodeID]; !exists {
		return
	}
	delete(r.nodes, nodeID)

	// Filter out all vnodes belonging to this node.
	kept := r.vnodes[:0]
	for _, v := range r.vnodes {
		if v.nodeID != nodeID {
			kept = append(kept, v)
		}
	}
	r.vnodes = kept
}

// Get returns the nodeID responsible for key.
// It walks clockwise from hash(key) and returns the first node it hits.
// Returns "" if the ring is empty.
func (r *Ring) Get(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.vnodes) == 0 {
		return ""
	}

	pos := fnv1a32(key)

	// Binary search for the first vnode whose position >= pos.
	idx := sort.Search(len(r.vnodes), func(i int) bool {
		return r.vnodes[i].pos >= pos
	})

	// If we fell off the end, wrap around to the first vnode (clockwise).
	if idx == len(r.vnodes) {
		idx = 0
	}

	return r.vnodes[idx].nodeID
}

// GetN returns up to n distinct physical nodes responsible for key,
// walking clockwise from the primary node. The first entry is the primary
// (same as Get). If n exceeds the number of nodes, all nodes are returned.
func (r *Ring) GetN(key string, n int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.vnodes) == 0 || n <= 0 {
		return nil
	}

	pos := fnv1a32(key)
	idx := sort.Search(len(r.vnodes), func(i int) bool {
		return r.vnodes[i].pos >= pos
	})
	if idx == len(r.vnodes) {
		idx = 0
	}

	seen := make(map[string]struct{})
	out := make([]string, 0, n)
	for i := 0; i < len(r.vnodes) && len(out) < n; i++ {
		nodeID := r.vnodes[(idx+i)%len(r.vnodes)].nodeID
		if _, ok := seen[nodeID]; ok {
			continue
		}
		seen[nodeID] = struct{}{}
		out = append(out, nodeID)
	}
	return out
}

// Nodes returns the current set of physical node IDs (order not guaranteed).
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.nodes))
	for id := range r.nodes {
		out = append(out, id)
	}
	return out
}

// Len returns the number of physical nodes on the ring.
func (r *Ring) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes)
}

// Distribution returns how many keys (out of the provided list) each node owns.
// Useful for measuring balance.
func (r *Ring) Distribution(keys []string) map[string]int {
	counts := make(map[string]int)
	for _, k := range keys {
		node := r.Get(k)
		counts[node]++
	}
	return counts
}

// fnv1a32 hashes s to a uint32 using FNV-1a.
// Same algorithm as the store's shard router — keeps hashing consistent
// across the codebase without importing a shared package.
func fnv1a32(s string) uint32 {
	const (
		offset32 uint32 = 2166136261
		prime32  uint32 = 16777619
	)
	h := offset32
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}