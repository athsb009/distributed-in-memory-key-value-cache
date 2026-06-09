// Package replication fans writes out to N replica nodes in parallel.
//
// Design:
//   - ReplicationClient is a thin TCP client that speaks the distcache
//     wire protocol. One client per remote node, connection pooled (single
//     persistent connection with reconnect on failure).
//   - ReplicaSet wraps the ring and a map of clients. On every write it
//     asks the ring for GetN(key, replicationFactor) nodes, skips the
//     local node, and fans the write out to the rest in parallel goroutines.
//   - Replication is semi-synchronous: we wait for all replicas to ACK
//     before returning. This gives strong consistency at the cost of latency.
//     A future option is fire-and-forget (async) for higher throughput.
//   - Replication lag is measured per-write and reported via Stats.
package replication

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Client is a persistent TCP connection to one remote cache node.
// It reconnects automatically on failure.
type Client struct {
	addr string
	mu   sync.Mutex
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func NewClient(addr string) *Client {
	return &Client{addr: addr}
}

// connect establishes (or re-establishes) the TCP connection.
// Must be called with c.mu held.
func (c *Client) connect() error {
	if c.conn != nil {
		c.conn.Close()
	}
	conn, err := net.DialTimeout("tcp", c.addr, 2*time.Second)
	if err != nil {
		c.conn = nil
		return fmt.Errorf("connect %s: %w", c.addr, err)
	}
	c.conn = conn
	c.r = bufio.NewReader(conn)
	c.w = bufio.NewWriter(conn)
	return nil
}

// Set sends a SET command to the remote node and waits for +OK.
func (c *Client) Set(key string, value []byte, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		if err := c.connect(); err != nil {
			return err
		}
	}

	ttlMs := int64(0)
	if ttl > 0 {
		ttlMs = ttl.Milliseconds()
	}

	if err := c.sendSet(key, value, ttlMs); err != nil {
		// Retry once after reconnect.
		if err2 := c.connect(); err2 != nil {
			return err2
		}
		if err := c.sendSet(key, value, ttlMs); err != nil {
			return err
		}
	}
	return c.expectOK()
}

func (c *Client) sendSet(key string, value []byte, ttlMs int64) error {
	fmt.Fprintf(c.w, "SET %s %d %d\r\n%s\r\n", key, ttlMs, len(value), value)
	return c.w.Flush()
}

// Delete sends a DEL command to the remote node.
func (c *Client) Delete(key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		if err := c.connect(); err != nil {
			return err
		}
	}

	fmt.Fprintf(c.w, "DEL %s\r\n", key)
	if err := c.w.Flush(); err != nil {
		if err2 := c.connect(); err2 != nil {
			return err2
		}
		fmt.Fprintf(c.w, "DEL %s\r\n", key)
		c.w.Flush()
	}
	return c.expectOK()
}

func (c *Client) expectOK() error {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	line = strings.TrimRight(line, "\r\n")
	if line != "+OK" {
		return fmt.Errorf("expected +OK, got %q", line)
	}
	return nil
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

// Stats holds replication metrics.
type Stats struct {
	Writes         atomic.Int64 // total replication writes attempted
	Failures       atomic.Int64 // writes that failed on at least one replica
	TotalLagUs     atomic.Int64 // cumulative lag in microseconds (divide by Writes for avg)
	MaxLagUs       atomic.Int64 // max single-write replication lag
}

func (s *Stats) RecordLag(d time.Duration) {
	us := d.Microseconds()
	s.TotalLagUs.Add(us)
	for {
		cur := s.MaxLagUs.Load()
		if us <= cur {
			break
		}
		if s.MaxLagUs.CompareAndSwap(cur, us) {
			break
		}
	}
}

func (s *Stats) AvgLagUs() float64 {
	w := s.Writes.Load()
	if w == 0 {
		return 0
	}
	return float64(s.TotalLagUs.Load()) / float64(w)
}

// ReplicaSet manages replication for a single node in the cluster.
// It knows which nodes are in the ring, which node is "self", and fans
// writes out to the correct replicas.
type ReplicaSet struct {
	selfID  string
	factor  int // replication factor N
	clients map[string]*Client
	mu      sync.RWMutex
	Stats   Stats
}

// NewReplicaSet creates a ReplicaSet for the given node.
// nodeAddrs maps nodeID -> TCP address for every node in the cluster.
// selfID is this node's ID (writes to self are skipped — the server handles those).
// factor is the replication factor (how many nodes total hold each key).
func NewReplicaSet(selfID string, factor int, nodeAddrs map[string]string) *ReplicaSet {
	rs := &ReplicaSet{
		selfID:  selfID,
		factor:  factor,
		clients: make(map[string]*Client),
	}
	for id, addr := range nodeAddrs {
		if id != selfID {
			rs.clients[id] = NewClient(addr)
		}
	}
	return rs
}

// Replicate fans a SET out to the replica nodes for key.
// replicas is the list returned by ring.GetN(key, factor) — the first entry
// is the primary (this node), the rest are replicas.
func (rs *ReplicaSet) Replicate(replicas []string, key string, value []byte, ttl time.Duration) error {
	start := time.Now()

	// Collect replica clients (skip self).
	rs.mu.RLock()
	targets := make([]*Client, 0, len(replicas)-1)
	for _, id := range replicas {
		if id == rs.selfID {
			continue
		}
		if c, ok := rs.clients[id]; ok {
			targets = append(targets, c)
		}
	}
	rs.mu.RUnlock()

	if len(targets) == 0 {
		return nil
	}

	// Fan out in parallel, collect errors.
	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	for i, c := range targets {
		wg.Add(1)
		go func(i int, c *Client) {
			defer wg.Done()
			errs[i] = c.Set(key, value, ttl)
		}(i, c)
	}
	wg.Wait()

	rs.Stats.Writes.Add(1)
	rs.Stats.RecordLag(time.Since(start))

	for _, err := range errs {
		if err != nil {
			rs.Stats.Failures.Add(1)
			return fmt.Errorf("replication error: %w", err)
		}
	}
	return nil
}

// ReplicateDelete fans a DEL out to replica nodes.
func (rs *ReplicaSet) ReplicateDelete(replicas []string, key string) error {
	rs.mu.RLock()
	targets := make([]*Client, 0, len(replicas)-1)
	for _, id := range replicas {
		if id == rs.selfID {
			continue
		}
		if c, ok := rs.clients[id]; ok {
			targets = append(targets, c)
		}
	}
	rs.mu.RUnlock()

	if len(targets) == 0 {
		return nil
	}

	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	for i, c := range targets {
		wg.Add(1)
		go func(i int, c *Client) {
			defer wg.Done()
			errs[i] = c.Delete(key)
		}(i, c)
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			rs.Stats.Failures.Add(1)
			return fmt.Errorf("replication delete error: %w", err)
		}
	}
	return nil
}

// Close shuts down all replica connections.
func (rs *ReplicaSet) Close() {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	for _, c := range rs.clients {
		c.Close()
	}
}