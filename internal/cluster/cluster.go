// Package cluster implements heartbeat-based failure detection and automatic
// failover for a distcache cluster.
//
// Design:
//   - Every node runs a Monitor that pings all peer nodes once per second
//     over a lightweight TCP health endpoint (/ping → +PONG).
//   - A node that misses 3 consecutive pings is marked Dead and removed
//     from the consistent hash ring automatically.
//   - When a dead node recovers and responds again, it is marked Live and
//     re-added to the ring.
//   - All state transitions fire optional callbacks so the server layer can
//     log, alert, or trigger re-replication.
//
// Quantifiable metric:
//   - Failover detection time = ping interval × miss threshold = 1s × 3 = ≤3s
//     from last successful ping to ring removal.
//   - Measured and reported by Monitor.Stats.
//
// Health endpoint:
//   - Nodes expose a minimal TCP listener on a separate port (default: data
//     port + 1000, e.g. :7380 for a node on :6380).
//   - Protocol: send "PING\r\n", expect "+PONG\r\n". Nothing else on this port.
//     Keeping it separate from the data port means health checks never queue
//     behind heavy client traffic.
package cluster

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/atharva/distcache/internal/ring"
)

// NodeState represents the liveness of a peer node.
type NodeState int32

const (
	StateUnknown NodeState = iota
	StateLive
	StateDead
)

func (s NodeState) String() string {
	switch s {
	case StateLive:
		return "live"
	case StateDead:
		return "dead"
	default:
		return "unknown"
	}
}

// NodeInfo holds the address and current health state of one peer.
type NodeInfo struct {
	ID        string
	DataAddr  string // e.g. "localhost:6380" — the cache TCP port
	PingAddr  string // e.g. "localhost:7380" — the health check port
	state     atomic.Int32
	missCount atomic.Int32 // consecutive missed pings
}

func (n *NodeInfo) State() NodeState {
	return NodeState(n.state.Load())
}

func (n *NodeInfo) setState(s NodeState) {
	n.state.Store(int32(s))
}

// Stats holds cluster-level metrics.
type Stats struct {
	TotalPings      atomic.Int64
	SuccessfulPings atomic.Int64
	FailedPings     atomic.Int64
	FailoverEvents  atomic.Int64 // times a node was marked dead
	RecoveryEvents  atomic.Int64 // times a dead node came back live
	// FailoverDetectedAt records the timestamp of the last failover.
	FailoverDetectedAt atomic.Int64 // unix nanoseconds
	// FailoverDurationNs is the time from last successful ping to ring removal.
	FailoverDurationNs atomic.Int64
}

// OnStateChange is a callback fired when a node's state changes.
// oldState and newState are the before/after values.
type OnStateChange func(node *NodeInfo, oldState, newState NodeState)

// Monitor watches a set of peer nodes and updates the ring on failure/recovery.
type Monitor struct {
	selfID        string
	nodes         map[string]*NodeInfo
	mu            sync.RWMutex
	ring          *ring.Ring
	pingInterval  time.Duration
	missThreshold int32
	Stats         Stats
	onChange      OnStateChange
	stop          chan struct{}
	stopped       chan struct{}
}

// Config controls Monitor behaviour.
type Config struct {
	// PingInterval is how often each peer is pinged. Default 1s.
	PingInterval time.Duration
	// MissThreshold is how many consecutive missed pings before a node is
	// declared dead. Default 3. Detection latency = PingInterval × MissThreshold.
	MissThreshold int
	// OnStateChange is called whenever a node transitions between states.
	// May be nil.
	OnStateChange OnStateChange
}

// NewMonitor creates a Monitor for the given cluster members.
// selfID is excluded from pinging (we don't ping ourselves).
// peers maps nodeID → NodeInfo for every node in the cluster.
func NewMonitor(selfID string, peers []*NodeInfo, r *ring.Ring, cfg Config) *Monitor {
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = 1 * time.Second
	}
	if cfg.MissThreshold <= 0 {
		cfg.MissThreshold = 3
	}
	nodes := make(map[string]*NodeInfo, len(peers))
	for _, p := range peers {
		p.setState(StateUnknown)
		nodes[p.ID] = p
	}
	return &Monitor{
		selfID:        selfID,
		nodes:         nodes,
		ring:          r,
		pingInterval:  cfg.PingInterval,
		missThreshold: int32(cfg.MissThreshold),
		onChange:      cfg.OnStateChange,
		stop:          make(chan struct{}),
		stopped:       make(chan struct{}),
	}
}

// Start begins the heartbeat loop in a background goroutine.
func (m *Monitor) Start() {
	go m.run()
}

// Stop shuts down the monitor and waits for the goroutine to exit.
func (m *Monitor) Stop() {
	close(m.stop)
	<-m.stopped
}

// LiveNodes returns the IDs of all currently live peer nodes.
func (m *Monitor) LiveNodes() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.nodes))
	for id, n := range m.nodes {
		if n.State() == StateLive {
			out = append(out, id)
		}
	}
	return out
}

// NodeStates returns a snapshot of every node's current state.
func (m *Monitor) NodeStates() map[string]NodeState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]NodeState, len(m.nodes))
	for id, n := range m.nodes {
		out[id] = n.State()
	}
	return out
}

func (m *Monitor) run() {
	defer close(m.stopped)
	ticker := time.NewTicker(m.pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-ticker.C:
			m.pingAll()
		}
	}
}

func (m *Monitor) pingAll() {
	m.mu.RLock()
	peers := make([]*NodeInfo, 0, len(m.nodes))
	for _, n := range m.nodes {
		if n.ID != m.selfID {
			peers = append(peers, n)
		}
	}
	m.mu.RUnlock()

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func(peer *NodeInfo) {
			defer wg.Done()
			m.pingOne(peer)
		}(peer)
	}
	wg.Wait()
}

func (m *Monitor) pingOne(peer *NodeInfo) {
	m.Stats.TotalPings.Add(1)
	lastPingTime := time.Now()

	ok := ping(peer.PingAddr, 500*time.Millisecond)

	old := peer.State()

	if ok {
		m.Stats.SuccessfulPings.Add(1)
		peer.missCount.Store(0)

		if old != StateLive {
			peer.setState(StateLive)
			m.ring.Add(peer.ID)
			m.Stats.RecoveryEvents.Add(1)
			log.Printf("[cluster] node %s recovered — added back to ring", peer.ID)
			if m.onChange != nil {
				m.onChange(peer, old, StateLive)
			}
		}
		return
	}

	// Ping failed.
	m.Stats.FailedPings.Add(1)
	misses := peer.missCount.Add(1)

	if misses >= m.missThreshold && old != StateDead {
		// Cross the threshold — declare dead.
		detectedAt := time.Now()
		lagNs := detectedAt.Sub(lastPingTime).Nanoseconds() +
			int64(m.pingInterval)*int64(misses-1)

		peer.setState(StateDead)
		m.ring.Remove(peer.ID)
		m.Stats.FailoverEvents.Add(1)
		m.Stats.FailoverDetectedAt.Store(detectedAt.UnixNano())
		m.Stats.FailoverDurationNs.Store(lagNs)

		log.Printf("[cluster] node %s declared dead after %d missed pings — removed from ring (detection: %dms)",
			peer.ID, misses, lagNs/1e6)

		if m.onChange != nil {
			m.onChange(peer, old, StateDead)
		}
	}
}

// ping sends a single PING to addr and returns true if +PONG is received
// within the timeout.
func ping(addr string, timeout time.Duration) bool {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(timeout))

	fmt.Fprint(conn, "PING\r\n")
	r := bufio.NewReader(conn)
	line, err := r.ReadString('\n')
	if err != nil {
		return false
	}
	return line == "+PONG\r\n"
}

// HealthServer is a minimal TCP server that responds to PING with +PONG.
// Run it on a separate port from the data server.
type HealthServer struct {
	addr     string
	listener net.Listener

	// Stats
	PingsReceived atomic.Int64
}

// NewHealthServer creates a HealthServer on addr.
func NewHealthServer(addr string) *HealthServer {
	return &HealthServer{addr: addr}
}

// Start begins listening. Blocks until the listener is ready, then
// accepts in a background goroutine. Returns an error if bind fails.
func (h *HealthServer) Start() error {
	ln, err := net.Listen("tcp", h.addr)
	if err != nil {
		return fmt.Errorf("health server listen %s: %w", h.addr, err)
	}
	h.listener = ln
	log.Printf("[cluster] health endpoint on %s", ln.Addr())
	go h.accept()
	return nil
}

// Addr returns the address the health server is listening on.
func (h *HealthServer) Addr() string {
	if h.listener != nil {
		return h.listener.Addr().String()
	}
	return h.addr
}

// Stop closes the listener.
func (h *HealthServer) Stop() {
	if h.listener != nil {
		h.listener.Close()
	}
}

func (h *HealthServer) accept() {
	for {
		conn, err := h.listener.Accept()
		if err != nil {
			return // listener closed
		}
		go h.handle(conn)
	}
}

func (h *HealthServer) handle(conn net.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		if line == "PING\r\n" {
			h.PingsReceived.Add(1)
			fmt.Fprint(conn, "+PONG\r\n")
		}
	}
}