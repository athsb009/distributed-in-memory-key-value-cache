package server

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"net"
	"sync/atomic"
	"time"

	"github.com/atharva/distcache/internal/cache"
	"github.com/atharva/distcache/internal/protocol"
	"github.com/atharva/distcache/internal/replication"
	"github.com/atharva/distcache/internal/ring"
	"github.com/atharva/distcache/internal/wal"
)

// Stats holds live server metrics updated atomically.
type Stats struct {
	TotalCommands atomic.Int64
	Hits          atomic.Int64
	Misses        atomic.Int64
	ActiveConns   atomic.Int64
	TotalConns    atomic.Int64
	// Latency histogram buckets (µs): <100, <500, <1ms, <5ms, 5ms+
	LatencyBuckets [5]atomic.Int64
}

func (s *Stats) recordLatency(d time.Duration) {
	us := d.Microseconds()
	switch {
	case us < 100:
		s.LatencyBuckets[0].Add(1)
	case us < 500:
		s.LatencyBuckets[1].Add(1)
	case us < 1000:
		s.LatencyBuckets[2].Add(1)
	case us < 5000:
		s.LatencyBuckets[3].Add(1)
	default:
		s.LatencyBuckets[4].Add(1)
	}
}

// Config holds optional Phase 3 dependencies.
// All fields are optional — if nil, the server runs in single-node mode
// identical to Phase 1/2.
type Config struct {
	// WAL, if non-nil, receives every mutation before it is applied.
	WAL *wal.WAL

	// Ring, if non-nil, is used to determine replica nodes for each key.
	Ring *ring.Ring

	// ReplicaSet, if non-nil, fans writes out to replica nodes.
	Replicas *replication.ReplicaSet

	// SelfID is this node's ID in the ring. Required if Ring is set.
	SelfID string

	// ReplicationFactor is N in "store on N nodes". Default 1 (no replication).
	ReplicationFactor int
}

// Server is a TCP server exposing the cache over the distcache protocol.
type Server struct {
	addr     string
	store    *cache.Store
	cfg      Config
	Stats    Stats
	listener net.Listener
}

func New(addr string, store *cache.Store, cfg Config) *Server {
	if cfg.ReplicationFactor < 1 {
		cfg.ReplicationFactor = 1
	}
	return &Server{addr: addr, store: store, cfg: cfg}
}

// Start begins accepting connections. Blocks until ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	s.listener = ln
	log.Printf("distcache [%s] listening on %s (replication factor: %d)",
		s.cfg.SelfID, ln.Addr(), s.cfg.ReplicationFactor)

	go func() {
		<-ctx.Done()
		ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				return fmt.Errorf("accept: %w", err)
			}
		}
		s.Stats.TotalConns.Add(1)
		s.Stats.ActiveConns.Add(1)
		go s.handleConn(conn)
	}
}

func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

func (s *Server) handleConn(conn net.Conn) {
	defer func() {
		conn.Close()
		s.Stats.ActiveConns.Add(-1)
	}()

	r := bufio.NewReaderSize(conn, 4096)
	w := bufio.NewWriterSize(conn, 4096)

	for {
		start := time.Now()
		cmd, err := protocol.ParseCommand(r)
		if err != nil {
			return
		}
		s.Stats.TotalCommands.Add(1)

		switch cmd.Type {
		case protocol.CmdSet:
			if err := s.applySet(cmd.Key, cmd.Value, cmd.TTL); err != nil {
				protocol.WriteErr(w, err.Error())
				continue
			}
			protocol.WriteOK(w)

		case protocol.CmdGet:
			val, ok := s.store.Get(cmd.Key)
			if ok {
				s.Stats.Hits.Add(1)
				protocol.WriteValue(w, val)
			} else {
				s.Stats.Misses.Add(1)
				protocol.WriteNil(w)
			}

		case protocol.CmdDel:
			if err := s.applyDelete(cmd.Key); err != nil {
				protocol.WriteErr(w, err.Error())
				continue
			}
			protocol.WriteOK(w)
		}

		s.Stats.recordLatency(time.Since(start))
	}
}

// applySet writes to WAL, applies to store, then replicates — in that order.
// If WAL write fails, we abort (correctness over availability).
// If replication fails, we log and continue (best-effort for now).
func (s *Server) applySet(key string, value []byte, ttl time.Duration) error {
	// 1. WAL — write before applying to memory.
	if s.cfg.WAL != nil {
		if err := s.cfg.WAL.Append(key, value, ttl); err != nil {
			return fmt.Errorf("wal append: %w", err)
		}
	}

	// 2. Apply to local store.
	s.store.Set(key, value, ttl)

	// 3. Replicate to other nodes (best-effort — errors are logged, not fatal).
	if s.cfg.Ring != nil && s.cfg.Replicas != nil {
		replicas := s.cfg.Ring.GetN(key, s.cfg.ReplicationFactor)
		if err := s.cfg.Replicas.Replicate(replicas, key, value, ttl); err != nil {
			log.Printf("replication warning: %v", err)
		}
	}

	return nil
}

func (s *Server) applyDelete(key string) error {
	if s.cfg.WAL != nil {
		if err := s.cfg.WAL.AppendDelete(key); err != nil {
			return fmt.Errorf("wal append delete: %w", err)
		}
	}

	s.store.Delete(key)

	if s.cfg.Ring != nil && s.cfg.Replicas != nil {
		replicas := s.cfg.Ring.GetN(key, s.cfg.ReplicationFactor)
		if err := s.cfg.Replicas.ReplicateDelete(replicas, key); err != nil {
			log.Printf("replication delete warning: %v", err)
		}
	}

	return nil
}