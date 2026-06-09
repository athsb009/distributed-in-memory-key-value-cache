package replication

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type tbHelper interface {
	Helper()
	Fatalf(string, ...any)
	Cleanup(func())
}

type stubServer struct {
	addr     string
	received atomic.Int64
	ln       net.Listener
}

func newStubServer(t tbHelper) *stubServer {
	t.Helper()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("stub listen: %v", err)
	}
	s := &stubServer{addr: ln.Addr().String(), ln: ln}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				select {
				case <-ctx.Done():
					return
				default:
					return
				}
			}
			go s.handle(conn)
		}
	}()
	return s
}

func (s *stubServer) handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}
		switch parts[0] {
		case "SET":
			vlen := 0
			fmt.Sscanf(parts[3], "%d", &vlen)
			buf := make([]byte, vlen+2)
			r.Read(buf) //nolint:errcheck
			s.received.Add(1)
			fmt.Fprint(w, "+OK\r\n")
			w.Flush()
		case "DEL":
			s.received.Add(1)
			fmt.Fprint(w, "+OK\r\n")
			w.Flush()
		}
	}
}

func TestClientSetReachesServer(t *testing.T) {
	srv := newStubServer(t)
	time.Sleep(10 * time.Millisecond)
	c := NewClient(srv.addr)
	defer c.Close()
	if err := c.Set("hello", []byte("world"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if got := srv.received.Load(); got != 1 {
		t.Fatalf("expected 1 command received, got %d", got)
	}
}

func TestClientDeleteReachesServer(t *testing.T) {
	srv := newStubServer(t)
	time.Sleep(10 * time.Millisecond)
	c := NewClient(srv.addr)
	defer c.Close()
	if err := c.Delete("mykey"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := srv.received.Load(); got != 1 {
		t.Fatalf("expected 1 command received, got %d", got)
	}
}

func TestReplicaSetFansOutToAllReplicas(t *testing.T) {
	srv2 := newStubServer(t)
	srv3 := newStubServer(t)
	time.Sleep(20 * time.Millisecond)
	rs := NewReplicaSet("node1", 3, map[string]string{
		"node1": "localhost:0",
		"node2": srv2.addr,
		"node3": srv3.addr,
	})
	defer rs.Close()
	replicas := []string{"node1", "node2", "node3"}
	if err := rs.Replicate(replicas, "key", []byte("val"), 0); err != nil {
		t.Fatalf("Replicate: %v", err)
	}
	if got := srv2.received.Load(); got != 1 {
		t.Errorf("srv2 expected 1 write, got %d", got)
	}
	if got := srv3.received.Load(); got != 1 {
		t.Errorf("srv3 expected 1 write, got %d", got)
	}
	if got := rs.Stats.Writes.Load(); got != 1 {
		t.Errorf("expected 1 stat write, got %d", got)
	}
}

func TestReplicaSetSkipsSelf(t *testing.T) {
	srv2 := newStubServer(t)
	time.Sleep(10 * time.Millisecond)
	rs := NewReplicaSet("node1", 2, map[string]string{
		"node1": "localhost:0",
		"node2": srv2.addr,
	})
	defer rs.Close()
	rs.Replicate([]string{"node1", "node2"}, "key", []byte("v"), 0)
	if got := srv2.received.Load(); got != 1 {
		t.Errorf("expected 1, got %d", got)
	}
}

func TestReplicationLagTracking(t *testing.T) {
	srv2 := newStubServer(t)
	srv3 := newStubServer(t)
	time.Sleep(20 * time.Millisecond)
	rs := NewReplicaSet("node1", 3, map[string]string{
		"node1": "localhost:0",
		"node2": srv2.addr,
		"node3": srv3.addr,
	})
	defer rs.Close()
	for i := 0; i < 10; i++ {
		rs.Replicate([]string{"node1", "node2", "node3"},
			fmt.Sprintf("key:%d", i), []byte("v"), 0)
	}
	if rs.Stats.Writes.Load() != 10 {
		t.Errorf("expected 10 writes tracked")
	}
	if rs.Stats.AvgLagUs() <= 0 {
		t.Error("expected positive avg lag")
	}
	t.Logf("avg replication lag: %.1f µs", rs.Stats.AvgLagUs())
	t.Logf("max replication lag: %d µs", rs.Stats.MaxLagUs.Load())
}

func BenchmarkReplicateParallel(b *testing.B) {
	srv2 := newStubServer(b)
	srv3 := newStubServer(b)
	time.Sleep(20 * time.Millisecond)
	rs := NewReplicaSet("node1", 3, map[string]string{
		"node1": "localhost:0",
		"node2": srv2.addr,
		"node3": srv3.addr,
	})
	defer rs.Close()
	replicas := []string{"node1", "node2", "node3"}
	val := []byte("benchmark-value")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rs.Replicate(replicas, fmt.Sprintf("k:%d", i), val, 0)
	}
}