package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/atharva/distcache/internal/cache"
	"github.com/atharva/distcache/internal/cluster"
	"github.com/atharva/distcache/internal/replication"
	"github.com/atharva/distcache/internal/ring"
	"github.com/atharva/distcache/internal/server"
	"github.com/atharva/distcache/internal/wal"
)

func main() {
	addr        := flag.String("addr", ":6380", "TCP address to listen on")
	walPath     := flag.String("wal", "", "Path to WAL file (empty = no durability)")
	nodeID      := flag.String("id", "node1", "This node's ID")
	peersFlag   := flag.String("peers", "", "Comma-separated peer list: id=dataAddr=pingAddr")
	replFactor  := flag.Int("replication-factor", 1, "Replication factor N")
	flag.Parse()

	store := cache.NewStore()
	cfg := server.Config{
		SelfID:            *nodeID,
		ReplicationFactor: *replFactor,
	}

	// WAL: open and replay before accepting connections.
	if *walPath != "" {
		w, err := wal.Open(*walPath)
		if err != nil {
			log.Fatalf("open wal: %v", err)
		}
		defer w.Close()
		n, err := w.Replay(func(e wal.Entry) {
			if e.Type == wal.EntrySet {
				store.Set(e.Key, e.Value, e.TTL)
			} else {
				store.Delete(e.Key)
			}
		})
		if err != nil {
			log.Fatalf("wal replay: %v", err)
		}
		if n > 0 {
			log.Printf("WAL replayed %d entries from %s", n, *walPath)
		}
		cfg.WAL = w
	}

	// Cluster: parse peers and wire up ring, replication, and heartbeat monitor.
	if *peersFlag != "" {
		r := ring.New(150)
		r.Add(*nodeID)

		nodeAddrs := map[string]string{*nodeID: *addr}
		var peers []*cluster.NodeInfo

		for _, entry := range strings.Split(*peersFlag, ",") {
			parts := strings.Split(strings.TrimSpace(entry), "=")
			if len(parts) != 3 {
				log.Fatalf("invalid peer format %q (want id=dataAddr=pingAddr)", entry)
			}
			id, dataAddr, pingAddr := parts[0], parts[1], parts[2]
			r.Add(id)
			nodeAddrs[id] = dataAddr
			peers = append(peers, &cluster.NodeInfo{
				ID:       id,
				DataAddr: dataAddr,
				PingAddr: pingAddr,
			})
		}

		cfg.Ring = r
		cfg.Replicas = replication.NewReplicaSet(*nodeID, *replFactor, nodeAddrs)

		// Health endpoint: data port + 1000 by default.
		// e.g. :6380 → :7380
		pingPort := derivePingPort(*addr)
		healthSrv := cluster.NewHealthServer(pingPort)
		if err := healthSrv.Start(); err != nil {
			log.Fatalf("health server: %v", err)
		}
		defer healthSrv.Stop()

		monitor := cluster.NewMonitor(*nodeID, peers, r, cluster.Config{
			OnStateChange: func(node *cluster.NodeInfo, old, new cluster.NodeState) {
				log.Printf("[cluster] %s: %s → %s", node.ID, old, new)
			},
		})
		monitor.Start()
		defer monitor.Stop()
	}

	srv := server.New(*addr, store, cfg)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := srv.Start(ctx); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

// derivePingPort returns a ping address by adding 1000 to the data port.
// ":6380" → ":7380", "localhost:6381" → "localhost:7381"
func derivePingPort(addr string) string {
	lastColon := strings.LastIndex(addr, ":")
	if lastColon < 0 {
		return ":7380"
	}
	host := addr[:lastColon]
	portStr := addr[lastColon+1:]
	port := 0
	fmt.Sscanf(portStr, "%d", &port)
	return fmt.Sprintf("%s:%d", host, port+1000)
}