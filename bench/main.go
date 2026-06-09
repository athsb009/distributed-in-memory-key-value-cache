// bench is a standalone load tester for distcache.
//
// Usage:
//
//	# In one terminal: go run ./cmd/server
//	# In another:      go run ./bench -addr :6380 -clients 50 -duration 10s
//
// It prints a live summary every second and a final percentile table on exit.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var (
	addr      = flag.String("addr", ":6380", "distcache server address")
	clients   = flag.Int("clients", 50, "number of concurrent clients")
	duration  = flag.Duration("duration", 10*time.Second, "test duration")
	keyspace  = flag.Int("keyspace", 100000, "number of distinct keys")
	valueSize = flag.Int("value-size", 64, "value size in bytes")
	readRatio = flag.Float64("read-ratio", 0.8, "fraction of ops that are GETs (0-1)")
)

var (
	opsTotal    atomic.Int64
	opsLastSec  atomic.Int64
	errCount    atomic.Int64
	latencies   []int64 // microseconds, collected under mu
	latMu       sync.Mutex
)

func main() {
	flag.Parse()

	value := make([]byte, *valueSize)
	for i := range value {
		value[i] = 'x'
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Pre-warm: seed the keyspace so GETs have something to hit.
	log.Printf("pre-warming %d keys...", *keyspace/10)
	warmConn, err := net.Dial("tcp", *addr)
	if err != nil {
		log.Fatalf("cannot connect to %s: %v", *addr, err)
	}
	warmW := bufio.NewWriter(warmConn)
	warmR := bufio.NewReader(warmConn)
	for i := 0; i < *keyspace/10; i++ {
		key := fmt.Sprintf("key:%d", i)
		fmt.Fprintf(warmW, "SET %s 0 %d\r\n%s\r\n", key, len(value), value)
		warmW.Flush()
		warmR.ReadString('\n') //nolint:errcheck
	}
	warmConn.Close()
	log.Printf("pre-warm done, starting %d clients for %s", *clients, *duration)

	// Start clients.
	for c := 0; c < *clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runClient(stop, value)
		}()
	}

	// Progress ticker.
	ticker := time.NewTicker(1 * time.Second)
	go func() {
		for {
			select {
			case <-ticker.C:
				ops := opsLastSec.Swap(0)
				fmt.Printf("\r  ops/sec: %6d   total: %8d   errors: %d   ",
					ops, opsTotal.Load(), errCount.Load())
			case <-stop:
				return
			}
		}
	}()

	time.Sleep(*duration)
	close(stop)
	ticker.Stop()
	wg.Wait()

	fmt.Println()
	printReport()
}

func runClient(stop <-chan struct{}, value []byte) {
	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		errCount.Add(1)
		return
	}
	defer conn.Close()

	r := bufio.NewReaderSize(conn, 4096)
	w := bufio.NewWriterSize(conn, 4096)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	for {
		select {
		case <-stop:
			return
		default:
		}

		key := fmt.Sprintf("key:%d", rng.Intn(*keyspace))
		start := time.Now()

		var cmdErr error
		if rng.Float64() < *readRatio {
			cmdErr = sendGet(r, w, key)
		} else {
			cmdErr = sendSet(r, w, key, value)
		}

		elapsed := time.Since(start).Microseconds()

		if cmdErr != nil {
			errCount.Add(1)
			continue
		}

		opsTotal.Add(1)
		opsLastSec.Add(1)
		latMu.Lock()
		latencies = append(latencies, elapsed)
		latMu.Unlock()
	}
}

func sendSet(r *bufio.Reader, w *bufio.Writer, key string, value []byte) error {
	fmt.Fprintf(w, "SET %s 0 %d\r\n%s\r\n", key, len(value), value)
	if err := w.Flush(); err != nil {
		return err
	}
	_, err := r.ReadString('\n')
	return err
}

func sendGet(r *bufio.Reader, w *bufio.Writer, key string) error {
	fmt.Fprintf(w, "GET %s\r\n", key)
	if err := w.Flush(); err != nil {
		return err
	}
	line, err := r.ReadString('\n')
	if err != nil {
		return err
	}
	if len(line) > 0 && line[0] == '+' && line[1] == 'V' {
		// +VALUE <len> — consume the value line too
		_, err = r.ReadString('\n')
	}
	return err
}

func printReport() {
	latMu.Lock()
	lats := make([]int64, len(latencies))
	copy(lats, latencies)
	latMu.Unlock()

	if len(lats) == 0 {
		fmt.Println("no operations recorded")
		return
	}

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })

	p := func(pct float64) float64 {
		idx := int(math.Ceil(pct/100.0*float64(len(lats)))) - 1
		if idx < 0 {
			idx = 0
		}
		return float64(lats[idx]) / 1000.0 // convert to ms
	}

	total := opsTotal.Load()
	elapsed := duration.Seconds()

	fmt.Println("============================================")
	fmt.Printf("  Total ops    : %d\n", total)
	fmt.Printf("  Duration     : %.1fs\n", elapsed)
	fmt.Printf("  Throughput   : %.0f ops/sec\n", float64(total)/elapsed)
	fmt.Printf("  Errors       : %d\n", errCount.Load())
	fmt.Println("  Latency (ms):")
	fmt.Printf("    p50  = %.3f ms\n", p(50))
	fmt.Printf("    p90  = %.3f ms\n", p(90))
	fmt.Printf("    p99  = %.3f ms\n", p(99))
	fmt.Printf("    p999 = %.3f ms\n", p(99.9))
	fmt.Printf("    max  = %.3f ms\n", float64(lats[len(lats)-1])/1000.0)
	fmt.Println("============================================")
}
