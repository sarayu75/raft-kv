// Command bench measures real throughput and latency against a running
// raft-kv cluster, using the client library like any other program would.
//
// Example, against the 3-node cluster from the README:
//
//	go run ./cmd/bench -nodes node0=localhost:8001,node1=localhost:8002,node2=localhost:8003 -n 2000 -c 20
package main

import (
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"raft-kv/client"
)

func main() {
	nodesFlag := flag.String("nodes", "", "comma-separated id=host:port list of ALL cluster nodes' CLIENT addresses")
	numOps := flag.Int("n", 1000, "total number of SET operations to perform")
	concurrency := flag.Int("c", 10, "number of concurrent workers")
	flag.Parse()

	addrs, err := parseNodes(*nodesFlag)
	if err != nil {
		log.Fatalf("invalid -nodes: %v", err)
	}
	if len(addrs) == 0 {
		log.Fatal("must provide -nodes, e.g. node0=localhost:8001,node1=localhost:8002,node2=localhost:8003")
	}

	c := client.New(addrs)

	jobs := make(chan int, *numOps)
	for i := 0; i < *numOps; i++ {
		jobs <- i
	}
	close(jobs)

	latencies := make([]time.Duration, *numOps)
	var errCount int64

	var wg sync.WaitGroup
	start := time.Now()

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				key := fmt.Sprintf("bench-key-%d", i)
				t0 := time.Now()
				if err := c.Set(key, "bench-value"); err != nil {
					atomic.AddInt64(&errCount, 1)
					continue
				}
				latencies[i] = time.Since(t0)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	var valid []time.Duration
	for _, l := range latencies {
		if l > 0 {
			valid = append(valid, l)
		}
	}
	sort.Slice(valid, func(i, j int) bool { return valid[i] < valid[j] })

	fmt.Printf("\n--- raft-kv benchmark ---\n")
	fmt.Printf("operations:   %d SET (%d errors)\n", len(valid), errCount)
	fmt.Printf("concurrency:  %d workers\n", *concurrency)
	fmt.Printf("wall time:    %v\n", elapsed.Round(time.Millisecond))
	if len(valid) > 0 {
		fmt.Printf("throughput:   %.1f ops/sec\n", float64(len(valid))/elapsed.Seconds())
		fmt.Printf("latency p50:  %v\n", percentile(valid, 50))
		fmt.Printf("latency p95:  %v\n", percentile(valid, 95))
		fmt.Printf("latency p99:  %v\n", percentile(valid, 99))
		fmt.Printf("latency max:  %v\n", valid[len(valid)-1])
	}
}

func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := (p * len(sorted)) / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func parseNodes(s string) (map[string]string, error) {
	addrs := make(map[string]string)
	s = strings.TrimSpace(s)
	if s == "" {
		return addrs, nil
	}
	for _, entry := range strings.Split(s, ",") {
		kv := strings.SplitN(entry, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid entry %q, want id=host:port", entry)
		}
		id := strings.TrimSpace(kv[0])
		addr := strings.TrimSpace(kv[1])
		if id == "" || addr == "" {
			return nil, fmt.Errorf("invalid entry %q, want id=host:port", entry)
		}
		addrs[id] = addr
	}
	return addrs, nil
}
