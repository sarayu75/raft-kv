// Command server runs one node of a distributed, Raft-replicated
// key-value store. Run 3+ of these (different -id/-raft-addr/-client-addr
// per process, same -peers list) to form a real cluster.
//
// Example, 3-node cluster on one machine:
//
//	go run ./cmd/server -id node0 -raft-addr :9001 -client-addr :8001 \
//	  -peers node1=localhost:9002,node2=localhost:9003
//
//	go run ./cmd/server -id node1 -raft-addr :9002 -client-addr :8002 \
//	  -peers node0=localhost:9001,node2=localhost:9003
//
//	go run ./cmd/server -id node2 -raft-addr :9003 -client-addr :8003 \
//	  -peers node0=localhost:9001,node1=localhost:9002
//
// Client protocol (same simple text protocol as milestone 1), connect to
// any node's -client-addr:
//
//	SET <key> <value>   -> OK  |  ERR NOT_LEADER leader=<id|unknown>  |  ERR TIMEOUT
//	GET <key>            -> VALUE <value>  |  NOT_FOUND
//	DEL <key>            -> OK  |  ERR NOT_LEADER leader=<id|unknown>
//	STATUS               -> role=<Follower|Candidate|Leader> term=<n> commitIndex=<n>
//
// SET/DEL only succeed against the current leader — Submit() through
// Raft, then wait for the entry to actually be COMMITTED (replicated to
// a majority) before replying OK. This is a deliberate choice: it means
// a client that gets "OK" back has a real durability guarantee, not just
// "the leader wrote it to its own memory and might lose it."
//
// GET is served from local state on WHICHEVER node you ask, including
// followers — a known simplification. This is "eventually consistent":
// a follower's local view may lag slightly behind the leader's latest
// committed writes. A production system wanting strict read consistency
// would implement Raft's read-index or lease-read protocol so even reads
// go through the leader; noted here as a deliberate scope cut, not an
// oversight.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"raft-kv/internal/raft"
	"raft-kv/internal/store"
)

func main() {
	id := flag.String("id", "", "unique ID for this node (required)")
	raftAddr := flag.String("raft-addr", ":9001", "address this node listens on for Raft RPCs (leader election, replication)")
	clientAddr := flag.String("client-addr", ":8001", "address this node listens on for client SET/GET/DEL commands")
	peersFlag := flag.String("peers", "", "comma-separated list of OTHER nodes as id=host:port, e.g. node1=localhost:9002,node2=localhost:9003")
	dataDir := flag.String("data-dir", "", "directory for this node's persistent data (default: data/<id>)")
	flag.Parse()

	if *id == "" {
		log.Fatal("must set -id")
	}

	dir := *dataDir
	if dir == "" {
		dir = filepath.Join("data", *id)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatalf("create data dir %s: %v", dir, err)
	}

	peerIDs, peerAddrs, err := parsePeers(*peersFlag)
	if err != nil {
		log.Fatalf("invalid -peers: %v", err)
	}

	kvStore, err := store.Open(filepath.Join(dir, "kv.wal"))
	if err != nil {
		log.Fatalf("open kv store: %v", err)
	}
	defer kvStore.Close()
	log.Printf("[%s] kv store recovered %d keys", *id, kvStore.Len())

	raftStorage, err := raft.OpenStorage(filepath.Join(dir, "raft"))
	if err != nil {
		log.Fatalf("open raft storage: %v", err)
	}

	// applyFn is the bridge between Raft and the actual key-value store:
	// once a command is committed (replicated to a majority), THIS is
	// what actually mutates local state. Runs on every node, leader and
	// followers alike, which is exactly what keeps them all in sync.
	applyFn := func(cmd raft.Command) {
		switch cmd.Op {
		case "SET":
			if err := kvStore.Set(cmd.Key, cmd.Value); err != nil {
				log.Printf("[%s] apply SET %s failed: %v", *id, cmd.Key, err)
			}
		case "DELETE":
			if err := kvStore.Delete(cmd.Key); err != nil {
				log.Printf("[%s] apply DELETE %s failed: %v", *id, cmd.Key, err)
			}
		default:
			log.Printf("[%s] unknown command op %q, ignoring", *id, cmd.Op)
		}
	}

	transport := raft.NewHTTPTransport(peerAddrs)
	node := raft.NewNode(*id, peerIDs, transport, applyFn, raft.WithStorage(raftStorage))

	// Raft RPC server: this is how OTHER nodes reach this one for
	// elections and replication. Separate port from the client protocol
	// on purpose, so "client traffic" and "cluster-internal traffic" are
	// cleanly distinguishable (e.g. in logs, firewalls, metrics).
	raftMux := http.NewServeMux()
	raft.ServeHTTP(raftMux, node)
	go func() {
		log.Printf("[%s] raft RPC listening on %s", *id, *raftAddr)
		if err := http.ListenAndServe(*raftAddr, raftMux); err != nil {
			log.Fatalf("[%s] raft server failed: %v", *id, err)
		}
	}()

	node.Start()
	defer node.Stop()

	ln, err := net.Listen("tcp", *clientAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", *clientAddr, err)
	}
	log.Printf("[%s] client KV server listening on %s", *id, *clientAddr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("[%s] accept error: %v", *id, err)
			continue
		}
		go handleConn(conn, node, kvStore)
	}
}

func handleConn(conn net.Conn, node *raft.Node, kvStore *store.Store) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 3)
		cmd := strings.ToUpper(parts[0])

		var resp string
		switch cmd {
		case "SET":
			if len(parts) < 3 {
				resp = "ERR usage: SET <key> <value>"
				break
			}
			resp = submitAndWait(node, raft.Command{Op: "SET", Key: parts[1], Value: parts[2]})

		case "DEL":
			if len(parts) < 2 {
				resp = "ERR usage: DEL <key>"
				break
			}
			resp = submitAndWait(node, raft.Command{Op: "DELETE", Key: parts[1]})

		case "GET":
			if len(parts) < 2 {
				resp = "ERR usage: GET <key>"
				break
			}
			// Served from local state, on whichever node you happen to
			// ask — see the "eventually consistent read" note in the
			// package doc comment above.
			if v, ok := kvStore.Get(parts[1]); ok {
				resp = "VALUE " + v
			} else {
				resp = "NOT_FOUND"
			}

		case "STATUS":
			role, term := node.State()
			resp = fmt.Sprintf("role=%s term=%d commitIndex=%d", role, term, node.CommitIndex())

		default:
			resp = "ERR unknown command: " + cmd
		}

		fmt.Fprintln(conn, resp)
	}

	if err := scanner.Err(); err != nil {
		log.Printf("connection error from %s: %v", conn.RemoteAddr(), err)
	}
}

// submitAndWait submits cmd to Raft (only succeeds if this node is
// currently the leader) and blocks until it's actually COMMITTED —
// replicated to a majority — before returning "OK". This is what gives
// the client a real durability guarantee rather than just "accepted
// locally and might vanish if this node crashes."
func submitAndWait(node *raft.Node, cmd raft.Command) string {
	index, ok := node.Submit(cmd)
	if !ok {
		leader := node.KnownLeader()
		if leader == "" {
			leader = "unknown"
		}
		return "ERR NOT_LEADER leader=" + leader
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if node.CommitIndex() >= index {
			return "OK"
		}
		time.Sleep(5 * time.Millisecond)
	}
	return "ERR TIMEOUT (submitted but not yet confirmed committed)"
}

// parsePeers parses "id1=host:port,id2=host:port" into a peer ID list and
// an ID -> address map, as expected by raft.NewHTTPTransport.
func parsePeers(s string) (ids []string, addrs map[string]string, err error) {
	addrs = make(map[string]string)
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, addrs, nil
	}
	for _, entry := range strings.Split(s, ",") {
		kv := strings.SplitN(entry, "=", 2)
		if len(kv) != 2 {
			return nil, nil, fmt.Errorf("invalid peer entry %q, want id=host:port", entry)
		}
		id := strings.TrimSpace(kv[0])
		addr := strings.TrimSpace(kv[1])
		if id == "" || addr == "" {
			return nil, nil, fmt.Errorf("invalid peer entry %q, want id=host:port", entry)
		}
		ids = append(ids, id)
		addrs[id] = addr
	}
	return ids, addrs, nil
}