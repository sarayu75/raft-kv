package raft

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestElectionAndReplicationOverRealHTTP is the proof that this isn't
// just a well-tested in-process library: it spins up 3 REAL HTTP servers
// on real (test-assigned) localhost ports, wires them together with
// HTTPTransport, and verifies leader election and log replication both
// work over actual network requests — the same code path that would run
// across 3 separate machines in a real deployment.
func TestElectionAndReplicationOverRealHTTP(t *testing.T) {
	ids := []string{"node0", "node1", "node2"}

	servers := make(map[string]*httptest.Server)
	muxes := make(map[string]*http.ServeMux)
	addrs := make(map[string]string) // id -> "host:port", no scheme

	for _, id := range ids {
		mux := http.NewServeMux()
		srv := httptest.NewServer(mux)
		servers[id] = srv
		muxes[id] = mux
		addrs[id] = strings.TrimPrefix(srv.URL, "http://")
	}
	defer func() {
		for _, srv := range servers {
			srv.Close()
		}
	}()

	applied := newAppliedLog()
	nodesByID := make(map[string]*Node)

	for _, id := range ids {
		peerAddrs := make(map[string]string)
		var peerIDs []string
		for _, other := range ids {
			if other != id {
				peerAddrs[other] = addrs[other]
				peerIDs = append(peerIDs, other)
			}
		}
		transport := NewHTTPTransport(peerAddrs)
		node := NewNode(id, peerIDs, transport, applied.recorderFor(id))
		nodesByID[id] = node
		ServeHTTP(muxes[id], node) // register this node's RPC handlers on its own server
	}

	var nodes []*Node
	for _, id := range ids {
		nodes = append(nodes, nodesByID[id])
	}
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	// Real HTTP round trips are slower than in-process fake calls, so
	// give this more headroom than the fake-transport tests.
	leader := findLeader(t, nodes, 5*time.Second)
	t.Logf("elected leader over real HTTP: %s", leader.id)

	want := []Command{
		{Op: "SET", Key: "a", Value: "1"},
		{Op: "SET", Key: "b", Value: "2"},
	}
	for _, cmd := range want {
		if _, ok := leader.Submit(cmd); !ok {
			t.Fatalf("Submit(%+v) failed: not leader", cmd)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		allConverged := true
		for _, n := range nodes {
			if !reflect.DeepEqual(applied.get(n.id), want) {
				allConverged = false
			}
		}
		if allConverged {
			return // success: real HTTP election + replication both work
		}
		time.Sleep(20 * time.Millisecond)
	}

	for _, n := range nodes {
		t.Logf("%s applied: %+v", n.id, applied.get(n.id))
	}
	t.Fatalf("cluster did not converge over real HTTP within timeout")
}
