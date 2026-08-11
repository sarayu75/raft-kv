package raft

import (
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"
	"time"
)

// fakeTransport routes RPCs directly to in-process Node objects — no real
// networking — so tests run in milliseconds. It supports two kinds of
// failure simulation:
//
//   - setDown(id, true): that node can neither send nor receive anything —
//     a clean crash.
//   - setPartition(groups): nodes can only reach others in the SAME group —
//     simulates a network split (e.g. a switch/router failure) rather than
//     a dead machine. healPartition() reconnects everyone.
type fakeTransport struct {
	mu    sync.Mutex
	nodes map[string]*Node
	down  map[string]bool
	group map[string]int // node ID -> partition group; absent = ungrouped (reaches everyone)
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{
		nodes: make(map[string]*Node),
		down:  make(map[string]bool),
		group: make(map[string]int),
	}
}

func (t *fakeTransport) register(id string, n *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[id] = n
}

func (t *fakeTransport) setDown(id string, down bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.down[id] = down
}

// setPartition assigns each node in groups[i] to partition group i. Nodes
// in different groups cannot reach each other in either direction.
func (t *fakeTransport) setPartition(groups [][]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.group = make(map[string]int)
	for gi, ids := range groups {
		for _, id := range ids {
			t.group[id] = gi
		}
	}
}

// healPartition removes all partition boundaries; every node can reach
// every other node again (subject to setDown, which is independent).
func (t *fakeTransport) healPartition() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.group = make(map[string]int)
}

// canReach reports whether a and b can currently exchange RPCs.
func (t *fakeTransport) canReach(a, b string) bool {
	if t.down[a] || t.down[b] {
		return false
	}
	ga, oka := t.group[a]
	gb, okb := t.group[b]
	if !oka || !okb {
		return true // no partition configured means fully connected
	}
	return ga == gb
}

func (t *fakeTransport) SendRequestVote(peerID string, args RequestVoteArgs) (RequestVoteReply, error) {
	t.mu.Lock()
	if !t.canReach(peerID, args.CandidateID) {
		t.mu.Unlock()
		return RequestVoteReply{}, fmt.Errorf("peer unreachable")
	}
	peer := t.nodes[peerID]
	t.mu.Unlock()

	if peer == nil {
		return RequestVoteReply{}, fmt.Errorf("unknown peer %s (never registered)", peerID)
	}
	return peer.HandleRequestVote(args), nil
}

func (t *fakeTransport) SendAppendEntries(peerID string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	t.mu.Lock()
	if !t.canReach(peerID, args.LeaderID) {
		t.mu.Unlock()
		return AppendEntriesReply{}, fmt.Errorf("peer unreachable")
	}
	peer := t.nodes[peerID]
	t.mu.Unlock()

	if peer == nil {
		return AppendEntriesReply{}, fmt.Errorf("unknown peer %s (never registered)", peerID)
	}
	return peer.HandleAppendEntries(args), nil
}

// appliedLog records, per node, every Command applied to its state
// machine, in order.
type appliedLog struct {
	mu   sync.Mutex
	byID map[string][]Command
}

func newAppliedLog() *appliedLog {
	return &appliedLog{byID: make(map[string][]Command)}
}

func (a *appliedLog) recorderFor(id string) func(Command) {
	return func(cmd Command) {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.byID[id] = append(a.byID[id], cmd)
	}
}

func (a *appliedLog) get(id string) []Command {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Command, len(a.byID[id]))
	copy(out, a.byID[id])
	return out
}

func newCluster(t *testing.T, n int) ([]*Node, *fakeTransport, *appliedLog) {
	t.Helper()

	transport := newFakeTransport()
	applied := newAppliedLog()

	ids := make([]string, n)
	for i := 0; i < n; i++ {
		ids[i] = fmt.Sprintf("node%d", i)
	}

	nodes := make([]*Node, n)
	for i, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		node := NewNode(id, peers, transport, applied.recorderFor(id))
		nodes[i] = node
		transport.register(id, node)
	}
	return nodes, transport, applied
}

func findLeader(t *testing.T, nodes []*Node, timeout time.Duration) *Node {
	t.Helper()
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		var leaders []*Node
		for _, n := range nodes {
			if role, _ := n.State(); role == Leader {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		if len(leaders) > 1 {
			t.Fatalf("split brain: %d nodes claim to be leader simultaneously", len(leaders))
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("no leader elected within %v", timeout)
	return nil
}

// findLeaderAmong is like findLeader but only looks within a subset of
// nodes — used to find the new leader elected inside one partition group.
func findLeaderAmong(t *testing.T, nodes []*Node, ids map[string]bool, timeout time.Duration) *Node {
	t.Helper()
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		var leaders []*Node
		for _, n := range nodes {
			if !ids[n.id] {
				continue
			}
			if role, _ := n.State(); role == Leader {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		if len(leaders) > 1 {
			t.Fatalf("split brain within group: %d nodes claim to be leader simultaneously", len(leaders))
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("no leader elected within group within %v", timeout)
	return nil
}

func TestElectsExactlyOneLeader(t *testing.T) {
	nodes, _, _ := newCluster(t, 3)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leader := findLeader(t, nodes, 2*time.Second)
	t.Logf("elected leader: %s", leader.id)

	time.Sleep(300 * time.Millisecond)
	leaderCount := 0
	for _, n := range nodes {
		if role, _ := n.State(); role == Leader {
			leaderCount++
		}
	}
	if leaderCount != 1 {
		t.Fatalf("expected exactly 1 leader after stabilizing, got %d", leaderCount)
	}
}

func TestReelectsAfterLeaderFailure(t *testing.T) {
	nodes, transport, _ := newCluster(t, 3)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	firstLeader := findLeader(t, nodes, 2*time.Second)
	transport.setDown(firstLeader.id, true)

	var newLeader *Node
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.id == firstLeader.id {
				continue
			}
			if role, _ := n.State(); role == Leader {
				newLeader = n
			}
		}
		if newLeader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if newLeader == nil {
		t.Fatal("no new leader elected after original leader failed")
	}
	if newLeader.id == firstLeader.id {
		t.Fatal("new leader should not be the failed node")
	}
}

func TestReplicatesCommandsToAllFollowers(t *testing.T) {
	nodes, _, applied := newCluster(t, 3)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leader := findLeader(t, nodes, 2*time.Second)

	want := []Command{
		{Op: "SET", Key: "a", Value: "1"},
		{Op: "SET", Key: "b", Value: "2"},
		{Op: "DELETE", Key: "a"},
		{Op: "SET", Key: "c", Value: "3"},
	}
	for _, cmd := range want {
		if _, ok := leader.Submit(cmd); !ok {
			t.Fatalf("Submit(%+v) failed: not leader", cmd)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allConverged := true
		for _, n := range nodes {
			if !reflect.DeepEqual(applied.get(n.id), want) {
				allConverged = false
				break
			}
		}
		if allConverged {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	for _, n := range nodes {
		t.Logf("%s applied: %+v", n.id, applied.get(n.id))
	}
	t.Fatalf("cluster did not converge on %+v within timeout", want)
}

func TestFollowerCatchesUpAfterBeingDown(t *testing.T) {
	nodes, transport, applied := newCluster(t, 3)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leader := findLeader(t, nodes, 2*time.Second)

	var follower *Node
	for _, n := range nodes {
		if n.id != leader.id {
			follower = n
			break
		}
	}

	transport.setDown(follower.id, true)
	t.Logf("took %s offline", follower.id)

	want := []Command{
		{Op: "SET", Key: "x", Value: "10"},
		{Op: "SET", Key: "y", Value: "20"},
	}
	for _, cmd := range want {
		if _, ok := leader.Submit(cmd); !ok {
			t.Fatalf("Submit(%+v) failed: not leader", cmd)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if reflect.DeepEqual(applied.get(leader.id), want) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !reflect.DeepEqual(applied.get(leader.id), want) {
		t.Fatalf("leader did not commit commands while a follower was down")
	}

	transport.setDown(follower.id, false)
	t.Logf("brought %s back online", follower.id)

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if reflect.DeepEqual(applied.get(follower.id), want) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("follower %s did not catch up after rejoining; got %+v, want %+v",
		follower.id, applied.get(follower.id), want)
}

// TestNetworkPartitionMinorityCannotCommit is the centerpiece of failure
// testing: it splits a 5-node cluster into a 2-node minority (containing
// the original leader) and a 3-node majority.
//
// It verifies THREE safety/liveness properties that any real distributed
// system must uphold:
//  1. The isolated leader, stuck with only 2/5 nodes, can NEVER commit a
//     new command — no majority is reachable. This is what prevents
//     split-brain: two leaders both accepting writes independently.
//  2. The majority side notices the leader is unreachable, elects a new
//     leader among themselves, and keeps accepting writes normally.
//  3. When the partition heals, the old leader discards its uncommitted
//     entry and converges to match the new leader's (committed) log.
func TestNetworkPartitionMinorityCannotCommit(t *testing.T) {
	nodes, transport, applied := newCluster(t, 5)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	oldLeader := findLeader(t, nodes, 2*time.Second)
	t.Logf("initial leader: %s", oldLeader.id)

	// Build the minority group (old leader + one other node) and the
	// majority group (the remaining three).
	var minorityIDs, majorityIDs []string
	minorityIDs = append(minorityIDs, oldLeader.id)
	for _, n := range nodes {
		if n.id == oldLeader.id {
			continue
		}
		if len(minorityIDs) < 2 {
			minorityIDs = append(minorityIDs, n.id)
		} else {
			majorityIDs = append(majorityIDs, n.id)
		}
	}
	t.Logf("partitioning: minority=%v majority=%v", minorityIDs, majorityIDs)
	transport.setPartition([][]string{minorityIDs, majorityIDs})

	// Property 1: the trapped old leader can never commit a new entry.
	if _, ok := oldLeader.Submit(Command{Op: "SET", Key: "stuck", Value: "should-never-commit"}); !ok {
		t.Fatalf("Submit failed unexpectedly (node no longer thinks it's leader)")
	}
	time.Sleep(500 * time.Millisecond) // well past several heartbeat intervals
	if got := applied.get(oldLeader.id); len(got) != 0 {
		t.Fatalf("isolated minority leader committed an entry without a majority: %+v", got)
	}

	// Property 2: the majority side elects its own leader and keeps working.
	majoritySet := map[string]bool{}
	for _, id := range majorityIDs {
		majoritySet[id] = true
	}
	newLeader := findLeaderAmong(t, nodes, majoritySet, 2*time.Second)
	t.Logf("majority elected new leader: %s", newLeader.id)

	want := []Command{{Op: "SET", Key: "safe", Value: "committed-by-majority"}}
	if _, ok := newLeader.Submit(want[0]); !ok {
		t.Fatalf("majority leader failed to accept Submit")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allCaughtUp := true
		for _, id := range majorityIDs {
			if !reflect.DeepEqual(applied.get(id), want) {
				allCaughtUp = false
			}
		}
		if allCaughtUp {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, id := range majorityIDs {
		if !reflect.DeepEqual(applied.get(id), want) {
			t.Fatalf("majority node %s did not converge; got %+v, want %+v", id, applied.get(id), want)
		}
	}

	// Property 3: heal the partition. The old leader must step down and
	// discard its stale uncommitted entry, converging on the majority's log.
	t.Log("healing partition")
	transport.healPartition()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allConverged := true
		for _, n := range nodes {
			if !reflect.DeepEqual(applied.get(n.id), want) {
				allConverged = false
			}
		}
		if allConverged {
			return // full success: every node, including the old leader, converged
		}
		time.Sleep(10 * time.Millisecond)
	}

	for _, n := range nodes {
		t.Logf("%s final applied: %+v", n.id, applied.get(n.id))
	}
	t.Fatalf("cluster did not fully converge on %+v after healing partition", want)
}

// TestManyCommandsSurviveRandomCrash submits a burst of commands while
// randomly crashing and reviving one follower partway through, then
// verifies every node ends up with the identical final sequence.
func TestManyCommandsSurviveRandomCrash(t *testing.T) {
	nodes, transport, applied := newCluster(t, 5)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leader := findLeader(t, nodes, 2*time.Second)

	var victim *Node
	for _, n := range nodes {
		if n.id != leader.id {
			victim = n
			break
		}
	}

	const numCommands = 20
	var want []Command
	for i := 0; i < numCommands; i++ {
		cmd := Command{Op: "SET", Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i)}
		want = append(want, cmd)

		// Randomly toggle the victim node's connectivity partway through,
		// simulating a flaky node rather than a single clean outage.
		if i == 5 {
			transport.setDown(victim.id, true)
			t.Logf("crashed %s mid-stream", victim.id)
		}
		if i == 12 {
			transport.setDown(victim.id, false)
			t.Logf("revived %s mid-stream", victim.id)
		}

		if _, ok := leader.Submit(cmd); !ok {
			t.Fatalf("Submit(%+v) failed: not leader", cmd)
		}
		time.Sleep(time.Duration(5+rand.Intn(10)) * time.Millisecond)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allConverged := true
		for _, n := range nodes {
			if !reflect.DeepEqual(applied.get(n.id), want) {
				allConverged = false
			}
		}
		if allConverged {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	for _, n := range nodes {
		got := applied.get(n.id)
		t.Logf("%s applied %d/%d commands", n.id, len(got), len(want))
	}
	t.Fatalf("cluster did not converge on all %d commands within timeout", numCommands)
}
