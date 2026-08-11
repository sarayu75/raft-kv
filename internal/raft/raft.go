// Package raft implements the Raft consensus algorithm (Ongaro &
// Ousterhout, "In Search of an Understandable Consensus Algorithm"):
// leader election plus log replication.
//
// A node cycles through three roles:
//
//	Follower  -> passively waits for a leader's heartbeats/entries
//	Candidate -> lost contact with a leader, is requesting votes
//	Leader    -> won an election, replicates commands to followers
//
// Log replication in one paragraph: clients submit Commands to the leader,
// which appends them to its own log and pushes them to followers via
// AppendEntries. Once a STRICT MAJORITY of nodes have an entry in their
// log, it's "committed" — safe to apply to the underlying state machine
// (in this project, the KV store). Followers only ever accept new entries
// if their log already agrees with the leader's up to that point, which is
// what keeps every node's log identical and in the same order over time.
package raft

import (
	"log"
	"math/rand"
	"sync"
	"time"
)

// Role is a node's current position in the Raft state machine.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Tuning constants.
const (
	minElectionTimeout = 150 * time.Millisecond
	maxElectionTimeout = 300 * time.Millisecond
	heartbeatInterval  = 50 * time.Millisecond
)

// Command is a single client operation to be replicated through the log.
// It's intentionally generic (not tied to the store package) so the raft
// package has no dependency on how commands are eventually applied.
type Command struct {
	Op    string // "SET" or "DELETE"
	Key   string
	Value string
}

// LogEntry is one slot in the replicated log.
type LogEntry struct {
	Term    int
	Index   int
	Command Command
}

// RequestVoteArgs is sent by a candidate asking peers for their vote.
type RequestVoteArgs struct {
	Term        int
	CandidateID string
	// LastLogIndex/LastLogTerm let voters refuse to vote for a candidate
	// whose log is behind their own — otherwise a node that missed recent
	// entries could win an election and then "forget" committed data.
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply is a peer's response to a vote request.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader, both as a heartbeat (Entries
// empty) and to replicate new log entries.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int // index right before the new entries
	PrevLogTerm  int // term of the entry at PrevLogIndex
	Entries      []LogEntry
	LeaderCommit int // leader's commitIndex, so followers know what's safe to apply
}

// AppendEntriesReply is a peer's response to AppendEntries.
type AppendEntriesReply struct {
	Term    int
	Success bool
	// MatchIndex is the highest index the follower's log now agrees with
	// the leader's, letting the leader update its bookkeeping in one
	// round trip on success.
	MatchIndex int
}

// Transport abstracts how a node sends RPCs to a peer, so election and
// replication logic can be tested with a fake in-memory transport and run
// for real over an actual network without any change to Node itself.
type Transport interface {
	SendRequestVote(peerID string, args RequestVoteArgs) (RequestVoteReply, error)
	SendAppendEntries(peerID string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// Node is a single participant in the Raft cluster.
type Node struct {
	mu sync.Mutex

	id        string
	peerIDs   []string
	transport Transport

	role        Role
	currentTerm int
	votedFor    string

	// log[0] is a sentinel entry (Term 0, Index 0) that makes the
	// "previous entry" check work uniformly even for the very first real
	// entry, instead of needing special-case logic at the start of the log.
	log []LogEntry

	// commitIndex/lastApplied are intentionally NOT persisted to disk.
	// After a restart both reset to 0; the node simply re-learns the real
	// commitIndex from the leader's next AppendEntries and re-applies
	// entries up to it. Known consequence: a command could be applied to
	// the state machine twice across a crash+restart (once before the
	// crash, once again during replay). Safe only if applyFn is
	// idempotent — worth calling out explicitly when this wires into a
	// real state machine (e.g. the KV store should treat re-applying
	// SET x=1 as a no-op, which it naturally is).
	commitIndex int
	lastApplied int

	// Leader-only state (reset on becoming leader): for each peer, what
	// index we THINK their log is at (nextIndex) and what we've CONFIRMED
	// (matchIndex). Reference: Raft paper Figure 2.
	nextIndex  map[string]int
	matchIndex map[string]int

	// applyFn is invoked once per committed entry, in log order, on every
	// node (leader and followers alike). This is the hook that would wire
	// into the KV store's Set/Delete in production.
	applyFn func(Command)

	electionResetAt time.Time
	stopCh          chan struct{}
	logger          *log.Logger

	// leaderID is this node's best guess at who the current leader is,
	// learned from the last valid AppendEntries it received. Lets a
	// follower tell a client "try someone else" instead of just failing
	// silently. Best-effort only — may be briefly stale during elections.
	leaderID string

	// storage is optional (nil means "in-memory only", used by fast unit
	// tests). When set, currentTerm/votedFor/log are persisted to disk on
	// every change and reloaded on startup — see persistStateLocked and
	// persistLogLocked.
	storage *Storage
}

// Option customizes a Node at construction time.
type Option func(*Node)

// WithStorage enables durable persistence of this node's term, vote, and
// log to disk, and restores any previously persisted state immediately.
func WithStorage(s *Storage) Option {
	return func(n *Node) { n.storage = s }
}

// NewNode creates a Raft node. id is this node's own identifier; peerIDs
// lists every OTHER node in the cluster. applyFn is called once per
// committed log entry, in order; pass nil if you don't need to observe
// applied commands (e.g. in election-only tests). Pass WithStorage(...)
// to persist state to disk; without it, state lives in memory only (fine
// for tests, NOT crash-safe for a real deployment).
func NewNode(id string, peerIDs []string, transport Transport, applyFn func(Command), opts ...Option) *Node {
	n := &Node{
		id:        id,
		peerIDs:   peerIDs,
		transport: transport,
		role:      Follower,
		log:       []LogEntry{{Term: 0, Index: 0}}, // sentinel
		applyFn:   applyFn,
		stopCh:    make(chan struct{}),
		logger:    log.New(log.Writer(), "["+id+"] ", log.Ltime|log.Lmicroseconds),
	}
	for _, opt := range opts {
		opt(n)
	}

	if n.storage != nil {
		if term, votedFor, err := n.storage.LoadState(); err != nil {
			n.logger.Printf("WARNING: failed to load persisted state: %v", err)
		} else {
			n.currentTerm = term
			n.votedFor = votedFor
		}
		if entries, err := n.storage.LoadLog(); err != nil {
			n.logger.Printf("WARNING: failed to load persisted log: %v", err)
		} else if len(entries) > 0 {
			n.log = entries
		}
		n.logger.Printf("restored from disk: term=%d votedFor=%q logLen=%d", n.currentTerm, n.votedFor, len(n.log))
	}

	return n
}

// persistStateLocked saves currentTerm/votedFor if storage is enabled.
// Caller must hold n.mu. Must be called any time either field changes —
// forgetting a call here is a correctness bug, not just a performance one.
func (n *Node) persistStateLocked() {
	if n.storage == nil {
		return
	}
	if err := n.storage.SaveState(n.currentTerm, n.votedFor); err != nil {
		n.logger.Printf("WARNING: failed to persist state: %v", err)
	}
}

// persistLogLocked saves the full log if storage is enabled. Caller must
// hold n.mu. Use this only when a conflict forces a truncation — for the
// common case of a pure append, use persistAppendLocked instead, which is
// dramatically cheaper (O(1) vs O(n) in log length).
func (n *Node) persistLogLocked() {
	if n.storage == nil {
		return
	}
	if err := n.storage.SaveLog(n.log); err != nil {
		n.logger.Printf("WARNING: failed to persist log: %v", err)
	}
}

// persistAppendLocked incrementally persists entries that were just
// appended to the tail of the log, without rewriting anything already on
// disk. Caller must hold n.mu.
func (n *Node) persistAppendLocked(entries ...LogEntry) {
	if n.storage == nil {
		return
	}
	for _, e := range entries {
		if err := n.storage.AppendEntry(e); err != nil {
			n.logger.Printf("WARNING: failed to persist appended log entry: %v", err)
		}
	}
}

// Start begins the node's election timer.
func (n *Node) Start() {
	n.mu.Lock()
	n.electionResetAt = time.Now()
	n.mu.Unlock()
	go n.runElectionTimer()
}

// Stop halts all of this node's background goroutines.
func (n *Node) Stop() {
	close(n.stopCh)
}

// State returns a snapshot of the node's current role and term.
func (n *Node) State() (role Role, term int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role, n.currentTerm
}

// CommitIndex returns the highest log index currently known to be
// committed (replicated to a majority). A caller that just Submit()ted a
// command can poll this to know when that command is actually durable,
// rather than just "accepted locally."
func (n *Node) CommitIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

// KnownLeader returns this node's best guess at the current leader's ID
// (possibly itself), or "" if it has no idea yet (e.g. right after
// startup, before any heartbeat has arrived).
func (n *Node) KnownLeader() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Submit appends cmd to the leader's log and returns its index. It does
// NOT block until the entry is committed — replication happens
// asynchronously via the periodic replication loop. Returns ok=false if
// this node isn't currently the leader (the caller should retry against
// whichever node IS the leader).
func (n *Node) Submit(cmd Command) (index int, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return 0, false
	}

	entry := LogEntry{
		Term:    n.currentTerm,
		Index:   len(n.log),
		Command: cmd,
	}
	n.log = append(n.log, entry)
	n.persistAppendLocked(entry)
	n.logger.Printf("appended entry %d (%s %s=%s) to own log", entry.Index, cmd.Op, cmd.Key, cmd.Value)
	return entry.Index, true
}

// --- Election ---------------------------------------------------------

func (n *Node) runElectionTimer() {
	timeout := randomElectionTimeout()

	n.mu.Lock()
	termAtStart := n.currentTerm
	n.mu.Unlock()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.mu.Lock()
			if n.role == Leader {
				n.mu.Unlock()
				return
			}
			if termAtStart != n.currentTerm {
				n.mu.Unlock()
				return
			}
			if elapsed := time.Since(n.electionResetAt); elapsed >= timeout {
				n.mu.Unlock()
				n.startElection()
				return
			}
			n.mu.Unlock()

		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	n.role = Candidate
	n.currentTerm++
	savedTerm := n.currentTerm
	n.votedFor = n.id
	n.electionResetAt = time.Now()
	n.persistStateLocked()
	lastLogIndex := len(n.log) - 1
	lastLogTerm := n.log[lastLogIndex].Term
	n.logger.Printf("becoming Candidate, term=%d", savedTerm)
	n.mu.Unlock()

	votes := 1
	var votesMu sync.Mutex

	for _, peerID := range n.peerIDs {
		go func(peerID string) {
			args := RequestVoteArgs{
				Term:         savedTerm,
				CandidateID:  n.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply, err := n.transport.SendRequestVote(peerID, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if n.role != Candidate {
				return
			}
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term)
				return
			}
			if reply.Term != savedTerm || !reply.VoteGranted {
				return
			}

			votesMu.Lock()
			votes++
			total := votes
			votesMu.Unlock()

			if total*2 > len(n.peerIDs)+1 {
				n.becomeLeaderLocked()
			}
		}(peerID)
	}

	go n.runElectionTimer()
}

func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.id
	n.logger.Printf("becoming Leader, term=%d", n.currentTerm)

	// Reset leader bookkeeping: optimistically assume every peer's log
	// matches ours; replication will correct this via the backtracking
	// logic in replicateToPeer if that assumption is wrong.
	n.nextIndex = make(map[string]int)
	n.matchIndex = make(map[string]int)
	for _, peerID := range n.peerIDs {
		n.nextIndex[peerID] = len(n.log)
		n.matchIndex[peerID] = 0
	}

	go n.leaderLoop(n.currentTerm)
}

func (n *Node) becomeFollowerLocked(term int) {
	n.logger.Printf("becoming Follower, term=%d (was %s, term=%d)", term, n.role, n.currentTerm)
	n.role = Follower
	n.currentTerm = term
	n.votedFor = ""
	n.electionResetAt = time.Now()
	n.persistStateLocked()
	go n.runElectionTimer()
}

// --- Replication (leader side) ----------------------------------------

// leaderLoop periodically replicates to every peer (this doubles as the
// heartbeat: an AppendEntries with zero new entries IS the heartbeat).
func (n *Node) leaderLoop(forTerm int) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		n.mu.Lock()
		if n.role != Leader || n.currentTerm != forTerm {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		for _, peerID := range n.peerIDs {
			go n.replicateToPeer(peerID, forTerm)
		}

		select {
		case <-ticker.C:
		case <-n.stopCh:
			return
		}
	}
}

// replicateToPeer sends peer everything it's missing (or just a heartbeat
// if it's already caught up), and on success, tries to advance commitIndex.
func (n *Node) replicateToPeer(peerID string, forTerm int) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != forTerm {
		n.mu.Unlock()
		return
	}
	nextIdx := n.nextIndex[peerID]
	prevLogIndex := nextIdx - 1
	prevLogTerm := n.log[prevLogIndex].Term
	entries := append([]LogEntry(nil), n.log[nextIdx:]...) // copy to avoid data races
	args := AppendEntriesArgs{
		Term:         forTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply, err := n.transport.SendAppendEntries(peerID, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader || n.currentTerm != forTerm {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		return
	}

	if reply.Success {
		n.matchIndex[peerID] = reply.MatchIndex
		n.nextIndex[peerID] = reply.MatchIndex + 1
		n.advanceCommitIndexLocked()
	} else {
		// Log mismatch: back off by one and we'll retry (with an earlier
		// PrevLogIndex, hence more entries) on the next replication tick.
		// This is the simple O(1)-per-RPC backoff from the original paper;
		// real deployments often add the "conflict term" optimization to
		// skip back multiple entries at once.
		if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
		}
	}
}

// advanceCommitIndexLocked looks for the highest index N replicated to a
// majority of nodes where log[N] is from the LEADER'S CURRENT TERM, and
// if found, advances commitIndex to N. Caller must hold n.mu.
//
// The "current term only" restriction is a subtle but critical safety
// rule from the Raft paper (§5.4.2): a leader can only directly commit
// entries from its own term. Entries from earlier terms get committed
// indirectly, once a later same-term entry commits alongside them. This
// avoids a scenario where an entry looks replicated to a majority but a
// future leader could still legally overwrite it.
func (n *Node) advanceCommitIndexLocked() {
	for N := len(n.log) - 1; N > n.commitIndex; N-- {
		if n.log[N].Term != n.currentTerm {
			continue
		}
		count := 1 // leader counts itself
		for _, peerID := range n.peerIDs {
			if n.matchIndex[peerID] >= N {
				count++
			}
		}
		if count*2 > len(n.peerIDs)+1 {
			n.commitIndex = N
			n.logger.Printf("advanced commitIndex to %d", N)
			break
		}
	}
	n.applyCommittedLocked()
}

// --- RPC handlers (all sides) ------------------------------------------

// HandleRequestVote is called by a candidate peer asking for this node's vote.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}

	grant := false
	if args.Term == n.currentTerm && (n.votedFor == "" || n.votedFor == args.CandidateID) {
		// Only grant if the candidate's log is at least as up-to-date as
		// ours, so we never hand leadership to a node that would "forget"
		// entries we already know are committed.
		myLastIndex := len(n.log) - 1
		myLastTerm := n.log[myLastIndex].Term
		candidateUpToDate := args.LastLogTerm > myLastTerm ||
			(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIndex)

		if candidateUpToDate {
			grant = true
			n.votedFor = args.CandidateID
			n.electionResetAt = time.Now()
			n.persistStateLocked()
		}
	}

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: grant}
}

// HandleAppendEntries is called by the leader, both for heartbeats and to
// replicate new entries.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	if args.Term > n.currentTerm || n.role != Follower {
		n.becomeFollowerLocked(args.Term)
	}
	n.electionResetAt = time.Now()
	n.leaderID = args.LeaderID

	// Consistency check: does our log agree with the leader's up through
	// PrevLogIndex? If not, reject — the leader will back off and retry
	// with an earlier index until it finds where we agree.
	if args.PrevLogIndex >= len(n.log) {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	// Append new entries, truncating our tail at the first point of
	// disagreement (a diverged entry can never be trusted, even if our
	// version is "longer" — the leader's version wins).
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(n.log) {
			if n.log[idx].Term == entry.Term {
				continue // already have this exact entry
			}
			// Real conflict: our tail disagrees with the leader's and
			// must be discarded. This is the rare path — falls back to a
			// full rewrite since we're rewriting history, not just
			// extending it.
			n.log = n.log[:idx]
			n.log = append(n.log, args.Entries[i:]...)
			n.persistLogLocked()
			break
		}
		// Common case: these are brand new entries simply extending our
		// log, no conflict. Cheap incremental append, no rewrite needed.
		newEntries := args.Entries[i:]
		n.log = append(n.log, newEntries...)
		n.persistAppendLocked(newEntries...)
		break
	}

	if args.LeaderCommit > n.commitIndex {
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		if args.LeaderCommit < lastNewIndex {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = lastNewIndex
		}
		n.applyCommittedLocked()
	}

	return AppendEntriesReply{Term: n.currentTerm, Success: true, MatchIndex: len(n.log) - 1}
}

// applyCommittedLocked applies every entry between lastApplied and
// commitIndex to the state machine via applyFn, in order. Caller must
// hold n.mu; the callback itself is invoked WITHOUT the lock held, so
// applyFn must not call back into this Node synchronously.
func (n *Node) applyCommittedLocked() {
	if n.applyFn == nil {
		n.lastApplied = n.commitIndex
		return
	}
	var toApply []Command
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		toApply = append(toApply, n.log[n.lastApplied].Command)
	}
	if len(toApply) == 0 {
		return
	}
	fn := n.applyFn
	n.mu.Unlock()
	for _, cmd := range toApply {
		fn(cmd)
	}
	n.mu.Lock()
}

func randomElectionTimeout() time.Duration {
	span := maxElectionTimeout - minElectionTimeout
	return minElectionTimeout + time.Duration(rand.Int63n(int64(span)))
}
