# raft-kv

A distributed, Raft-replicated key-value store, built from scratch.

**Status: Milestone 6 complete.** Leader election, log replication,
crash/partition-tested failure handling, disk-persisted Raft state, a
real HTTP network transport, a Go client library, and a benchmark tool
are all done — this runs as an actual multi-node cluster over real
network connections, not just as a single-process test.

## Why this project

Most "distributed systems" student projects skip the hard parts:
durability, real network failures, and correctness under partition. This
one doesn't skip them — it's tested against them directly (see
`internal/raft/raft_test.go`'s network partition and random-crash tests).

## Architecture

```
        Client (SET/GET/DEL over TCP text protocol)
             |
     cmd/server  (per-node process)
             |
        +----+----------------------+
        |                           |
   internal/raft              internal/store
   (consensus: election,      (the actual key-value
    replication, commit)       map + its own WAL)
        |                           ^
   HTTP transport to            applyFn callback,
   other nodes' raft-addr       called once per
   (:9001, :9002, ...)          COMMITTED entry
        |
   internal/raft/persist.go
   (currentTerm, votedFor, log
    persisted to disk per node)
```

Client writes (`SET`/`DEL`) only succeed against the current leader, and
the server blocks until the write is actually **committed** (replicated
to a majority) before replying `OK` — a real durability guarantee, not
just "accepted into memory." Reads (`GET`) are served from local state on
whichever node you ask, which is a deliberate simplification — see the
doc comment at the top of `cmd/server/main.go` for why, and what a
production system would do differently (Raft's read-index protocol).

## Running a real 3-node cluster

Open 3 terminals:

```bash
# Terminal 1
go run ./cmd/server -id node0 -raft-addr :9001 -client-addr :8001 \
  -peers node1=localhost:9002,node2=localhost:9003

# Terminal 2
go run ./cmd/server -id node1 -raft-addr :9002 -client-addr :8002 \
  -peers node0=localhost:9001,node2=localhost:9003

# Terminal 3
go run ./cmd/server -id node2 -raft-addr :9003 -client-addr :8003 \
  -peers node0=localhost:9001,node1=localhost:9002
```

Watch the logs — one node will elect itself leader within a second or so.

In a 4th terminal, talk to ANY node (it'll tell you if you hit a
follower):

```bash
printf 'SET foo bar\n' | nc localhost 8001
# OK  (if node0 is leader)
# ERR NOT_LEADER leader=node2  (if it isn't -- retry against node2's port)

printf 'GET foo\n' | nc localhost 8002
# VALUE bar   -- works from ANY node, including followers

printf 'STATUS\n' | nc localhost 8001
# role=Leader term=1 commitIndex=1
```

**The fun part:** kill the leader's terminal (Ctrl+C) and watch the other
two elect a new leader within ~300ms in their logs — then `SET`/`GET`
against the survivors and confirm your data is still there.

## Design decisions worth discussing

- **fsync on every write**, both in the KV store's WAL and Raft's log
  persistence. Guarantees no acknowledged write is ever lost, at the cost
  of throughput.
- **Client writes block until committed**, not just "accepted by the
  leader." This is the difference between a toy that looks distributed
  and one with a real durability guarantee.
- **Reads are locally-served and eventually consistent**, a deliberate
  scope cut — documented in code rather than hidden.
- **HTTP + JSON transport**, not `net/rpc` — easier to debug (works with
  plain `curl`), at a small serialization-overhead cost versus a binary
  protocol.
- **Persisted term/votedFor/log via atomic temp-file + rename**, same
  pattern as the KV store's WAL: a crash mid-write can never leave
  corrupted state, only either the old or the new version.
- **Incremental log persistence, full rewrite only on conflict.** The
  first working version of Raft log persistence always rewrote the
  entire log file on every write — simple, but O(n) per write.
  Benchmarking this project surfaced the resulting degradation directly
  (latency climbing as the log grew, tail latency spiking under load).
  Fixed by splitting into two paths: a cheap incremental append for the
  common case (a new entry just extends the log), and the original full
  rewrite reserved for the rare case for a leader-change conflict forces
  truncating an already-persisted tail.

## Testing

```bash
go test ./... -v
```

`internal/raft` includes tests for: leader election, log replication,
followers catching up after an outage, a **network partition** (proving
an isolated minority leader can never commit, and the majority side
correctly re-elects and keeps working), random mid-stream crash
injection, disk persistence/crash-recovery, and election + replication
over a **real HTTP transport** (not just the in-memory test fake).

## Using the Go client library

Instead of raw `nc`, real code can import `client`, which automatically
discovers the leader and follows redirects:

```go
import "raft-kv/client"

c := client.New(map[string]string{
    "node0": "localhost:8001",
    "node1": "localhost:8002",
    "node2": "localhost:8003",
})

if err := c.Set("foo", "bar"); err != nil {
    log.Fatal(err)
}
val, found, err := c.Get("foo")
```

Point it at ANY node — it'll transparently retry against whichever one
turns out to be the current leader, and remembers that guess for next
time.

## Benchmarks

With a 3-node cluster running (see above), measure real throughput and
latency:

```bash
go run ./cmd/bench -nodes node0=localhost:8001,node1=localhost:8002,node2=localhost:8003 -n 2000 -c 20
```

Sample output (from a real 3-node run on a MacBook Pro M1 Max, 500 SET
operations, 10 concurrent workers):

```
--- raft-kv benchmark ---
operations:   500 SET (0 errors)
concurrency:  10 workers
wall time:    13.028s
throughput:   38.4 ops/sec
latency p50:  225.9ms
latency p95:  308.7ms
latency p99:  2.11s
latency max:  2.28s
```

**What the numbers say:** the main cost per write is `fsync` — both the
KV store's WAL and Raft's persisted log fsync on every write, and a write
only counts as done once a *majority* of nodes have durably persisted it.
That's the deliberate trade: slower than an in-memory-only store, in
exchange for a real durability guarantee that survives process crashes
and node failures.

**The p99/max tail is a real, understood finding, not noise.** An
earlier version of this benchmark (before an optimization pass, see
below) showed the same ~2s tail alongside much worse median latency and
a growing error rate — that combination pointed to an O(n) full-log-
rewrite on every single write (fixed — see "Design decisions" below).
After the fix, the median and error rate improved substantially, but the
tail persisted almost unchanged, which is itself informative: it means
the tail was never caused by the rewrite bug. The more likely
explanation is server-side contention — writes are serialized through a
single mutex-protected `Submit()` call on the leader, and under 10
concurrent workers, a request occasionally queues long enough to brush
against `submitAndWait`'s 2-second commit timeout in `cmd/server/main.go`,
times out, gets silently retried by the client, and succeeds shortly
after — with the benchmark faithfully recording that full retry round
trip as one slow operation. A v2 investigating this further would
profile the leader under load to confirm exactly where the serialization
bottleneck sits (fsync latency vs. lock contention vs. heartbeat-interval
pacing).

## Roadmap

- [x] **Milestone 1** — Single-node store, WAL with checksums, crash recovery
- [x] **Milestone 2** — Raft leader election across N nodes
- [x] **Milestone 3** — Raft log replication + commit index tracking
- [x] **Milestone 4** — Failure injection tests (crash, network partition)
- [x] **Milestone 5** — Disk-persisted Raft state, real HTTP transport, wired into a real multi-node server
- [x] **Milestone 6** — Go client library with automatic leader discovery + benchmark tool