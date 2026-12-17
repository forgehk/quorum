# quorum

> Raft consensus in Go, written as a deterministic state machine, with a simulator that runs a whole cluster, its network and its failures from one seed, and a linearizability checker that judges what the clients saw.

[![CI](https://github.com/forgehk/quorum/actions/workflows/ci.yml/badge.svg)](https://github.com/forgehk/quorum/actions/workflows/ci.yml)
[![Go 1.22+](https://img.shields.io/badge/go-1.22+-00ADD8.svg)]()
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Consensus code is easy to write and hard to trust. The bugs live in interleavings: a message that arrives after a crash, a leader that was deposed and has not noticed, a retry that lands twice. You cannot reach those with unit tests, and you cannot reproduce them on a real network.

So the Raft node here owns no goroutines, clocks or sockets. Every input is an explicit call. That lets the simulator run five nodes, four clients, a lossy network and a fault injector inside one goroutine, driven by one seeded random source. A run is a pure function of its seed: a failing seed is a bug report you can replay.

No dependencies outside the Go standard library.

**Status:** a study implementation. The node is the algorithm and nothing else: it has no network transport and no on-disk log, and the simulator is its only host. It is not a substitute for a production Raft library.

```text
                 one seed
                    │
   ┌────────────────▼─────────────────────────────────────────┐
   │ simulator: one goroutine, one random source, no clocks    │
   │                                                           │
   │   clients ──▶ kv store ──▶ raft node x5 ◀──▶ network      │
   │      │        sessions     Tick / Step       drop, delay, │
   │      │                                       partition    │
   │      │        fault injector: crash, restart,             │
   │      │        isolate the leader                          │
   │      ▼                                                    │
   │   history of every call and return                        │
   └──────┬────────────────────────────────────────────────────┘
          ▼
   linearizability checker ──▶ "no property violated", or the seed that broke it
```

## Quick start

Needs Go 1.22 or newer and nothing else.

```bash
go test ./...                                    # 34 tests, about 10 seconds
go run ./cmd/quorum-sim -seeds 500               # 500 simulated clusters, about 10 seconds
go run ./cmd/quorum-sim -seed 1337 -seeds 1 -v   # replay one seed, tick by tick
```

## What is implemented

| | |
|---|---|
| Leader election | Randomized timeouts, one vote per term, the log up-to-date check |
| Pre-Vote | A node asks whether it could win before it raises its term, so a node returning from a partition does not depose a healthy leader |
| CheckQuorum | A leader that stops hearing from a quorum steps down, and nodes that hear from a leader ignore candidates |
| Log replication | Conflict back-off that skips a whole term per round trip, batching, duplicate and reordered messages tolerated |
| Commit rule | Only entries of the leader's own term are counted (Raft section 5.4.2) |
| Compaction | The log is cut at a snapshot of the state machine |
| Snapshot transfer | A follower too far behind to be caught up from the log is sent the snapshot |
| Exactly-once commands | Client id and sequence number on every command, a session table in the state machine and in its snapshots |
| Leadership transfer | The leader stops taking proposals, catches the target's log up, then tells it to stand at once; voters set their leases aside for that one election, and a handover that has not happened within an election timeout is dropped |
| ReadIndex reads | A get skips the log: the leader notes its commit index, confirms with one round of appends that a quorum still follows it, and the node answers once it has applied that index. Refused until the leader has committed an entry of its own term |
| Read leases | With `ReadLease` set, a leader that a quorum answered within the last election timeout (less a clock drift margin) serves a get at once, with no round of appends. Followers refuse votes for an election timeout after they last heard from a leader, even after a stale reply raises their term, and for an election timeout after a restart. A leader that has started a transfer holds no lease for the rest of its term |
| On-disk log | Package `wal` keeps a node's term, vote, snapshot and log in one file of CRC-32C checksummed records. `Save` appends only what changed since the last call (a new term or vote, new entries, a cut where a leader overwrote a conflicting suffix) and syncs before the node's messages go out; a new snapshot rewrites the file and renames it into place. A torn record at the end is cut off on open; a damaged record before the end is reported, not skipped |

Not implemented: membership changes and a network transport. The node is the algorithm; the simulator is its only host so far.

## What the simulator checks

Every tick:

- **Election safety.** At most one leader per term.
- **State machine safety.** No two nodes apply different entries at the same index, across crashes and restarts.

At the end of every run, after the network is healed and every node restarted:

- **Liveness.** Every operation a client started completes.
- **Convergence.** Every node holds a byte-identical store.
- **Linearizability.** The history the clients observed (calls, returns, results) can be explained by one sequential order of their operations that respects real time. Checked per key with the Wing and Gong search and Lowe's memoization.

The first two and linearizability are safety properties: they must hold at every moment, whatever the network does. Liveness is weaker than its name. Raft cannot promise progress while the network keeps failing, and nothing here claims it does. The check is that the cluster recovers once the faults stop.

The checker's assumptions: each key's history is judged on its own, each client has one operation in flight at a time, and every operation has returned by the time the history is checked.

The fault injector partitions the cluster at random, isolates the current leader, crashes nodes (never more than a minority at once) and restarts them. Messages are delayed by a random number of ticks, which reorders them, and are dropped and duplicated at configurable rates. Clients retry timed-out commands against other nodes, which is what exercises the exactly-once path.

With `sim.Options.Dir` set, every node saves its state to a write-ahead log before it sends, and a crash throws the in-memory state away: the node restarts from what it reads back from disk. The simulator is deterministic, so a test runs the same seeds with and without the logs and requires identical runs, down to every counter. The log's own tests cut the file at every byte and check that each cut opens as the last whole state and takes new writes.

```console
$ go run ./cmd/quorum-sim -seeds 1500
1500 seeds in 24.166s: 6020413 ticks, 989607 operations (989607 completed), 9765 leader terms, 1012587 entries committed,
91317 snapshots, 6014 crashes, 15189 partitions, 38790922 messages (6527499 lost)
no property violated
```

Those are seeds 0 through 1499 on Go 1.24 and two cores of a 2.1 GHz Xeon. A run is a function of its seed, so the counts above repeat exactly on any machine; only the time changes.

## Does the checker actually catch bugs?

A checker that never fails proves nothing, so I broke things on purpose.

**Stale reads.** `-unsafe-reads` answers a get from the local state of whichever node believes it is the leader, without going through the log. A deposed leader that has not noticed yet serves data that newer writes have replaced. The linearizability check catches it, and a test keeps it honest:

```console
$ go run ./cmd/quorum-sim -seeds 40 -unsafe-reads
seed 17: VIOLATION at tick 4013: linearizability: no sequential order explains the history of key "k1"
seed 21: VIOLATION at tick 4005: linearizability: no sequential order explains the history of key "k1"
seed 26: VIOLATION at tick 4009: linearizability: no sequential order explains the history of key "k2"
```

Any failing seed replays on its own:

```console
$ go run ./cmd/quorum-sim -seed 17 -seeds 1 -unsafe-reads
seed 17: VIOLATION at tick 4013: linearizability: no sequential order explains the history of key "k1"
1 seeds in 19ms: 4013 ticks, 725 operations (725 completed), 9 leader terms, 496 entries committed,
46 snapshots, 6 crashes, 11 partitions, 19664 messages (3708 lost)
1 seed(s) violated a property
```

**Votes without the up-to-date check.** With that one condition removed from vote granting, a node with a stale log can win an election and overwrite committed entries. The simulator reports it as a state machine safety violation, though rarely: one seed in 300 on a three node cluster.

**ReadIndex without the confirmation round.** With `sim.Options.ReadIndex` set, a get never enters the log, so the only thing keeping it from the stale-read bug above is the round of appends that confirms the leader still leads. Confirming every read at once instead fails the linearizability check in 145 of 200 seeds when Pre-Vote and CheckQuorum are off and a deposed leader can go on believing it leads. With both on, the CheckQuorum lease hides the bug: 400 seeds passed. Dropping the rule that a new leader must first commit an entry of its own term is caught on the first seed.

**Read leases with a safeguard removed.** A lease rests on three rules: a transfer ends it, a restarted node holds its vote for an election timeout, and a stale higher term does not release a follower's promise. Removing any one of them was *not* caught in 400 seeds (half of them without Pre-Vote). Stretching the lease to three election timeouts was not caught in 200 either: CheckQuorum makes a cut-off leader step down within two, and it stops serving reads with it. The schedules that break a lease are narrow, so each rule has a unit test that builds its schedule and fails without it.

**Read leases on drifting clocks, without the margin.** With `sim.Options.RateSpread` set, each node's clock runs at its own rate, up to that many percent fast or slow, and `sim.DriftMargin` gives the `ClockDrift` that covers the worst pair. Leaving the margin out was *not* caught by random faults in 200 seeds at any spread up to 40%. So a test builds the schedule: a leader with a slow clock, cut off from followers with fast ones. At 40% it answers from its lease after the others have committed a newer value in 30 of 200 seeds. With the margin, none do.

**Counting replicas of an old term's entry.** Removing the current-term condition from the commit rule was *not* caught in 600 seeds. The schedule that exposes it (figure 8 in the Raft paper) is too specific for random faults to hit at this scale. That rule is covered by a unit test that builds the exact situation instead. Random simulation finds a lot, and it is not a proof.

## Use

```bash
go test ./...                          # 65 tests, about 15 seconds
go test -race ./...                    # the same under the race detector
QUORUM_SEEDS=2000 go test ./sim        # more seeds per property test

go run ./cmd/quorum-sim -seeds 500
go run ./cmd/quorum-sim -seed 1337 -seeds 1 -v          # replay one seed
go run ./cmd/quorum-sim -nodes 3 -drop 0.2 -fault-every 60
go run ./cmd/quorum-sim -lease-reads -rate-spread 20    # clocks up to 20% fast or slow
```

Driving a node yourself:

```go
node := raft.New(raft.Config{ID: 0, Peers: []int{0, 1, 2}, ElectionTick: 20, HeartbeatTick: 4,
	PreVote: true, CheckQuorum: true, Rand: rand.New(rand.NewSource(1))}, raft.NewPersistent())

node.Tick()                    // time passed
node.Step(msg)                 // a message arrived
node.Propose(data)             // leaders only
node.ReadIndex(ctx)            // leaders only: a read that skips the log
node.LeaseRead(ctx)            // leaders only, with ReadLease: a read that also skips the confirmation round
for _, m := range node.Messages() { send(m) }
for _, a := range node.Applies() { apply(a) }   // an entry, or a snapshot to restore from
for _, r := range node.ReadStates() { serveOnceApplied(r.Ctx, r.Index) }
```

## Layout

```text
raft/       the algorithm: one file, no goroutines, no I/O
kv/         the replicated state machine: get, put, delete, compare-and-swap, sessions
lincheck/   the linearizability checker and the key-value model it checks against
wal/        the write-ahead log that keeps a node's persistent state on disk
sim/        cluster, network, clients, fault injector and the property checks
cmd/quorum-sim/   run seeds from the command line
```

## Limits

- In the simulator, storage is synchronous and atomic: what a node wrote before a crash is there afterwards, in memory or, with `Dir`, in its log (unsynced, since a simulated crash is a process crash). The log handles a torn final write, but disks that lie about fsync, and damage that destroys records a quorum was promised, are out of scope.
- The linearizability search can take exponential time to *reject* a history with many overlapping operations. The simulator keeps the overlap small: one operation in flight per client.
- Read leases trust clocks: `ClockDrift` must cover the most two nodes' clocks can disagree over an election timeout. The simulated clocks drift at a fixed rate per node; a clock that jumps or changes speed is not modelled.
- Passing seeds are evidence, not proof. See the experiment above that random faults missed.

## License

MIT
