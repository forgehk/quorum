package sim

import (
	"bytes"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/forgehk/quorum/kv"
	"github.com/forgehk/quorum/raft"
)

// quiet is a cluster with a perfect network and no clients, for scripted tests.
func quiet(o Options) *Cluster {
	o.Clients = 1
	c := New(o)
	c.lossy = false
	return c
}

func put(key, value string) kv.Command { return kv.Command{Op: kv.Put, Key: key, Value: value} }

func mustDo(t *testing.T, c *Cluster, seq uint64, cmd kv.Command) kv.Result {
	t.Helper()
	result, ok := c.Do(seq, cmd, 2000)
	if !ok {
		t.Fatalf("command %d did not commit", seq)
	}
	return result
}

func settle(t *testing.T, c *Cluster) {
	t.Helper()
	for i := 0; i < 3000 && !c.settled(); i++ {
		c.Tick()
	}
	if !c.settled() {
		t.Fatal("the cluster did not settle")
	}
	if v := c.Violation(); v != "" {
		t.Fatal(v)
	}
}

func TestClusterElectsOneLeaderEveryoneAgreesOn(t *testing.T) {
	c := quiet(Options{Seed: 1})
	lead := c.WaitLeader(500)
	if lead == raft.None {
		t.Fatal("no leader after 500 ticks")
	}
	c.Run(50)
	for id := 0; id < 5; id++ {
		if got := c.Node(id).Leader(); got != lead {
			t.Errorf("node %d thinks the leader is %d, not %d", id, got, lead)
		}
	}
}

func TestCommandsReachEveryStore(t *testing.T) {
	c := quiet(Options{Seed: 2})
	for i := uint64(1); i <= 20; i++ {
		mustDo(t, c, i, put("k"+strconv.Itoa(int(i%4)), strconv.Itoa(int(i))))
	}
	settle(t, c)
	want := c.Store(0).Snapshot()
	for id := 1; id < 5; id++ {
		if !bytes.Equal(want, c.Store(id).Snapshot()) {
			t.Fatalf("node %d has a different store", id)
		}
	}
	if got := c.Store(3).Read("k0"); got.Value != "20" {
		t.Fatalf("k0=%q, want the last write", got.Value)
	}
}

func TestANewLeaderTakesOverAndTheOldOneCatchesUp(t *testing.T) {
	c := quiet(Options{Seed: 3})
	mustDo(t, c, 1, put("a", "1"))
	old := c.Leader()
	oldTerm := c.Node(old).Term()
	c.Crash(old)

	mustDo(t, c, 2, put("a", "2"))
	next := c.Leader()
	if next == old || c.Node(next).Term() <= oldTerm {
		t.Fatalf("expected a new leader in a later term, got node %d", next)
	}

	c.Restart(old)
	mustDo(t, c, 3, put("b", "3"))
	settle(t, c)
	if got := c.Store(old).Read("a"); got.Value != "2" {
		t.Fatalf("the restarted node has a=%q", got.Value)
	}
	if c.Node(old).State() == raft.Leader && c.Node(next).State() == raft.Leader {
		t.Fatal("two leaders")
	}
}

func TestOnlyTheMajoritySideCommits(t *testing.T) {
	c := quiet(Options{Seed: 4})
	mustDo(t, c, 1, put("a", "1"))
	lead := c.Leader()
	minority := []int{lead, (lead + 1) % 5}
	var majority []int
	for id := 0; id < 5; id++ {
		if id != minority[0] && id != minority[1] {
			majority = append(majority, id)
		}
	}
	c.Partition(minority, majority)

	// The old leader still accepts the proposal but can never commit it.
	stranded := kv.Command{Client: 77, Seq: 1, Op: kv.Put, Key: "a", Value: "stranded"}
	c.Node(lead).Propose(kv.Encode(stranded))
	before := c.Node(lead).Commit()
	c.Run(400)
	if c.Node(lead).Commit() != before {
		t.Fatal("the minority side committed something")
	}
	if c.Node(lead).State() == raft.Leader {
		t.Fatal("a leader cut off from the majority kept its role (CheckQuorum is on)")
	}
	if c.Leader() == raft.None {
		t.Fatal("the majority side did not elect a leader")
	}
	mustDo(t, c, 2, put("a", "2"))

	c.Heal()
	mustDo(t, c, 3, put("b", "3"))
	settle(t, c)
	for id := 0; id < 5; id++ {
		if got := c.Store(id).Read("a"); got.Value != "2" {
			t.Fatalf("node %d has a=%q after healing", id, got.Value)
		}
	}
}

func TestAReturningNodeDoesNotDisruptTheClusterWithPreVote(t *testing.T) {
	for _, noPreVote := range []bool{false, true} {
		c := quiet(Options{Seed: 5, NoPreVote: noPreVote, NoCheckQuorum: true})
		mustDo(t, c, 1, put("a", "1"))
		lead := c.Leader()
		term := c.Node(lead).Term()
		lonely := (lead + 1) % 5
		c.Isolate(lonely)
		c.Run(600)
		c.Heal()
		c.Run(200)
		mustDo(t, c, 2, put("a", "2"))

		kept := c.Leader() == lead && c.Node(lead).Term() == term
		if !noPreVote && !kept {
			t.Errorf("with Pre-Vote the leader should survive a node rejoining, but term went %d -> %d", term, c.Node(c.Leader()).Term())
		}
		if noPreVote && kept {
			t.Errorf("without Pre-Vote the rejoining node should have forced a new term")
		}
	}
}

func TestACrashedNodeComesBackFromItsSnapshot(t *testing.T) {
	c := quiet(Options{Seed: 6, Nodes: 3, SnapshotEvery: 10})
	mustDo(t, c, 1, put("a", "1"))
	victim := (c.Leader() + 1) % 3
	c.Crash(victim)
	for i := uint64(2); i <= 60; i++ {
		mustDo(t, c, i, put("k"+strconv.Itoa(int(i%5)), strconv.Itoa(int(i))))
	}
	if c.Stats().Snapshots == 0 {
		t.Fatal("no compaction happened")
	}
	if first := c.Node(c.Leader()).FirstIndex(); first < 40 {
		t.Fatalf("the leader's log still starts at %d", first)
	}
	c.Restart(victim)
	mustDo(t, c, 61, put("z", "done"))
	settle(t, c)
	if !bytes.Equal(c.Store(victim).Snapshot(), c.Store(c.Leader()).Snapshot()) {
		t.Fatal("the node that was down does not match the leader")
	}
	if c.Node(victim).FirstIndex() < 40 {
		t.Fatal("the node that was down replayed the whole log, so it was not sent a snapshot")
	}
}

func TestARetriedCommandIsAppliedOnce(t *testing.T) {
	c := quiet(Options{Seed: 7, Nodes: 3})
	mustDo(t, c, 1, put("n", "1"))
	swap := kv.Command{Op: kv.CAS, Key: "n", Expect: "1", Value: "2"}
	if !mustDo(t, c, 2, swap).OK {
		t.Fatal("the swap failed")
	}
	mustDo(t, c, 3, put("n", "1"))

	// The client never saw the answer to command 2 and sends it again.
	retry := swap
	retry.Client, retry.Seq = scriptedClient, 2
	lead := c.Leader()
	c.Node(lead).Propose(kv.Encode(retry))
	mustDo(t, c, 4, put("other", "x"))
	settle(t, c)
	if got := c.Store(lead).Read("n"); got.Value != "1" {
		t.Fatalf("the retry swapped again: n=%q", got.Value)
	}
}

func faulty(seed int64) Options {
	return Options{Seed: seed, Ticks: 4000, FaultEvery: 150, SnapshotEvery: 40, DropRate: 0.05, DupRate: 0.02}
}

func seeds(t *testing.T, fallback int) int {
	if raw := os.Getenv("QUORUM_SEEDS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("QUORUM_SEEDS=%q is not a number", raw)
		}
		return n
	}
	if testing.Short() {
		return fallback / 4
	}
	return fallback
}

func TestRunIsDeterministic(t *testing.T) {
	first, second := Run(faulty(42)), Run(faulty(42))
	if first != second {
		t.Fatalf("the same seed gave two different runs:\n%+v\n%+v", first, second)
	}
	if other := Run(faulty(43)); other.Stats == first.Stats {
		t.Fatal("a different seed gave an identical run")
	}
	if first.Operations < 500 || first.Crashes == 0 || first.Partitions == 0 || first.Snapshots == 0 {
		t.Fatalf("the faulty run did not exercise much: %+v", first.Stats)
	}
}

func TestRandomFaultsPreserveEveryProperty(t *testing.T) {
	for seed := int64(1); seed <= int64(seeds(t, 120)); seed++ {
		if result := Run(faulty(seed)); result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
	}
}

func TestThreeNodesOnALossyNetwork(t *testing.T) {
	for seed := int64(1); seed <= int64(seeds(t, 80)); seed++ {
		o := faulty(seed)
		o.Nodes, o.DropRate, o.FaultEvery = 3, 0.2, 60
		if result := Run(o); result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
	}
}

func TestSevenNodesWithoutPreVoteOrCheckQuorum(t *testing.T) {
	for seed := int64(1); seed <= int64(seeds(t, 40)); seed++ {
		o := faulty(seed)
		o.Nodes, o.NoPreVote, o.NoCheckQuorum, o.FaultEvery = 7, true, true, 80
		if result := Run(o); result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
	}
}

// The checker has to be able to fail. Serving reads from a leader's local state
// is the classic way to break linearizability: a leader that has been deposed
// but has not noticed yet returns data that newer writes have replaced.
func TestTheCheckerCatchesStaleReads(t *testing.T) {
	caught := 0
	for seed := int64(1); seed <= 60; seed++ {
		o := faulty(seed)
		o.UnsafeLocalReads = true
		result := Run(o)
		if result.Violation == "" {
			continue
		}
		if !strings.Contains(result.Violation, "linearizability") {
			t.Fatalf("seed %d: expected a linearizability violation, got: %s", seed, result.Violation)
		}
		caught++
	}
	if caught == 0 {
		t.Fatal("60 seeds of stale reads and the checker accepted every history")
	}
	t.Logf("stale reads caught in %d of 60 seeds", caught)
}

func TestLeadershipTransferHandsOverWithinOneTerm(t *testing.T) {
	c := quiet(Options{Seed: 5})
	mustDo(t, c, 1, put("a", "1"))
	old := c.Leader()
	term := c.Node(old).Term()
	target := (old + 1) % 5
	if !c.TransferLeadership(target) {
		t.Fatal("the leader refused the transfer")
	}
	// CheckQuorum is on, so every voter is inside a lease. The transfer must get through anyway.
	for i := 0; i < 100 && c.Leader() != target; i++ {
		c.Tick()
	}
	if c.Leader() != target {
		t.Fatalf("node %d did not take over; the leader is %d", target, c.Leader())
	}
	if got := c.Node(target).Term(); got != term+1 {
		t.Fatalf("the handover took the term from %d to %d, want one election", term, got)
	}
	mustDo(t, c, 2, put("a", "2"))
	settle(t, c)
	if got := c.Store(old).Read("a"); got.Value != "2" {
		t.Fatalf("the old leader has a=%q", got.Value)
	}
}

func TestATransferCatchesTheTargetUpFirst(t *testing.T) {
	c := quiet(Options{Seed: 6})
	mustDo(t, c, 1, put("a", "1"))
	lead := c.Leader()
	target := (lead + 2) % 5
	c.Isolate(target)
	for seq := uint64(2); seq <= 30; seq++ {
		mustDo(t, c, seq, put("a", strconv.Itoa(int(seq))))
	}
	c.Heal()
	if !c.TransferLeadership(target) {
		t.Fatal("the leader refused the transfer")
	}
	if _, _, ok := c.Node(lead).Propose([]byte("x")); ok {
		t.Fatal("the leader accepted a proposal while handing over")
	}
	for i := 0; i < 100 && c.Leader() != target; i++ {
		c.Tick()
	}
	if c.Leader() != target {
		t.Fatalf("the lagging node %d did not take over; the leader is %d", target, c.Leader())
	}
	if got := c.Store(target).Read("a"); got.Value != "30" {
		t.Fatalf("the new leader took over without the last write: a=%q", got.Value)
	}
}

func TestATransferToAnUnreachableNodeIsAbandoned(t *testing.T) {
	c := quiet(Options{Seed: 7})
	mustDo(t, c, 1, put("a", "1"))
	lead := c.Leader()
	term := c.Node(lead).Term()
	target := (lead + 1) % 5
	c.Isolate(target)
	if !c.TransferLeadership(target) {
		t.Fatal("the leader refused the transfer")
	}
	c.Run(c.o.ElectionTick + 1)
	if c.Leader() != lead || c.Node(lead).Term() != term {
		t.Fatalf("leadership moved to node %d in term %d", c.Leader(), c.Node(c.Leader()).Term())
	}
	if c.Node(lead).Transferee() != raft.None {
		t.Fatal("the transfer is still pending after an election timeout")
	}
	mustDo(t, c, 2, put("a", "2"))
}

func TestRandomFaultsWithLeadershipTransfers(t *testing.T) {
	transfers := 0
	for seed := int64(1); seed <= int64(seeds(t, 120)); seed++ {
		o := faulty(seed)
		o.Transfers, o.FaultEvery = true, 100
		result := Run(o)
		if result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
		transfers += result.Transfers
	}
	if transfers == 0 {
		t.Fatal("no leadership transfer was started")
	}
}

// With ReadIndex a get skips the log, so the linearizability check is what
// stands between it and the stale reads the unsafe mode above serves.
func TestRandomFaultsWithReadIndex(t *testing.T) {
	reads := 0
	for seed := int64(1); seed <= int64(seeds(t, 120)); seed++ {
		o := faulty(seed)
		o.ReadIndex = true
		o.Transfers = seed%2 == 0
		result := Run(o)
		if result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
		reads += result.IndexReads
	}
	if reads == 0 {
		t.Fatal("no get was answered through ReadIndex")
	}
	t.Logf("%d gets answered through ReadIndex", reads)
}

func TestReadIndexOnThreeNodesOnALossyNetwork(t *testing.T) {
	for seed := int64(1); seed <= int64(seeds(t, 80)); seed++ {
		o := faulty(seed)
		o.Nodes, o.DropRate, o.FaultEvery, o.ReadIndex = 3, 0.2, 60, true
		if result := Run(o); result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
	}
}

// Without CheckQuorum a deposed leader can go on believing it leads for a long
// time, so this is where the confirmation round earns its keep: with the round
// skipped, most of these seeds fail the linearizability check.
func TestReadIndexWithoutPreVoteOrCheckQuorum(t *testing.T) {
	for seed := int64(1); seed <= int64(seeds(t, 80)); seed++ {
		o := faulty(seed)
		o.ReadIndex, o.NoPreVote, o.NoCheckQuorum = true, true, true
		if result := Run(o); result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
	}
}

// A lease read skips the confirmation round too, so the leader's only
// protection is that a quorum promised to vote for no one else for a while.
// Random faults do not reach the narrow schedules that break a lease (a late
// TimeoutNow, a restart, a stale higher term); the raft unit tests cover those.
func TestRandomFaultsWithLeaseReads(t *testing.T) {
	leased, total := 0, 0
	for seed := int64(1); seed <= int64(seeds(t, 120)); seed++ {
		o := faulty(seed)
		o.LeaseReads = true
		o.Transfers = seed%2 == 0
		result := Run(o)
		if result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
		leased += result.LeaseReads
		total += result.IndexReads
	}
	if leased == 0 {
		t.Fatal("no get was answered from a lease")
	}
	t.Logf("%d of %d gets answered without the log came from a lease", leased, total)
}

func TestLeaseReadsOnThreeNodesOnALossyNetwork(t *testing.T) {
	for seed := int64(1); seed <= int64(seeds(t, 80)); seed++ {
		o := faulty(seed)
		o.Nodes, o.DropRate, o.FaultEvery, o.LeaseReads, o.Transfers = 3, 0.2, 60, true, true
		if result := Run(o); result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
	}
}

func TestRateSpreadMakesClocksRunAtTheirOwnRates(t *testing.T) {
	const spread = 30
	c := New(Options{Seed: 8, RateSpread: spread})
	rates := map[int]bool{}
	for _, m := range c.members {
		if m.rate < 100-spread || m.rate > 100+spread {
			t.Errorf("node %d runs at %d%%, outside the spread", m.id, m.rate)
		}
		rates[m.rate] = true
	}
	if len(rates) < 2 {
		t.Fatalf("every clock runs at the same rate: %v", rates)
	}
	for _, m := range New(Options{Seed: 8}).members {
		if m.rate != 100 {
			t.Errorf("without RateSpread node %d runs at %d%%", m.id, m.rate)
		}
	}

	o := faulty(42)
	o.RateSpread = spread
	if first, second := Run(o), Run(o); first != second {
		t.Fatalf("the same seed gave two different runs:\n%+v\n%+v", first, second)
	}
}

func TestDriftMarginCoversTheWorstPairOfClocks(t *testing.T) {
	for electionTick := 10; electionTick <= 50; electionTick++ {
		if got := DriftMargin(electionTick, 0); got != 0 {
			t.Errorf("DriftMargin(%d, 0) = %d, want 0", electionTick, got)
		}
		for spread := 1; spread < 100; spread++ {
			lease := electionTick - DriftMargin(electionTick, spread)
			// The slow leader's lease, in simulated time, must not outlast the
			// fast follower's promise. One tick more would.
			if lease*(100+spread) > electionTick*(100-spread) {
				t.Errorf("ElectionTick %d, spread %d: a lease of %d ticks is too long", electionTick, spread, lease)
			}
			if (lease+1)*(100+spread) <= electionTick*(100-spread) {
				t.Errorf("ElectionTick %d, spread %d: a lease of %d ticks is shorter than it has to be", electionTick, spread, lease)
			}
		}
	}
}

// staleLeaseRead cuts a leader with a slow clock off from followers with fast
// ones, and reports whether it would still answer a get from its lease after
// the others have elected a new leader and committed a newer value.
func staleLeaseRead(t *testing.T, seed int64, spread, clockDrift int) bool {
	t.Helper()
	c := quiet(Options{Seed: seed, Nodes: 3, LeaseReads: true, ClockDrift: clockDrift})
	mustDo(t, c, 1, put("k", "old"))
	old := c.Leader()
	for _, m := range c.members {
		m.rate = 100 + spread
	}
	c.members[old].rate = 100 - spread
	c.Run(100)
	if c.Leader() != old {
		return false // the fast followers outran the heartbeats before the cut
	}
	c.Isolate(old)
	proposed := false
	for i := 0; i < 400 && c.Node(old).State() == raft.Leader; i++ {
		c.Tick()
		lead := c.Leader()
		if lead == old || lead == raft.None {
			continue
		}
		if !proposed {
			write := put("k", "new")
			write.Client, write.Seq = scriptedClient, 2
			_, _, proposed = c.Node(lead).Propose(kv.Encode(write))
		}
		if c.Store(lead).Read("k").Value == "new" && c.Node(old).LeaseRead(1) {
			if got := c.Store(old).Read("k").Value; got != "old" {
				t.Fatalf("seed %d: the cut-off leader has k=%q", seed, got)
			}
			return true
		}
	}
	return false
}

// Random faults do not line up a slow leader, fast followers and a quick
// election, so this builds that schedule. It has to go wrong without the
// margin, or passing with the margin would mean nothing.
func TestDriftingClocksBreakALeaseWithoutTheMargin(t *testing.T) {
	const spread, runs = 40, 200
	without, with := 0, 0
	for seed := int64(1); seed <= runs; seed++ {
		if staleLeaseRead(t, seed, spread, 0) {
			without++
		}
		if staleLeaseRead(t, seed, spread, DriftMargin(20, spread)) {
			with++
		}
	}
	if without == 0 {
		t.Error("no stale read without a margin: the schedule does not test anything")
	}
	if with != 0 {
		t.Errorf("%d of %d seeds served a stale read despite the margin", with, runs)
	}
	t.Logf("stale reads without the margin in %d of %d seeds", without, runs)
}

func TestRandomFaultsWithLeaseReadsOnDriftingClocks(t *testing.T) {
	leased := 0
	for seed := int64(1); seed <= int64(seeds(t, 80)); seed++ {
		o := faulty(seed)
		o.LeaseReads, o.Transfers = true, seed%2 == 0
		o.RateSpread = 10 + 10*int(seed%3)
		o.ClockDrift = DriftMargin(20, o.RateSpread)
		result := Run(o)
		if result.Violation != "" {
			t.Fatalf("seed %d: %s", seed, result.Violation)
		}
		leased += result.LeaseReads
	}
	if leased == 0 {
		t.Fatal("no get was answered from a lease")
	}
}
