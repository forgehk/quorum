package wal_test

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/forgehk/quorum/raft"
	"github.com/forgehk/quorum/sim"
	"github.com/forgehk/quorum/wal"
)

func open(t *testing.T, dir string) (*wal.WAL, *raft.Persistent) {
	t.Helper()
	w, p, err := wal.Open(dir, wal.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return w, p
}

func save(t *testing.T, w *wal.WAL, p *raft.Persistent) {
	t.Helper()
	if err := w.Save(p); err != nil {
		t.Fatal(err)
	}
}

// reopen closes w and reads the log back.
func reopen(t *testing.T, w *wal.WAL, dir string) (*wal.WAL, *raft.Persistent) {
	t.Helper()
	w.Close()
	return open(t, dir)
}

func clone(p *raft.Persistent) *raft.Persistent {
	c := *p
	c.Log = append([]raft.Entry(nil), p.Log...)
	return &c
}

func same(t *testing.T, got, want *raft.Persistent) {
	t.Helper()
	norm := func(p *raft.Persistent) raft.Persistent {
		c := *p
		if len(c.Log) == 0 {
			c.Log = nil
		}
		if len(c.Snapshot.Data) == 0 {
			c.Snapshot.Data = nil
		}
		return c
	}
	if g, w := norm(got), norm(want); !reflect.DeepEqual(g, w) {
		t.Fatalf("read back\n%+v\nwant\n%+v", g, w)
	}
}

func entry(index, term uint64, data string) raft.Entry {
	return raft.Entry{Index: index, Term: term, Data: []byte(data)}
}

func TestAFreshLogHoldsAnEmptyState(t *testing.T) {
	dir := t.TempDir()
	w, p := open(t, dir)
	same(t, p, raft.NewPersistent())
	_, p = reopen(t, w, dir)
	same(t, p, raft.NewPersistent())
}

func TestStateAndEntriesSurviveAReopen(t *testing.T) {
	dir := t.TempDir()
	w, p := open(t, dir)
	p.Term = 3
	p.Log = []raft.Entry{
		{Index: 1, Term: 1},                 // a leader's no-op: nil data
		{Index: 2, Term: 1, Data: []byte{}}, // empty, not nil
		entry(3, 3, "put k v"),
	}
	save(t, w, p)
	w, got := reopen(t, w, dir)
	same(t, got, p)

	// A vote cast later in the same term, with nothing else changed.
	p = got
	p.Vote = 2
	save(t, w, p)
	w, got = reopen(t, w, dir)
	same(t, got, p)

	p = got
	p.Vote = raft.None
	p.Term = 4
	p.Log = append(p.Log, entry(4, 4, "x"))
	save(t, w, p)
	want := clone(p)

	_, got = reopen(t, w, dir)
	same(t, got, want)
	if got.Log[0].Data != nil || got.Log[1].Data == nil {
		t.Fatal("nil and empty entry data were not told apart")
	}
}

func TestSavingAnUnchangedStateWritesNothing(t *testing.T) {
	w, p := open(t, t.TempDir())
	p.Term = 1
	p.Log = []raft.Entry{entry(1, 1, "a")}
	save(t, w, p)
	size := w.Size()
	save(t, w, p)
	if w.Size() != size {
		t.Fatalf("an unchanged state grew the log from %d to %d bytes", size, w.Size())
	}
}

func TestAnOverwrittenSuffixIsReplaced(t *testing.T) {
	dir := t.TempDir()
	w, p := open(t, dir)
	p.Term = 2
	p.Log = []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c"), entry(4, 2, "d")}
	save(t, w, p)

	// A new leader's log disagrees from index 3 on.
	p.Term = 3
	p.Log = append(p.Log[:2:2], entry(3, 3, "C"))
	save(t, w, p)
	w, got := reopen(t, w, dir)
	same(t, got, p)

	// A suffix cut with nothing new after it.
	p.Log = p.Log[:1]
	save(t, w, p)
	_, got = reopen(t, w, dir)
	same(t, got, p)
}

func TestASnapshotRewritesTheLog(t *testing.T) {
	dir := t.TempDir()
	w, p := open(t, dir)
	p.Term = 1
	for i := uint64(1); i <= 100; i++ {
		p.Log = append(p.Log, entry(i, 1, "some command data"))
	}
	save(t, w, p)
	before := w.Size()

	p.Log = append([]raft.Entry(nil), p.Log[90:]...)
	p.Snapshot = raft.Snapshot{Index: 90, Term: 1, Data: []byte("state machine at 90")}
	save(t, w, p)
	if w.Size() >= before/4 {
		t.Fatalf("the log is %d bytes after compaction, %d before", w.Size(), before)
	}
	w, got := reopen(t, w, dir)
	same(t, got, p)

	// A follower that installs a snapshot past its whole log.
	p.Log = nil
	p.Snapshot = raft.Snapshot{Index: 150, Term: 2, Data: []byte("state machine at 150")}
	p.Term = 2
	save(t, w, p)
	p.Log = []raft.Entry{entry(151, 2, "after")}
	save(t, w, p)
	_, got = reopen(t, w, dir)
	same(t, got, p)
}

// A crash during an append can leave any prefix of the last write on disk.
// Every such prefix must open, as the state from before that write.
func TestATornWriteAtAnyByteLeavesTheLastWholeState(t *testing.T) {
	dir := t.TempDir()
	w, p := open(t, dir)
	sizes := []int64{w.Size()}
	states := []*raft.Persistent{clone(p)}
	step := func(change func()) {
		change()
		save(t, w, p)
		sizes = append(sizes, w.Size())
		states = append(states, clone(p))
	}
	// One record per Save, so every boundary is a state that was saved.
	step(func() { p.Term = 1 })
	step(func() { p.Log = append(p.Log, raft.Entry{Index: 1, Term: 1}) })
	step(func() { p.Log = append(p.Log, entry(2, 1, "first")) })
	step(func() { p.Term, p.Vote = 2, 4 })
	step(func() { p.Log = append(p.Log, entry(3, 1, "second")) })
	step(func() { p.Log = p.Log[:2] })
	step(func() { p.Log = append(p.Log, entry(3, 2, "third, a little longer")) })
	w.Close()

	path := filepath.Join(dir, "raft.wal")
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for cut := int64(0); cut <= int64(len(full)); cut++ {
		if err := os.WriteFile(path, full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		last := 0
		for i, size := range sizes {
			if size <= cut {
				last = i
			}
		}
		w, got, err := wal.Open(dir, wal.Options{NoSync: true})
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		if cut < sizes[0] {
			// Not even the first state record survived: an empty state.
			same(t, got, raft.NewPersistent())
		} else {
			same(t, got, states[last])
			if w.Size() != sizes[last] {
				t.Fatalf("cut at %d: the torn tail was not cut off (%d bytes, want %d)", cut, w.Size(), sizes[last])
			}
		}
		// The log must take new writes after the cut.
		got.Term += 10
		if err := w.Save(got); err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		w.Close()
		w, again, err := wal.Open(dir, wal.Options{NoSync: true})
		if err != nil {
			t.Fatalf("cut at %d, after a new write: %v", cut, err)
		}
		same(t, again, got)
		w.Close()
	}
}

func TestDamageBeforeTheEndIsReportedNotDropped(t *testing.T) {
	dir := t.TempDir()
	w, p := open(t, dir)
	p.Term = 1
	save(t, w, p)
	afterState := w.Size()
	p.Log = []raft.Entry{entry(1, 1, "committed")}
	save(t, w, p)
	afterFirst := w.Size()
	p.Log = append(p.Log, entry(2, 1, "last"))
	save(t, w, p)
	w.Close()

	path := filepath.Join(dir, "raft.wal")
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	middle := append([]byte(nil), full...)
	middle[afterState+12] ^= 0x40 // inside the first entry's payload
	os.WriteFile(path, middle, 0o644)
	if _, _, err := wal.Open(dir, wal.Options{NoSync: true}); !errors.Is(err, wal.ErrCorrupt) {
		t.Fatalf("a damaged record in the middle gave %v, want ErrCorrupt", err)
	}

	tail := append([]byte(nil), full...)
	tail[len(tail)-1] ^= 0x40 // inside the last record: a torn write
	os.WriteFile(path, tail, 0o644)
	w, got, err := wal.Open(dir, wal.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(got.Log) != 1 || w.Size() != afterFirst {
		t.Fatalf("a damaged last record left %d entries and %d bytes", len(got.Log), w.Size())
	}
}

func faulty(seed int64) sim.Options {
	return sim.Options{Seed: seed, Ticks: 4000, FaultEvery: 150, SnapshotEvery: 40, DropRate: 0.05, DupRate: 0.02}
}

// Restarting from the log must give a node exactly the state it had in
// memory. The simulator is deterministic, so the same seed run with logs on
// disk and without must make the same choices and end with the same stats.
func TestTheSimulatorRunsTheSameFromDisk(t *testing.T) {
	n := 30
	if testing.Short() {
		n = 8
	}
	crashes := 0
	for seed := int64(1); seed <= int64(n); seed++ {
		memory := sim.Run(faulty(seed))
		o := faulty(seed)
		o.Dir = t.TempDir()
		disk := sim.Run(o)
		if disk.Violation != "" {
			t.Fatalf("seed %d with logs on disk: %s", seed, disk.Violation)
		}
		if disk != memory {
			t.Fatalf("seed %d ran differently from disk:\n%+v\n%+v", seed, disk, memory)
		}
		crashes += disk.Crashes
	}
	if crashes == 0 {
		t.Fatal("no node crashed, so no node restarted from its log")
	}
}
