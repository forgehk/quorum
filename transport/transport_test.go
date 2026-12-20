package transport

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/forgehk/quorum/raft"
)

func sampleMessages() []raft.Message {
	return []raft.Message{
		{},
		{Type: raft.MsgPreVote, From: 2, To: 0, Term: 7, LogIndex: 41, LogTerm: 6},
		{Type: raft.MsgVoteResp, From: 1, To: 2, Term: 1 << 40, Reject: true},
		{Type: raft.MsgVote, From: 0, To: 1, Term: 3, Transfer: true},
		{Type: raft.MsgApp, From: 0, To: 4, Term: 9, LogIndex: 100, LogTerm: 8, Commit: 99, Context: 12, Sent: 4000,
			Entries: []raft.Entry{
				{Index: 101, Term: 9},                 // the no-op: nil data
				{Index: 102, Term: 9, Data: []byte{}}, // an empty command is not the no-op
				{Index: 103, Term: 9, Data: []byte("put k1 v1")},
				{Index: 1<<64 - 1, Term: 1<<64 - 1, Data: bytes.Repeat([]byte{0xff}, 300)},
			}},
		{Type: raft.MsgAppResp, From: 3, To: 0, Term: 9, Reject: true, Match: 55, Hint: 60, Context: 12, Sent: 4000},
		{Type: raft.MsgSnap, From: 0, To: 2, Term: 5, Snapshot: &raft.Snapshot{Index: 900, Term: 4, Data: []byte("state")}},
		{Type: raft.MsgSnap, From: 0, To: 2, Term: 5, Snapshot: &raft.Snapshot{Index: 1, Term: 1}},
		{Type: raft.MsgTimeoutNow, From: raft.None, To: 1 << 30, Term: 2},
	}
}

func TestMessageRoundTrip(t *testing.T) {
	for i, m := range sampleMessages() {
		b := AppendMessage(nil, m)
		got, err := DecodeMessage(b)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("message %d: decoded\n%+v\nwant\n%+v", i, got, m)
		}
	}
}

func TestDecodeDoesNotAlias(t *testing.T) {
	m := raft.Message{Type: raft.MsgApp, Entries: []raft.Entry{{Index: 1, Term: 1, Data: []byte("abc")}},
		Snapshot: &raft.Snapshot{Data: []byte("xyz")}}
	b := AppendMessage(nil, m)
	got, err := DecodeMessage(b)
	if err != nil {
		t.Fatal(err)
	}
	for i := range b {
		b[i] = 0
	}
	if string(got.Entries[0].Data) != "abc" || string(got.Snapshot.Data) != "xyz" {
		t.Fatalf("decoded message changed with its buffer: %+v", got)
	}
}

func TestDecodeRejectsDamage(t *testing.T) {
	for i, m := range sampleMessages() {
		b := AppendMessage(nil, m)
		for cut := 0; cut < len(b); cut++ {
			if _, err := DecodeMessage(b[:cut]); !errors.Is(err, ErrMalformed) {
				t.Fatalf("message %d cut at %d of %d: err = %v", i, cut, len(b), err)
			}
		}
		if _, err := DecodeMessage(append(b, 0)); !errors.Is(err, ErrMalformed) {
			t.Fatalf("message %d with a trailing byte: err = %v", i, err)
		}
	}
	bad := map[string][]byte{
		"unknown type": {99},
		// An empty message is eleven one-byte varints, the flags, then the entry count.
		"unknown flags": append(AppendMessage(nil, raft.Message{})[:11:11], 0x80, 0),
		"forged count":  append(AppendMessage(nil, raft.Message{})[:12:12], 0xff, 0xff, 0xff, 0xff, 0x0f),
		"bad marker":    append(AppendMessage(nil, raft.Message{})[:12:12], 1, 1, 1, 7),
	}
	for name, b := range bad {
		if _, err := DecodeMessage(b); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
}

// FuzzDecode checks that no input panics the decoder or makes it allocate
// past the frame, and that whatever it accepts survives a round trip.
func FuzzDecode(f *testing.F) {
	for _, m := range sampleMessages() {
		f.Add(AppendMessage(nil, m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		again, err := DecodeMessage(AppendMessage(nil, m))
		if err != nil {
			t.Fatalf("re-encoding of an accepted message rejected: %v", err)
		}
		if !reflect.DeepEqual(again, m) {
			t.Fatalf("round trip changed %+v into %+v", m, again)
		}
	})
}

func TestSendNeverBlocks(t *testing.T) {
	// Reserve an address, then close it so that dials are refused.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	dead.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tr := New(Config{ID: 0, Addrs: map[int]string{1: deadAddr}, QueueSize: 8}, ln)
	defer tr.Close()

	start := time.Now()
	const n = 10000
	for i := 0; i < n; i++ {
		tr.Send(raft.Message{Type: raft.MsgApp, From: 0, To: 1, Term: uint64(i)})
	}
	tr.Send(raft.Message{From: 0, To: 7}) // not a peer
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Send blocked: %d messages took %v", n, d)
	}
	deadline := time.Now().Add(5 * time.Second)
	for tr.Dropped() < n+1 {
		if time.Now().After(deadline) {
			t.Fatalf("dropped %d of %d undeliverable messages", tr.Dropped(), n+1)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReceiverDropsMisaddressedConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tr := New(Config{ID: 0}, ln)
	defer tr.Close()

	c, err := net.Dial("tcp", tr.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	frame := func(m raft.Message) []byte {
		b := AppendMessage([]byte{0, 0, 0, 0}, m)
		b[0], b[1], b[2], b[3] = byte((len(b)-4)>>24), byte((len(b)-4)>>16), byte((len(b)-4)>>8), byte(len(b)-4)
		return b
	}
	c.Write(frame(raft.Message{Type: raft.MsgVote, From: 1, To: 0, Term: 3}))
	c.Write(frame(raft.Message{Type: raft.MsgVote, From: 1, To: 5, Term: 4}))
	c.Write(frame(raft.Message{Type: raft.MsgVote, From: 1, To: 0, Term: 5}))

	select {
	case m := <-tr.Recv():
		if m.Term != 3 {
			t.Fatalf("got %+v first", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message delivered")
	}
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	// The receiver closes with the third frame unread, so the close can arrive
	// as a reset instead of an end of file. Either is fine; a timeout is not.
	_, err = c.Read(make([]byte, 1))
	var ne net.Error
	if err == nil || errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("connection not closed after a misaddressed frame: %v", err)
	}
	select {
	case m := <-tr.Recv():
		t.Fatalf("delivered %+v after a misaddressed frame", m)
	case <-time.After(50 * time.Millisecond):
	}
}

// member drives one raft node from its own goroutine: ticks from a timer,
// messages from its transport, proposals and compactions through do.
type member struct {
	id    int
	tr    *Transport
	node  *raft.Node
	do    chan func(*raft.Node)
	stop  chan struct{}
	done  chan struct{}
	mu    sync.Mutex
	log   []raft.Apply
	state raft.StateType
}

func startMember(t *testing.T, id int, ln net.Listener, addrs map[int]string, p *raft.Persistent) *member {
	t.Helper()
	peers := make([]int, 0, len(addrs))
	for i := range addrs {
		peers = append(peers, i)
	}
	m := &member{
		id: id,
		tr: New(Config{ID: id, Addrs: addrs}, ln),
		node: raft.New(raft.Config{ID: id, Peers: peers, ElectionTick: 20, HeartbeatTick: 2,
			PreVote: true, CheckQuorum: true, Rand: rand.New(rand.NewSource(int64(id) + 1))}, p),
		do:   make(chan func(*raft.Node)),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	go m.run()
	return m
}

func (m *member) run() {
	defer close(m.done)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-tick.C:
			m.node.Tick()
		case msg := <-m.tr.Recv():
			m.node.Step(msg)
		case f := <-m.do:
			f(m.node)
		}
		// The Persistent lives in memory, so it is already up to date when
		// the messages that depend on it go out.
		for _, msg := range m.node.Messages() {
			m.tr.Send(msg)
		}
		applies := m.node.Applies()
		m.mu.Lock()
		m.log = append(m.log, applies...)
		m.state = m.node.State()
		m.mu.Unlock()
	}
}

func (m *member) shutdown() {
	close(m.stop)
	<-m.done
	m.tr.Close()
}

func (m *member) isLeader() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state == raft.Leader
}

// commands returns the commands applied since the last snapshot, the no-ops
// left out, and that snapshot, if any. A command that propose retried can be
// committed twice; only its first copy is kept.
func (m *member) commands() (snap *raft.Snapshot, cmds []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := map[string]bool{}
	for _, a := range m.log {
		switch {
		case a.Snapshot != nil:
			snap, cmds, seen = a.Snapshot, nil, map[string]bool{}
		case a.Entry.Data != nil && !seen[string(a.Entry.Data)]:
			seen[string(a.Entry.Data)] = true
			cmds = append(cmds, string(a.Entry.Data))
		}
	}
	return snap, cmds
}

func (m *member) applied(cmd string) bool {
	_, cmds := m.commands()
	for _, c := range cmds {
		if c == cmd {
			return true
		}
	}
	return false
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitLeader(t *testing.T, members map[int]*member) *member {
	t.Helper()
	var lead *member
	waitFor(t, "a leader", func() bool {
		for _, m := range members {
			if m != nil && m.isLeader() {
				lead = m
				return true
			}
		}
		return false
	})
	return lead
}

// propose hands cmd to the leader of the moment until that leader applies it.
// A leader deposed before it commits loses the proposal, so it is retried.
func propose(t *testing.T, members map[int]*member, cmd string) {
	t.Helper()
	waitFor(t, "the cluster to commit "+cmd, func() bool {
		lead := waitLeader(t, members)
		ok := make(chan bool, 1)
		select {
		case lead.do <- func(n *raft.Node) { _, _, accepted := n.Propose([]byte(cmd)); ok <- accepted }:
		case <-lead.done:
			return false
		}
		if !<-ok {
			return false
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if lead.applied(cmd) {
				return true
			}
			time.Sleep(2 * time.Millisecond)
		}
		return false
	})
}

func listeners(t *testing.T, n int) ([]net.Listener, map[int]string) {
	t.Helper()
	lns := make([]net.Listener, n)
	addrs := map[int]string{}
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i], addrs[i] = ln, ln.Addr().String()
	}
	return lns, addrs
}

func TestClusterOverTCP(t *testing.T) {
	lns, addrs := listeners(t, 3)
	members := map[int]*member{}
	for i, ln := range lns {
		members[i] = startMember(t, i, ln, addrs, raft.NewPersistent())
	}
	defer func() {
		for _, m := range members {
			m.shutdown()
		}
	}()

	var want []string
	for i := 0; i < 50; i++ {
		cmd := fmt.Sprintf("put k%d v%d", i%5, i)
		propose(t, members, cmd)
		want = append(want, cmd)
	}
	for id, m := range members {
		waitFor(t, fmt.Sprintf("node %d to apply %d commands", id, len(want)), func() bool {
			_, cmds := m.commands()
			return len(cmds) >= len(want)
		})
		if _, cmds := m.commands(); !reflect.DeepEqual(cmds, want) {
			t.Fatalf("node %d applied %q, want %q", id, cmds, want)
		}
	}
}

// TestRestartCatchesUpFromSnapshot stops a follower, compacts the leader's log
// past everything the follower has, and restarts the follower on the same
// address: it must come back through a snapshot sent over the connection, then
// the entries after it.
func TestRestartCatchesUpFromSnapshot(t *testing.T) {
	lns, addrs := listeners(t, 3)
	persistent := map[int]*raft.Persistent{}
	members := map[int]*member{}
	for i, ln := range lns {
		persistent[i] = raft.NewPersistent()
		members[i] = startMember(t, i, ln, addrs, persistent[i])
	}
	defer func() {
		for _, m := range members {
			m.shutdown()
		}
	}()

	for i := 0; i < 10; i++ {
		propose(t, members, fmt.Sprintf("before %d", i))
	}
	lead := waitLeader(t, members)
	var down *member
	for _, m := range members {
		if m != lead {
			down = m
			break
		}
	}
	waitFor(t, "the follower to catch up before it stops", func() bool {
		_, cmds := down.commands()
		return len(cmds) == 10
	})
	down.shutdown()
	delete(members, down.id)

	for i := 0; i < 10; i++ {
		propose(t, members, fmt.Sprintf("while down %d", i))
	}
	// A large snapshot, to cross many reads and writes of the connection.
	state := bytes.Repeat([]byte("snapshot state "), 1<<16)
	lead = waitLeader(t, members)
	compacted := make(chan uint64, 1)
	lead.do <- func(n *raft.Node) {
		n.Compact(n.Applied(), state)
		compacted <- n.Applied()
	}
	snapIndex := <-compacted
	for i := 0; i < 5; i++ {
		propose(t, members, fmt.Sprintf("after snapshot %d", i))
	}

	var ln net.Listener
	waitFor(t, "the old address to be free", func() bool {
		var err error
		ln, err = net.Listen("tcp", addrs[down.id])
		return err == nil
	})
	back := startMember(t, down.id, ln, addrs, persistent[down.id])
	members[down.id] = back

	waitFor(t, "the restarted node to catch up", func() bool {
		snap, cmds := back.commands()
		return snap != nil && len(cmds) == 5
	})
	snap, cmds := back.commands()
	if snap.Index < snapIndex || !bytes.Equal(snap.Data, state) {
		t.Fatalf("restarted node got snapshot at %d with %d bytes, want index >= %d with %d bytes",
			snap.Index, len(snap.Data), snapIndex, len(state))
	}
	for i, c := range cmds {
		if want := fmt.Sprintf("after snapshot %d", i); c != want {
			t.Fatalf("after the snapshot the restarted node applied %q, want %q", cmds, want)
		}
	}
}
