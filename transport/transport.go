// Package transport carries raft messages between nodes over TCP.
//
// Raft tolerates lost, duplicated and reordered messages, so the transport
// promises none of those things. It promises only that Send never blocks the
// node: each peer has a bounded queue drained by its own goroutine, and a
// message that finds the queue full, or the peer unreachable, is dropped and
// counted. The node's timers and retries do the rest.
//
// Every message travels in one frame:
//
//	length   uint32  big endian, bytes that follow
//	message  see AppendMessage
//
// A connection carries messages one way, from the node that dialed it. A
// receiver that reads a frame it cannot decode, or one addressed to another
// node, closes the connection; the sender dials again on its next message.
package transport

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/forgehk/quorum/raft"
)

// ErrMalformed means a frame did not hold exactly one well-formed message.
var ErrMalformed = errors.New("transport: malformed message")

// DefaultMaxFrame is the largest frame accepted when Config.MaxFrame is zero.
// A snapshot travels in one message, so this bounds the state machine size.
const DefaultMaxFrame = 64 << 20

const (
	flagReject   = 1 << 0
	flagTransfer = 1 << 1
	flagSnapshot = 1 << 2
	knownFlags   = flagReject | flagTransfer | flagSnapshot
)

// AppendMessage appends the encoding of m to b. Integers are varints (node ids
// zigzag encoded, since None is -1). Byte slices are a marker byte, 0 for nil
// and 1 otherwise, then a length and the bytes: a nil entry is the no-op a new
// leader appends, and it must stay distinct from an empty command.
func AppendMessage(b []byte, m raft.Message) []byte {
	b = binary.AppendUvarint(b, uint64(m.Type))
	b = binary.AppendVarint(b, int64(m.From))
	b = binary.AppendVarint(b, int64(m.To))
	b = binary.AppendUvarint(b, m.Term)
	b = binary.AppendUvarint(b, m.LogIndex)
	b = binary.AppendUvarint(b, m.LogTerm)
	b = binary.AppendUvarint(b, m.Commit)
	b = binary.AppendUvarint(b, m.Match)
	b = binary.AppendUvarint(b, m.Hint)
	b = binary.AppendUvarint(b, m.Context)
	b = binary.AppendUvarint(b, m.Sent)
	var flags byte
	if m.Reject {
		flags |= flagReject
	}
	if m.Transfer {
		flags |= flagTransfer
	}
	if m.Snapshot != nil {
		flags |= flagSnapshot
	}
	b = append(b, flags)
	b = binary.AppendUvarint(b, uint64(len(m.Entries)))
	for _, e := range m.Entries {
		b = binary.AppendUvarint(b, e.Index)
		b = binary.AppendUvarint(b, e.Term)
		b = appendBytes(b, e.Data)
	}
	if m.Snapshot != nil {
		b = binary.AppendUvarint(b, m.Snapshot.Index)
		b = binary.AppendUvarint(b, m.Snapshot.Term)
		b = appendBytes(b, m.Snapshot.Data)
	}
	return b
}

func appendBytes(b, data []byte) []byte {
	if data == nil {
		return append(b, 0)
	}
	b = append(b, 1)
	b = binary.AppendUvarint(b, uint64(len(data)))
	return append(b, data...)
}

// DecodeMessage decodes one message that fills all of b. The message does not
// alias b.
func DecodeMessage(b []byte) (raft.Message, error) {
	d := decoder{b: b}
	var m raft.Message
	typ := d.uvarint()
	if typ > uint64(raft.MsgTimeoutNow) {
		return raft.Message{}, fmt.Errorf("%w: unknown type %d", ErrMalformed, typ)
	}
	m.Type = raft.MsgType(typ)
	m.From = d.id()
	m.To = d.id()
	m.Term = d.uvarint()
	m.LogIndex = d.uvarint()
	m.LogTerm = d.uvarint()
	m.Commit = d.uvarint()
	m.Match = d.uvarint()
	m.Hint = d.uvarint()
	m.Context = d.uvarint()
	m.Sent = d.uvarint()
	flags := d.byte()
	if flags&^knownFlags != 0 {
		d.fail("unknown flags")
	}
	m.Reject = flags&flagReject != 0
	m.Transfer = flags&flagTransfer != 0
	// Each entry takes at least three bytes, which bounds the count by what is
	// left and keeps a forged count from allocating.
	if n := d.uvarint(); n > 0 && d.err == nil {
		if n > uint64(len(d.b))/3 {
			d.fail("entry count exceeds frame")
		} else {
			m.Entries = make([]raft.Entry, n)
			for i := range m.Entries {
				m.Entries[i] = raft.Entry{Index: d.uvarint(), Term: d.uvarint(), Data: d.bytes()}
			}
		}
	}
	if flags&flagSnapshot != 0 {
		m.Snapshot = &raft.Snapshot{Index: d.uvarint(), Term: d.uvarint(), Data: d.bytes()}
	}
	if d.err == nil && len(d.b) > 0 {
		d.fail("trailing bytes")
	}
	if d.err != nil {
		return raft.Message{}, d.err
	}
	return m, nil
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) fail(why string) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s", ErrMalformed, why)
	}
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail("bad varint")
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) id() int {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b)
	if n <= 0 || v < raft.None || v > 1<<31-1 {
		d.fail("bad node id")
		return 0
	}
	d.b = d.b[n:]
	return int(v)
}

func (d *decoder) byte() byte {
	if d.err != nil {
		return 0
	}
	if len(d.b) == 0 {
		d.fail("short frame")
		return 0
	}
	c := d.b[0]
	d.b = d.b[1:]
	return c
}

func (d *decoder) bytes() []byte {
	switch d.byte() {
	case 0:
		return nil
	case 1:
	default:
		d.fail("bad bytes marker")
		return nil
	}
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.b)) {
		d.fail("length exceeds frame")
		return nil
	}
	out := make([]byte, n)
	copy(out, d.b)
	d.b = d.b[n:]
	return out
}

type Config struct {
	ID    int
	Addrs map[int]string // where each peer listens; ID's own entry is ignored

	QueueSize    int           // messages waiting per peer before Send drops; default 256
	MaxFrame     int           // largest frame read or written; default DefaultMaxFrame
	DialTimeout  time.Duration // default one second
	WriteTimeout time.Duration // a peer that takes longer to accept a write is dropped; default five seconds
}

// Transport sends a node's messages to its peers and delivers theirs on Recv.
type Transport struct {
	cfg   Config
	ln    net.Listener
	recv  chan raft.Message
	peers map[int]*peer

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once

	mu      sync.Mutex
	inbound map[net.Conn]struct{}

	dropped atomic.Uint64
}

type peer struct {
	id    int
	addr  string
	queue chan raft.Message

	mu   sync.Mutex
	conn net.Conn // nil while disconnected; Close closes it to unblock a write
}

// New starts a transport that accepts peers on ln. It owns ln from then on.
func New(cfg Config, ln net.Listener) *Transport {
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 256
	}
	if cfg.MaxFrame <= 0 {
		cfg.MaxFrame = DefaultMaxFrame
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 5 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{
		cfg:     cfg,
		ln:      ln,
		recv:    make(chan raft.Message, cfg.QueueSize),
		peers:   map[int]*peer{},
		ctx:     ctx,
		cancel:  cancel,
		inbound: map[net.Conn]struct{}{},
	}
	for id, addr := range cfg.Addrs {
		if id == cfg.ID {
			continue
		}
		p := &peer{id: id, addr: addr, queue: make(chan raft.Message, cfg.QueueSize)}
		t.peers[id] = p
		t.wg.Add(1)
		go t.sendLoop(p)
	}
	t.wg.Add(1)
	go t.acceptLoop()
	return t
}

// Listen listens on cfg.Addrs[cfg.ID] and starts a transport there.
func Listen(cfg Config) (*Transport, error) {
	ln, err := net.Listen("tcp", cfg.Addrs[cfg.ID])
	if err != nil {
		return nil, err
	}
	return New(cfg, ln), nil
}

// Addr is the address the transport accepts peers on.
func (t *Transport) Addr() net.Addr { return t.ln.Addr() }

// Recv delivers messages addressed to this node. It is closed by Close.
func (t *Transport) Recv() <-chan raft.Message { return t.recv }

// Dropped counts messages Send gave up on: queue full, unknown peer, peer
// unreachable, or a write that failed.
func (t *Transport) Dropped() uint64 { return t.dropped.Load() }

// Send queues m for m.To and returns at once. It is safe to call from any
// goroutine, and after Close, when it drops m.
func (t *Transport) Send(m raft.Message) {
	p, ok := t.peers[m.To]
	if !ok || t.ctx.Err() != nil {
		t.dropped.Add(1)
		return
	}
	select {
	case p.queue <- m:
	default:
		t.dropped.Add(1)
	}
}

// Close stops every goroutine, closes every connection and then Recv. Messages
// still queued are dropped.
func (t *Transport) Close() error {
	var err error
	t.once.Do(func() {
		t.cancel()
		err = t.ln.Close()
		t.mu.Lock()
		for c := range t.inbound {
			c.Close()
		}
		t.mu.Unlock()
		for _, p := range t.peers {
			p.mu.Lock()
			if p.conn != nil {
				p.conn.Close()
			}
			p.mu.Unlock()
		}
		t.wg.Wait()
		close(t.recv)
	})
	return err
}

func (t *Transport) acceptLoop() {
	defer t.wg.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			if t.ctx.Err() != nil {
				return
			}
			// A transient error such as running out of descriptors: back off
			// rather than spin.
			select {
			case <-t.ctx.Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
			continue
		}
		t.mu.Lock()
		if t.ctx.Err() != nil {
			t.mu.Unlock()
			c.Close()
			return
		}
		t.inbound[c] = struct{}{}
		t.mu.Unlock()
		t.wg.Add(1)
		go t.readLoop(c)
	}
}

func (t *Transport) readLoop(c net.Conn) {
	defer t.wg.Done()
	defer func() {
		t.mu.Lock()
		delete(t.inbound, c)
		t.mu.Unlock()
		c.Close()
	}()
	r := bufio.NewReader(c)
	var hdr [4]byte
	var buf []byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n == 0 || uint64(n) > uint64(t.cfg.MaxFrame) {
			return
		}
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(r, buf); err != nil {
			return
		}
		m, err := DecodeMessage(buf)
		if err != nil || m.To != t.cfg.ID {
			return
		}
		select {
		case t.recv <- m:
		case <-t.ctx.Done():
			return
		}
	}
}

func (t *Transport) sendLoop(p *peer) {
	defer t.wg.Done()
	var (
		w       *bufio.Writer
		frame   []byte
		backoff time.Duration
		retryAt time.Time
	)
	disconnect := func() {
		p.mu.Lock()
		if p.conn != nil {
			p.conn.Close()
			p.conn = nil
		}
		p.mu.Unlock()
		w = nil
	}
	defer disconnect()
	for {
		var m raft.Message
		select {
		case <-t.ctx.Done():
			return
		case m = <-p.queue:
		}
		if w == nil {
			// While a peer is down, its messages are stale by the time it is
			// back; drop them instead of redialing for each one.
			if time.Now().Before(retryAt) {
				t.dropped.Add(1)
				continue
			}
			d := net.Dialer{Timeout: t.cfg.DialTimeout}
			c, err := d.DialContext(t.ctx, "tcp", p.addr)
			if err != nil {
				backoff = min(max(2*backoff, 10*time.Millisecond), time.Second)
				retryAt = time.Now().Add(backoff)
				t.dropped.Add(1)
				continue
			}
			p.mu.Lock()
			if t.ctx.Err() != nil {
				p.mu.Unlock()
				c.Close()
				return
			}
			p.conn = c
			p.mu.Unlock()
			backoff = 0
			w = bufio.NewWriter(c)
		}
		frame = AppendMessage(append(frame[:0], 0, 0, 0, 0), m)
		if len(frame)-4 > t.cfg.MaxFrame {
			t.dropped.Add(1)
			continue
		}
		binary.BigEndian.PutUint32(frame, uint32(len(frame)-4))
		p.mu.Lock()
		c := p.conn
		p.mu.Unlock()
		c.SetWriteDeadline(time.Now().Add(t.cfg.WriteTimeout))
		_, err := w.Write(frame)
		// Flush once the queue is empty, so a burst of appends shares writes.
		if err == nil && len(p.queue) == 0 {
			err = w.Flush()
		}
		if err != nil {
			t.dropped.Add(1)
			disconnect()
		}
	}
}
