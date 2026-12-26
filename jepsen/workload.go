package main

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anishathalye/porcupine"
)

// What goes into the checker for each operation.
type kvInput struct{ Op, Key, Value string } // Op is "set" or "get"
type kvOutput struct {
	Found bool
	Value string
}

type Stats struct {
	Writes, WritesAcked, WritesUnknown int
	Reads                              int
	NotSent, Redirected, OtherErrors   int
}

// Recorder collects the history using Jepsen's rules:
//
//   - a reply the client saw          -> a normal operation
//   - the command was never sent / was refused with "not leader" -> dropped (it did not happen)
//   - a write that was sent but never answered -> "unknown": it may take effect at any later
//     time, so it is recorded as still in progress at the end of the history
//   - a read that never answered -> dropped (it could not have told us anything)
type Recorder struct {
	t0       time.Time
	mu       sync.Mutex
	ops      []porcupine.Operation
	unknowns []int
	Stats    Stats

	pauseUntil atomic.Int64
}

func NewRecorder() *Recorder { return &Recorder{t0: time.Now()} }

func (r *Recorder) Now() int64 { return time.Since(r.t0).Nanoseconds() }

// PauseWrites makes clients issue reads instead of writes for the next d. A lost write can only
// be detected if something reads the stale value before a later write covers it up; this is the
// "operator checks the data after a failover" moment.
func (r *Recorder) PauseWrites(d time.Duration) { r.pauseUntil.Store(r.Now() + d.Nanoseconds()) }
func (r *Recorder) writesPaused() bool          { return r.Now() < r.pauseUntil.Load() }

func (r *Recorder) add(client int, in kvInput, out kvOutput, call, ret int64) {
	r.mu.Lock()
	r.ops = append(r.ops, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret})
	r.mu.Unlock()
}

func (r *Recorder) addUnknownWrite(client int, in kvInput, call int64) {
	r.mu.Lock()
	r.unknowns = append(r.unknowns, len(r.ops))
	r.ops = append(r.ops, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: kvOutput{}, Return: -1, Metadata: "unknown"})
	r.Stats.WritesUnknown++
	r.mu.Unlock()
}

func (r *Recorder) stat(f func(s *Stats)) {
	r.mu.Lock()
	f(&r.Stats)
	r.mu.Unlock()
}

// Finish closes the history: unknown writes stay open until just after the last event.
func (r *Recorder) Finish() []porcupine.Operation {
	r.mu.Lock()
	defer r.mu.Unlock()
	end := r.Now() + int64(time.Second)
	for _, i := range r.unknowns {
		r.ops[i].Return = end
	}
	r.unknowns = nil
	// Values are unique, so an unknown write that no read ever returned cannot affect the
	// verdict (it can always be placed after everything else). Dropping it keeps the
	// checker's search small when faults leave many of them.
	seen := map[string]bool{}
	for _, op := range r.ops {
		if op.Input.(kvInput).Op == "get" {
			seen[op.Output.(kvOutput).Value] = true
		}
	}
	var out []porcupine.Operation
	for _, op := range r.ops {
		if op.Metadata == "unknown" && !seen[op.Input.(kvInput).Value] {
			continue
		}
		out = append(out, op)
	}
	return out
}

// Client is one concurrent user. In async mode it writes to whichever node the cluster says
// is the leader and reads from readAddr. In Raft mode it keeps its own guess of the leader
// and corrects it from redirects and failures, like a real client would.
type Client struct {
	ID       int
	cl       *Cluster
	rec      *Recorder
	rng      *rand.Rand
	conns    map[string]*Conn
	seq      int
	readAddr func() string
	hint     int // Raft: the node this client believes is the leader
}

func NewClient(id int, cl *Cluster, rec *Recorder, seed int64, readAddr func() string) *Client {
	return &Client{ID: id, cl: cl, rec: rec, rng: rand.New(rand.NewSource(seed + int64(id))),
		conns: map[string]*Conn{}, readAddr: readAddr, hint: id % len(cl.Nodes)}
}

func (c *Client) target() string {
	if c.cl.Raft {
		return c.cl.Nodes[c.hint].Addr()
	}
	return c.cl.LeaderAddr()
}

func (c *Client) tryAnother() {
	if c.cl.Raft {
		c.hint = c.rng.Intn(len(c.cl.Nodes))
	}
}

func (c *Client) redirect(message string) {
	for i, n := range c.cl.Nodes {
		if strings.HasSuffix(message, "go to "+n.Addr()) {
			c.hint = i
			return
		}
	}
	c.tryAnother()
}

func (c *Client) conn(addr string) (*Conn, error) {
	if cn, ok := c.conns[addr]; ok {
		return cn, nil
	}
	cn, err := Dial(addr, 300*time.Millisecond)
	if err != nil {
		return nil, err
	}
	c.conns[addr] = cn
	return cn, nil
}

func (c *Client) drop(addr string) {
	if cn, ok := c.conns[addr]; ok {
		cn.Close()
		delete(c.conns, addr)
	}
}

func (c *Client) CloseAll() {
	for a := range c.conns {
		c.drop(a)
	}
}

const opTimeout = time.Second

func (c *Client) write(key string) {
	c.seq++
	val := fmt.Sprintf("c%d-%d", c.ID, c.seq) // unique, so any lost or stale value is attributable
	in := kvInput{Op: "set", Key: key, Value: val}
	addr := c.target()
	cn, err := c.conn(addr)
	if err != nil {
		c.rec.stat(func(s *Stats) { s.NotSent++ })
		c.tryAnother()
		time.Sleep(20 * time.Millisecond)
		return
	}
	c.rec.stat(func(s *Stats) { s.Writes++ })
	call := c.rec.Now()
	rep, sent, err := cn.Do(opTimeout, "set", key, val)
	ret := c.rec.Now()
	switch {
	case err != nil && !sent:
		c.drop(addr)
		c.tryAnother()
		c.rec.stat(func(s *Stats) { s.NotSent++; s.Writes-- })
	case err != nil:
		c.drop(addr)
		c.tryAnother()
		c.rec.addUnknownWrite(c.ID, in, call)
	case rep.IsErr() && rep.Code == errUnknownOutcome:
		c.tryAnother()
		c.rec.addUnknownWrite(c.ID, in, call)
	case rep.IsErr() && rep.Code == errNotLeader:
		c.redirect(rep.Str)
		c.rec.stat(func(s *Stats) { s.Redirected++; s.Writes-- })
		time.Sleep(20 * time.Millisecond)
	case rep.IsErr():
		if rep.Code == errUnavailable {
			c.tryAnother()
		}
		c.rec.stat(func(s *Stats) { s.OtherErrors++; s.Writes-- })
	default:
		c.rec.add(c.ID, in, kvOutput{}, call, ret)
		c.rec.stat(func(s *Stats) { s.WritesAcked++ })
	}
}

func (c *Client) read(key, addr string) {
	in := kvInput{Op: "get", Key: key}
	cn, err := c.conn(addr)
	if err != nil {
		c.rec.stat(func(s *Stats) { s.NotSent++ })
		c.tryAnother()
		time.Sleep(20 * time.Millisecond)
		return
	}
	call := c.rec.Now()
	rep, _, err := cn.Do(opTimeout, "get", key)
	ret := c.rec.Now()
	if err != nil {
		c.drop(addr) // outcome unknown, and a read that did not answer constrains nothing
		c.tryAnother()
		return
	}
	if rep.IsErr() {
		switch rep.Code {
		case errNotLeader:
			c.redirect(rep.Str)
		case errUnavailable:
			c.tryAnother()
		}
		c.rec.stat(func(s *Stats) { s.OtherErrors++ })
		return
	}
	c.rec.add(c.ID, in, kvOutput{Found: !rep.IsNil(), Value: rep.Str}, call, ret)
	c.rec.stat(func(s *Stats) { s.Reads++ })
}

func (c *Client) Run(ctx context.Context, keys []string, think time.Duration) {
	defer c.CloseAll()
	for ctx.Err() == nil {
		key := keys[c.rng.Intn(len(keys))]
		if c.rng.Intn(2) == 0 && !c.rec.writesPaused() {
			c.write(key)
		} else {
			addr := c.target()
			if !c.cl.Raft {
				addr = c.readAddr()
			}
			c.read(key, addr)
		}
		time.Sleep(think/2 + time.Duration(c.rng.Int63n(int64(think))))
	}
}

// WriteUntilAcked proves the healed cluster can still make progress.
func (c *Client) WriteUntilAcked(key string, timeout time.Duration) bool {
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); {
		before := c.rec.Stats.WritesAcked
		c.write(key)
		if c.rec.Stats.WritesAcked > before {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

// FinalReads reads every key from the leader once the cluster has healed: the cheapest way
// to catch an acknowledged write that was lost (the surviving value is older than the write).
// It returns the keys it could not read, since a skipped check must not look like a pass.
func (c *Client) FinalReads(keys []string) (unread []string) {
	for _, k := range keys {
		ok := false
		for attempt := 0; attempt < 50 && !ok; attempt++ {
			before := c.rec.Stats.Reads
			c.read(k, c.target())
			if ok = c.rec.Stats.Reads > before; !ok {
				time.Sleep(100 * time.Millisecond)
			}
		}
		if !ok {
			unread = append(unread, k)
		}
	}
	c.CloseAll()
	return unread
}
