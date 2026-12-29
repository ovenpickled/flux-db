package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Scenario is one fault schedule plus what we expect the checker to say about it.
//
// Expect "pass" means the system must stay linearizable under this fault. Expect "violation"
// means the fault exposes a known weakness (asynchronous replication) and the checker must
// catch it: a scenario that should fail but passes would mean the harness cannot see
// the problem, which is as important to know as the problem itself.
type Scenario struct {
	Name             string
	Desc             string
	Expect           string // "pass" | "violation"
	Duration         time.Duration
	Nodes            int
	Raft             bool
	SnapshotEvery    int // Raft: applied entries between snapshots (0: the default)
	ReadFromFollower bool
	Nemesis          func(r *Run)
}

// Run is what a nemesis gets to work with.
type Run struct {
	C     *Cluster
	Rec   *Recorder
	Ctx   context.Context
	Rng   *rand.Rand // for the nemesis goroutine only
	Keys  []string
	start time.Time
	Logf  func(format string, a ...any)

	mu       sync.Mutex
	notes    []string
	problems []string
}

// Fail records that the run did not meet a requirement, whatever the checker says.
func (r *Run) Fail(format string, a ...any) {
	msg := fmt.Sprintf(format, a...)
	r.mu.Lock()
	r.problems = append(r.problems, msg)
	r.mu.Unlock()
	r.Logf("FAILED: %s", msg)
}

func (r *Run) Problems() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.problems...)
}

func (r *Run) acked() (n int) {
	r.Rec.stat(func(s *Stats) { n = s.WritesAcked })
	return n
}

// Note records a fact worth printing in the summary (and in the log).
func (r *Run) Note(format string, a ...any) {
	msg := fmt.Sprintf(format, a...)
	r.mu.Lock()
	r.notes = append(r.notes, msg)
	r.mu.Unlock()
	r.Logf("%s", msg)
}

func (r *Run) Notes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.notes...)
}

// At sleeps until d after the start of the workload. It returns false if the run ended first.
func (r *Run) At(d time.Duration) bool {
	t := time.NewTimer(time.Until(r.start.Add(d)))
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-r.Ctx.Done():
		return false
	}
}

// probes connects one client per key to node n. The returned function makes each send a
// read (recorded in the history like any other) and returns a group to wait for them.
func (r *Run) probes(n *Node) func() *sync.WaitGroup {
	addr := n.Addr()
	var clients []*Client
	for k := range r.Keys {
		c := NewClient(800+k, r.C, r.Rec, int64(k), nil)
		if _, err := c.conn(addr); err != nil {
			r.Logf("probe could not connect: %v", err)
		}
		clients = append(clients, c)
	}
	return func() *sync.WaitGroup {
		wg := &sync.WaitGroup{}
		for k, c := range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.CloseAll()
				c.read(r.Keys[k], addr)
			}()
		}
		return wg
	}
}

func scenarios() []Scenario {
	return append(asyncScenarios(), raftScenarios()...)
}

func asyncScenarios() []Scenario {
	return []Scenario{
		{
			Name:     "control",
			Desc:     "no faults: the harness and checker must not invent problems",
			Expect:   "pass",
			Duration: 6 * time.Second,
			Nodes:    2,
			Nemesis:  func(r *Run) {},
		},
		{
			Name:     "leader-crash-restart",
			Desc:     "kill -9 the leader, restart it on the same data directory: acknowledged writes must survive",
			Expect:   "pass",
			Duration: 8 * time.Second,
			Nodes:    2,
			Nemesis: func(r *Run) {
				if !r.At(2 * time.Second) {
					return
				}
				r.Logf("kill -9 leader %s", r.C.Leader().Name)
				r.C.Leader().Kill()
				if !r.At(3 * time.Second) {
					return
				}
				r.Logf("restart leader %s on the same data directory", r.C.Leader().Name)
				if err := r.C.Leader().Start(""); err != nil {
					r.Logf("restart failed: %v", err)
				}
			},
		},
		{
			Name:     "failover-async",
			Desc:     "partition the replication link, kill the leader, promote the follower: acknowledged writes are lost",
			Expect:   "violation",
			Duration: 9 * time.Second,
			Nodes:    2,
			Nemesis: func(r *Run) {
				if !r.At(2 * time.Second) {
					return
				}
				old := r.C.Leader()
				r.Logf("partition: replication link to the follower is cut (the leader keeps acknowledging writes)")
				r.C.BlockLinks()
				if !r.At(2700 * time.Millisecond) {
					return
				}
				var leaderLast int64 = -1
				if ri, err := old.Role(); err == nil {
					leaderLast = ri.LastIndex
				}
				r.Logf("kill -9 leader %s: whatever was not replicated dies with it", old.Name)
				old.Kill()
				if !r.At(2800 * time.Millisecond) {
					return
				}
				if fr, err := r.C.Nodes[1].Role(); err == nil && leaderLast >= 0 {
					r.Note("the leader's log had %d records when it was killed; the follower had %d: %d acknowledged writes existed only on the dead leader",
						leaderLast, fr.LastIndex, leaderLast-fr.LastIndex)
				}
				r.Logf("promote follower to leader (replicaof no one) and point clients at it")
				if err := r.C.Promote(1); err != nil {
					r.Logf("promote failed: %v", err)
				}
				for i := 2; i < len(r.C.Nodes); i++ {
					_ = r.C.Follow(i)
				}
				// like an operator checking the data after a failover: read before writing again
				r.Rec.PauseWrites(400 * time.Millisecond)
				if !r.At(4 * time.Second) {
					return
				}
				r.Logf("heal the partition")
				r.C.UnblockLinks()
				if !r.At(5 * time.Second) {
					return
				}
				r.Logf("operator wipes the old leader and re-adds it as a follower of the new leader")
				_ = old.Wipe()
				if err := old.Start(r.C.Leader().Addr()); err != nil {
					r.Logf("restart of old leader failed: %v", err)
				}
			},
		},
		{
			Name:             "stale-follower-reads",
			Desc:             "read from the follower over a slow replication link: reads return old values",
			Expect:           "violation",
			Duration:         6 * time.Second,
			Nodes:            2,
			ReadFromFollower: true,
			Nemesis: func(r *Run) {
				r.Logf("replication link delayed by 150ms (no other fault)")
				r.C.SetLinkDelay(150 * time.Millisecond)
			},
		},
	}
}

func raftScenarios() []Scenario {
	return []Scenario{
		{
			Name: "raft-control", Desc: "Raft, 3 nodes, no faults", Expect: "pass",
			Duration: 5 * time.Second, Nodes: 3, Raft: true,
			Nemesis: func(r *Run) {},
		},
		{
			Name: "raft-leader-kill", Desc: "Raft: kill -9 whichever node leads, three times, restarting each",
			Expect: "pass", Duration: 10 * time.Second, Nodes: 3, Raft: true,
			Nemesis: func(r *Run) {
				for at := 2 * time.Second; at < 9*time.Second; at += 2500 * time.Millisecond {
					if !r.At(at) {
						return
					}
					i := r.C.FindLeader(time.Second, -1)
					if i < 0 {
						r.Fail("no leader %s into the run", at)
						return
					}
					r.Logf("kill -9 leader %s", r.C.Nodes[i].Name)
					r.C.Nodes[i].Kill()
					r.At(at + time.Second)
					if err := r.C.Nodes[i].Start(""); err != nil {
						r.Fail("restart of %s: %v", r.C.Nodes[i].Name, err)
					}
				}
			},
		},
		{
			Name: "raft-leader-partition", Desc: "Raft: cut the leader off; the majority must carry on and the old leader must not serve",
			Expect: "pass", Duration: 9 * time.Second, Nodes: 3, Raft: true,
			Nemesis: func(r *Run) {
				if !r.At(2 * time.Second) {
					return
				}
				i := r.C.FindLeader(time.Second, -1)
				if i < 0 {
					r.Fail("no leader to partition")
					return
				}
				r.Logf("isolate leader %s (clients can still reach it)", r.C.Nodes[i].Name)
				r.C.Isolate(i)
				if !r.At(4 * time.Second) {
					return
				}
				before := r.acked()
				if !r.At(6 * time.Second) {
					return
				}
				n := r.acked() - before
				if n == 0 {
					r.Fail("the majority side acknowledged nothing while the old leader was cut off")
				}
				r.Note("%d writes acknowledged by the majority between 4s and 6s of the partition", n)
				r.Logf("heal")
				r.C.UnblockLinks()
			},
		},
		{
			Name: "raft-failover", Desc: "the failover-async schedule on Raft: partition, kill the leader, rejoin it with its data",
			Expect: "pass", Duration: 9 * time.Second, Nodes: 3, Raft: true,
			Nemesis: func(r *Run) {
				if !r.At(2 * time.Second) {
					return
				}
				i := r.C.FindLeader(time.Second, -1)
				if i < 0 {
					r.Fail("no leader to partition")
					return
				}
				r.C.Isolate(i)
				if !r.At(2700 * time.Millisecond) {
					return
				}
				r.Logf("kill -9 old leader %s", r.C.Nodes[i].Name)
				r.C.Nodes[i].Kill()
				if r.C.FindLeader(3*time.Second, i) < 0 {
					r.Fail("the two remaining nodes elected no leader")
				}
				r.Rec.PauseWrites(400 * time.Millisecond)
				if !r.At(5 * time.Second) {
					return
				}
				r.C.UnblockLinks()
				r.Logf("heal and restart %s on the same data directory (no wipe)", r.C.Nodes[i].Name)
				if err := r.C.Nodes[i].Start(""); err != nil {
					r.Fail("restart: %v", err)
				}
			},
		},
		{
			Name: "raft-leader-pause", Desc: "Raft: freeze and cut off the leader until another takes over, then wake it",
			Expect: "pass", Duration: 10 * time.Second, Nodes: 3, Raft: true,
			Nemesis: func(r *Run) {
				for at := 2 * time.Second; at < 9*time.Second; at += 2500 * time.Millisecond {
					if !r.At(at) {
						return
					}
					i := r.C.FindLeader(time.Second, -1)
					if i < 0 {
						r.Fail("no leader %s into the run", at)
						return
					}
					// probe clients connect while the node can still accept them
					probes := r.probes(r.C.Nodes[i])
					r.Logf("SIGSTOP and isolate leader %s", r.C.Nodes[i].Name)
					r.C.Nodes[i].Pause()
					r.C.Isolate(i)
					r.At(at + 1500*time.Millisecond)
					r.Logf("SIGCONT %s, still cut off: it believes it is the leader", r.C.Nodes[i].Name)
					// reads that are already waiting when it wakes, after others moved on
					answered := probes()
					time.Sleep(50 * time.Millisecond)
					r.C.Nodes[i].Resume()
					answered.Wait()
					r.At(at + 2100*time.Millisecond)
					r.C.UnblockLinks()
				}
			},
		},
		{
			Name: "raft-chaos", Desc: "Raft, 5 nodes: random kills, restarts, isolations and heals", Expect: "pass",
			Duration: 15 * time.Second, Nodes: 5, Raft: true,
			Nemesis: chaos,
		},
		{
			Name: "raft-snapshot", Desc: "Raft: a follower misses thousands of writes and must be sent a snapshot",
			Expect: "pass", Duration: 9 * time.Second, Nodes: 3, Raft: true, SnapshotEvery: 100,
			Nemesis: snapshotCatchUp,
		},
		{
			Name: "raft-snapshot-chaos", Desc: "the raft-chaos faults while logs are compacted every 20 entries", Expect: "pass",
			Duration: 15 * time.Second, Nodes: 5, Raft: true, SnapshotEvery: 20,
			Nemesis: chaos,
		},
	}
}

// chaos injects random kills, restarts, isolations and heals.
func chaos(r *Run) {
	faults := 0
	for at := time.Second; at < 14*time.Second; at += time.Duration(400+r.Rng.Intn(800)) * time.Millisecond {
		if !r.At(at) {
			break
		}
		var down []*Node
		for _, n := range r.C.Nodes {
			if !n.Running() {
				down = append(down, n)
			}
		}
		i := r.Rng.Intn(len(r.C.Nodes))
		if l := r.C.FindLeader(0, -1); l >= 0 && r.Rng.Intn(2) == 0 {
			i = l // aim at the leader half of the time
		}
		switch r.Rng.Intn(4) {
		case 0:
			if len(down) < 2 && r.C.Nodes[i].Running() {
				r.Logf("kill -9 %s", r.C.Nodes[i].Name)
				r.C.Nodes[i].Kill()
				faults++
			}
		case 1:
			if len(down) > 0 {
				r.Logf("restart %s", down[0].Name)
				if err := down[0].Start(""); err != nil {
					r.Fail("restart: %v", err)
				}
			}
		case 2:
			r.Logf("isolate %s", r.C.Nodes[i].Name)
			r.C.UnblockLinks()
			r.C.Isolate(i)
			faults++
		default:
			r.Logf("heal")
			r.C.UnblockLinks()
		}
	}
	for _, n := range r.C.Nodes {
		if !n.Running() {
			if err := n.Start(""); err != nil {
				r.Fail("restart: %v", err)
			}
		}
	}
	r.Note("%d kills and isolations injected", faults)
}

// snapshotCatchUp keeps a follower down long enough that the log it needs is gone.
func snapshotCatchUp(r *Run) {
	if !r.At(1500 * time.Millisecond) {
		return
	}
	lead := r.C.FindLeader(time.Second, -1)
	if lead < 0 {
		r.Fail("no leader")
		return
	}
	follower := r.C.Nodes[(lead+1)%len(r.C.Nodes)]
	r.Logf("kill -9 follower %s", follower.Name)
	follower.Kill()
	if !r.At(5 * time.Second) {
		return
	}
	r.Logf("restart %s, now far behind", follower.Name)
	if err := follower.Start(""); err != nil {
		r.Fail("restart: %v", err)
		return
	}
	if !r.At(7 * time.Second) {
		return
	}
	log, err := os.ReadFile(follower.LogPath)
	if err != nil || !strings.Contains(string(log), "installed snapshot") {
		r.Fail("%s caught up without a snapshot, so this run proved nothing", follower.Name)
	}
	// about 100-150 entries of roughly 50 bytes should be all that is left
	for _, n := range r.C.Nodes {
		st, err := os.Stat(filepath.Join(n.DataDir, "wal.log"))
		if err != nil {
			r.Fail("%v", err)
		} else if st.Size() > 64<<10 {
			r.Fail("%s: log is %d bytes, compaction is not keeping it bounded", n.Name, st.Size())
		} else {
			r.Note("%s log: %d bytes after %d acknowledged writes", n.Name, st.Size(), r.acked())
		}
	}
}

func findScenario(name string) (Scenario, bool) {
	for _, s := range scenarios() {
		if s.Name == name {
			return s, true
		}
	}
	return Scenario{}, false
}
