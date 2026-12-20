package main

import (
	"context"
	"fmt"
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
	ReadFromFollower bool
	Nemesis          func(r *Run)
}

// Run is what a nemesis gets to work with.
type Run struct {
	C     *Cluster
	Rec   *Recorder
	Ctx   context.Context
	start time.Time
	Logf  func(format string, a ...any)

	mu    sync.Mutex
	notes []string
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

func scenarios() []Scenario {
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

func findScenario(name string) (Scenario, bool) {
	for _, s := range scenarios() {
		if s.Name == name {
			return s, true
		}
	}
	return Scenario{}, false
}
