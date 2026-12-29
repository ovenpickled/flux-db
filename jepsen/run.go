package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Config struct {
	ServerBin string
	OutDir    string
	Clients   int
	Keys      int
	Seed      int64
	Duration  time.Duration // 0: the scenario's own
	Attempts  int           // tries for a scenario that is expected to find a violation
	Fsync     string
	Verbose   bool
}

type Outcome struct {
	Scenario Scenario
	Verdict  Verdict
	Stats    Stats
	Ops      int
	Timeline string
	LogPath  string
	Attempt  int
	Notes    []string
	Problems []string // failures other than the linearizability verdict
}

// Met reports whether the checker said what the scenario expected.
func (o *Outcome) Met() bool {
	if len(o.Problems) > 0 {
		return false
	}
	if o.Scenario.Expect == "violation" {
		return o.Verdict.Result == "Illegal"
	}
	return o.Verdict.Linearizable()
}

func (o *Outcome) Describe() string {
	switch o.Verdict.Result {
	case "Ok":
		return "LINEARIZABLE"
	case "Illegal":
		return "NOT LINEARIZABLE (keys: " + strings.Join(o.Verdict.BadKeys, ", ") + ")"
	}
	return "INCONCLUSIVE (checker timed out)"
}

func RunScenario(ctx context.Context, sc Scenario, cfg Config) (*Outcome, error) {
	attempts := 1
	if sc.Expect == "violation" && cfg.Attempts > 1 {
		attempts = cfg.Attempts
	}
	var out *Outcome
	for a := 1; a <= attempts; a++ {
		var err error
		out, err = runOnce(ctx, sc, cfg, cfg.Seed+int64(a)*1000, a)
		if err != nil {
			return nil, err
		}
		if out.Met() || ctx.Err() != nil {
			break
		}
		if a < attempts {
			fmt.Printf("   attempt %d found no violation (the fault window can be missed); trying again\n", a)
		}
	}
	return out, nil
}

type historyRow struct {
	Client  int    `json:"client"`
	Op      string `json:"op"`
	Key     string `json:"key"`
	Value   string `json:"value,omitempty"`
	Found   *bool  `json:"found,omitempty"`
	Call    int64  `json:"call_ns"`
	Return  int64  `json:"return_ns"`
	Unknown bool   `json:"unknown_outcome,omitempty"`
}

func runOnce(parent context.Context, sc Scenario, cfg Config, seed int64, attempt int) (*Outcome, error) {
	dir := filepath.Join(cfg.OutDir, sc.Name)
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	logPath := filepath.Join(dir, "run.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	defer logFile.Close()
	var lmu sync.Mutex
	t0 := time.Now()
	logf := func(format string, a ...any) {
		line := fmt.Sprintf("[%5.2fs] %s\n", time.Since(t0).Seconds(), fmt.Sprintf(format, a...))
		lmu.Lock()
		defer lmu.Unlock()
		_, _ = logFile.WriteString(line)
		if cfg.Verbose {
			fmt.Print("   " + line)
		}
	}

	nodes := sc.Nodes
	var cl *Cluster
	if sc.Raft {
		cl, err = NewRaftCluster(cfg.ServerBin, dir, nodes, logf)
	} else {
		cl, err = NewCluster(cfg.ServerBin, dir, nodes, cfg.Fsync, logf)
	}
	if err != nil {
		return nil, err
	}
	defer cl.Shutdown()
	if sc.SnapshotEvery > 0 {
		for _, n := range cl.Nodes {
			n.Extra = append(n.Extra, "--raft-snapshot-entries", strconv.Itoa(sc.SnapshotEvery))
		}
	}
	if err := cl.Start(); err != nil {
		return nil, fmt.Errorf("starting the cluster: %w", err)
	}
	logf("cluster up: leader %s, %d follower(s)", cl.Leader().Name, nodes-1)

	rec := NewRecorder()
	duration := sc.Duration
	if cfg.Duration > 0 {
		duration = cfg.Duration
	}
	runCtx, cancel := context.WithTimeout(parent, duration)
	defer cancel()

	keys := make([]string, cfg.Keys)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%d", i)
	}
	readAddr := func() string {
		if sc.ReadFromFollower {
			return cl.FollowerAddr()
		}
		return cl.LeaderAddr()
	}

	var wg sync.WaitGroup
	for i := 0; i < cfg.Clients; i++ {
		c := NewClient(i, cl, rec, seed, readAddr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.Run(runCtx, keys, 4*time.Millisecond)
		}()
	}
	run := &Run{C: cl, Rec: rec, Ctx: runCtx, Rng: rand.New(rand.NewSource(seed)), Keys: keys, start: time.Now(),
		Logf: func(f string, a ...any) { logf(f, a...) }}
	wg.Add(1)
	go func() {
		defer wg.Done()
		sc.Nemesis(run)
	}()
	wg.Wait()

	// heal everything, then read every key once from the leader
	cl.UnblockLinks()
	cl.SetLinkDelay(0)
	time.Sleep(300 * time.Millisecond)
	logf("workload over; final reads from the leader")
	final := NewClient(900, cl, rec, seed, cl.LeaderAddr)
	if sc.Raft && !final.WriteUntilAcked(keys[0], 10*time.Second) {
		run.Fail("no write could be committed after all faults healed")
	}
	if unread := final.FinalReads(keys); len(unread) > 0 {
		run.Fail("final reads failed for %s", strings.Join(unread, ", "))
	}

	history := rec.Finish()
	logf("checking %d operations", len(history))
	verdict := Check(history, 90*time.Second)

	rows := make([]historyRow, 0, len(history))
	for _, op := range history {
		in := op.Input.(kvInput)
		out := op.Output.(kvOutput)
		row := historyRow{Client: op.ClientId, Op: in.Op, Key: in.Key, Value: in.Value, Call: op.Call, Return: op.Return}
		if in.Op == "get" {
			f := out.Found
			row.Found, row.Value = &f, out.Value
		}
		if op.Metadata == "unknown" {
			row.Unknown = true
		}
		rows = append(rows, row)
	}
	if b, err := json.MarshalIndent(rows, "", " "); err == nil {
		_ = os.WriteFile(filepath.Join(dir, "history.json"), b, 0o644)
	}
	timeline := filepath.Join(dir, "timeline.html")
	if err := WriteTimeline(verdict, timeline); err != nil {
		logf("could not write the timeline: %v", err)
		timeline = ""
	}
	return &Outcome{Scenario: sc, Verdict: verdict, Stats: rec.Stats, Ops: len(history),
		Timeline: timeline, LogPath: logPath, Attempt: attempt, Notes: run.Notes(), Problems: run.Problems()}, nil
}
