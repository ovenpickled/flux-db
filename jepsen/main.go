// flux-jepsen: a Jepsen-style fault-injection and linearizability test for Flux DB.
//
//	go run . -list
//	go run . -scenario control
//	go run . -scenario all
//
// It starts real ./server processes, runs concurrent clients against them while injecting
// faults (kill -9, a partitioned or slow replication link, promotion of a follower), records
// every operation, and asks Porcupine whether the history is linearizable.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	var cfg Config
	var scenario string
	var list bool
	flag.StringVar(&scenario, "scenario", "all", "scenario name, or \"all\"")
	flag.BoolVar(&list, "list", false, "list scenarios and exit")
	flag.StringVar(&cfg.ServerBin, "server", "../server", "path to the flux server binary")
	flag.StringVar(&cfg.OutDir, "out", "results", "directory for logs, history and timelines")
	flag.IntVar(&cfg.Clients, "clients", 5, "concurrent clients")
	flag.IntVar(&cfg.Keys, "keys", 3, "number of keys (fewer keys means more contention)")
	flag.Int64Var(&cfg.Seed, "seed", time.Now().UnixNano()%1_000_000, "random seed")
	flag.DurationVar(&cfg.Duration, "duration", 0, "override the scenario's duration")
	flag.IntVar(&cfg.Attempts, "attempts", 3, "tries for a scenario that is expected to find a violation")
	flag.StringVar(&cfg.Fsync, "fsync", "everysec", "server --fsync mode")
	flag.BoolVar(&cfg.Verbose, "v", false, "print the fault timeline as it happens")
	flag.Parse()

	if list {
		for _, s := range scenarios() {
			fmt.Printf("%-22s expect %-9s %s\n", s.Name, s.Expect, s.Desc)
		}
		return
	}
	abs, err := filepath.Abs(cfg.ServerBin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := os.Stat(abs); err != nil {
		fmt.Fprintf(os.Stderr, "server binary not found at %s: run `make server` first (or pass -server)\n", abs)
		os.Exit(2)
	}
	cfg.ServerBin = abs

	var todo []Scenario
	if scenario == "all" {
		todo = scenarios()
	} else if s, ok := findScenario(scenario); ok {
		todo = []Scenario{s}
	} else {
		fmt.Fprintf(os.Stderr, "unknown scenario %q (try -list)\n", scenario)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Printf("flux-jepsen: %d clients, %d keys, seed %d, fsync=%s\n\n", cfg.Clients, cfg.Keys, cfg.Seed, cfg.Fsync)
	failed := 0
	for _, sc := range todo {
		fmt.Printf("== %s\n   %s\n", sc.Name, sc.Desc)
		out, err := RunScenario(ctx, sc, cfg)
		if err != nil {
			fmt.Printf("   ERROR: %v\n\n", err)
			failed++
			continue
		}
		st := out.Stats
		fmt.Printf("   %d operations: %d writes (%d acknowledged, %d unknown outcome), %d reads; %d not sent, %d redirected\n",
			out.Ops, st.Writes, st.WritesAcked, st.WritesUnknown, st.Reads, st.NotSent, st.Redirected)
		for _, p := range out.Problems {
			fmt.Printf("   FAILED: %s\n", p)
		}
		for _, n := range out.Notes {
			fmt.Printf("   fact: %s\n", n)
		}
		fmt.Printf("   result: %s\n", out.Describe())
		verdict := "as expected"
		if !out.Met() {
			verdict = "UNEXPECTED"
			failed++
		}
		fmt.Printf("   expected: %s -> %s\n", sc.Expect, verdict)
		if out.Timeline != "" {
			fmt.Printf("   timeline: %s\n", out.Timeline)
		}
		fmt.Printf("   log:      %s\n\n", out.LogPath)
		if ctx.Err() != nil {
			break
		}
	}
	if failed > 0 {
		fmt.Printf("%d scenario(s) did not behave as expected\n", failed)
		os.Exit(1)
	}
	fmt.Println("all scenarios behaved as expected")
}
