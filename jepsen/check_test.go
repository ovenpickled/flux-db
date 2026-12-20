package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func set(client int, key, val string, call, ret int64) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Input: kvInput{Op: "set", Key: key, Value: val},
		Call: call, Output: kvOutput{}, Return: ret}
}

func get(client int, key string, found bool, val string, call, ret int64) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Input: kvInput{Op: "get", Key: key},
		Call: call, Output: kvOutput{Found: found, Value: val}, Return: ret}
}

const forever = int64(1 << 40) // an unknown write stays open until the end of the history

func verdict(ops ...porcupine.Operation) Verdict { return Check(ops, 10*time.Second) }

func TestAcceptsASimpleSequentialHistory(t *testing.T) {
	v := verdict(
		get(0, "a", false, "", 0, 5),
		set(0, "a", "1", 10, 20),
		get(1, "a", true, "1", 30, 40),
	)
	if !v.Linearizable() {
		t.Fatalf("rejected a sequential history: %v", v.Result)
	}
}

func TestAReadConcurrentWithAWriteMaySeeEitherValue(t *testing.T) {
	for _, tc := range []struct {
		found bool
		val   string
	}{{false, ""}, {true, "1"}} {
		v := verdict(
			set(0, "a", "1", 0, 100),
			get(1, "a", tc.found, tc.val, 10, 20),
		)
		if !v.Linearizable() {
			t.Fatalf("rejected a concurrent read returning %+v", tc)
		}
	}
}

func TestRejectsAStaleReadAfterAnAcknowledgedWrite(t *testing.T) {
	v := verdict(
		set(0, "a", "1", 0, 10),
		get(1, "a", false, "", 20, 30), // started after the write returned, saw nothing
	)
	if v.Linearizable() {
		t.Fatal("accepted a stale read")
	}
}

func TestRejectsAnAcknowledgedWriteThatWasLost(t *testing.T) {
	v := verdict(
		set(0, "a", "1", 0, 10),
		set(0, "a", "2", 20, 30),       // acknowledged ...
		get(1, "a", true, "1", 40, 50), // ... but a later read still sees the old value
	)
	if v.Linearizable() {
		t.Fatal("accepted a history in which an acknowledged write vanished")
	}
}

func TestRejectsAValueNobodyWrote(t *testing.T) {
	if verdict(set(0, "a", "1", 0, 10), get(1, "a", true, "zzz", 20, 30)).Linearizable() {
		t.Fatal("accepted a read of a value that was never written")
	}
}

func TestAnUnknownWriteMayOrMayNotHaveHappened(t *testing.T) {
	base := func(extra ...porcupine.Operation) []porcupine.Operation {
		return append([]porcupine.Operation{
			set(0, "a", "1", 0, 10),
			set(1, "a", "2", 20, forever), // sent, never answered
		}, extra...)
	}
	if !verdict(base(get(2, "a", true, "1", 30, 40))...).Linearizable() {
		t.Fatal("rejected: the unknown write may not have taken effect")
	}
	if !verdict(base(get(2, "a", true, "2", 30, 40))...).Linearizable() {
		t.Fatal("rejected: the unknown write may have taken effect")
	}
	// but once its value has been seen, the register cannot go back to the old one
	if verdict(base(get(2, "a", true, "2", 30, 40), get(2, "a", true, "1", 50, 60))...).Linearizable() {
		t.Fatal("accepted a register going back in time")
	}
}

func TestKeysAreCheckedIndependentlyAndTheBadOneIsNamed(t *testing.T) {
	v := verdict(
		set(0, "a", "1", 0, 10),
		get(1, "a", true, "1", 20, 30),
		set(0, "b", "1", 0, 10),
		get(1, "b", false, "", 20, 30), // stale
	)
	if v.Linearizable() {
		t.Fatal("accepted a history with a stale read on key b")
	}
	if len(v.BadKeys) != 1 || v.BadKeys[0] != "b" {
		t.Fatalf("blamed %v, want [b]", v.BadKeys)
	}
}

func TestTimelineIsWrittenForAViolation(t *testing.T) {
	v := verdict(set(0, "a", "1", 0, 10), get(1, "a", false, "", 20, 30))
	path := filepath.Join(t.TempDir(), "timeline.html")
	if err := WriteTimeline(v, path); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(path); err != nil || st.Size() < 1000 {
		t.Fatalf("timeline missing or empty: %v", err)
	}
}
