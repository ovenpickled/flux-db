package main

import (
	"fmt"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"
)

// A register per key: set replaces the value, get must return the current value.
type regState struct {
	Present bool
	Val     string
}

func registerModel() porcupine.Model {
	return porcupine.Model{
		// keys are independent registers, so check each one on its own (much faster)
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			by := map[string][]porcupine.Operation{}
			var order []string
			for _, op := range history {
				k := op.Input.(kvInput).Key
				if _, ok := by[k]; !ok {
					order = append(order, k)
				}
				by[k] = append(by[k], op)
			}
			sort.Strings(order)
			var out [][]porcupine.Operation
			for _, k := range order {
				out = append(out, by[k])
			}
			return out
		},
		Init: func() interface{} { return regState{} },
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(regState)
			in := input.(kvInput)
			if in.Op == "set" {
				return true, regState{Present: true, Val: in.Value}
			}
			out := output.(kvOutput)
			return out.Found == st.Present && (!out.Found || out.Value == st.Val), st
		},
		DescribeOperation: func(input, output interface{}) string {
			in := input.(kvInput)
			if in.Op == "set" {
				return fmt.Sprintf("set(%s, %s)", in.Key, in.Value)
			}
			out := output.(kvOutput)
			if !out.Found {
				return fmt.Sprintf("get(%s) -> nil", in.Key)
			}
			return fmt.Sprintf("get(%s) -> %s", in.Key, out.Value)
		},
		DescribeState: func(state interface{}) string {
			st := state.(regState)
			if !st.Present {
				return "(unset)"
			}
			return st.Val
		},
	}
}

type Verdict struct {
	Result  porcupine.CheckResult
	BadKeys []string
	Info    porcupine.LinearizationInfo
}

func (v Verdict) Linearizable() bool { return v.Result == porcupine.Ok }

func Check(history []porcupine.Operation, timeout time.Duration) Verdict {
	m := registerModel()
	res, info := porcupine.CheckOperationsVerbose(m, history, timeout)
	v := Verdict{Result: res, Info: info}
	if res == porcupine.Illegal {
		// say which keys are at fault
		keys := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvInput).Key
			keys[k] = append(keys[k], op)
		}
		var names []string
		for k := range keys {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			if porcupine.CheckOperationsTimeout(m, keys[k], timeout) == porcupine.Illegal {
				v.BadKeys = append(v.BadKeys, k)
			}
		}
	}
	return v
}

func WriteTimeline(v Verdict, path string) error {
	return porcupine.VisualizePath(registerModel(), v.Info, path)
}
