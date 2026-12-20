package main

import (
	"encoding/binary"
	"io"
	"math"
	"net"
	"testing"
	"time"
)

func readRequest(t *testing.T, c net.Conn) []string {
	t.Helper()
	var hdr [8]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		t.Fatalf("read header: %v", err)
	}
	total := binary.LittleEndian.Uint32(hdr[:4])
	nargs := binary.LittleEndian.Uint32(hdr[4:])
	body := make([]byte, total-4)
	if _, err := io.ReadFull(c, body); err != nil {
		t.Fatalf("read body: %v", err)
	}
	var args []string
	for i := uint32(0); i < nargs; i++ {
		n := binary.LittleEndian.Uint32(body)
		args = append(args, string(body[4:4+n]))
		body = body[4+n:]
	}
	return args
}

func frame(payload []byte) []byte {
	return append(binary.LittleEndian.AppendUint32(nil, uint32(len(payload))), payload...)
}

func serveOne(t *testing.T, reply []byte, check func([]string)) string {
	t.Helper()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		args := readRequest(t, c)
		if check != nil {
			check(args)
		}
		if reply != nil {
			_, _ = c.Write(frame(reply))
		}
	}()
	return ln.Addr().String()
}

func TestRequestEncodingAndReplyDecoding(t *testing.T) {
	str := append([]byte{tagStr}, binary.LittleEndian.AppendUint32(nil, 5)...)
	str = append(str, "hello"...)
	errp := append([]byte{tagErr}, binary.LittleEndian.AppendUint32(nil, 5)...)
	errp = append(errp, binary.LittleEndian.AppendUint32(nil, 3)...)
	errp = append(errp, "bad"...)
	intp := append([]byte{tagInt}, binary.LittleEndian.AppendUint64(nil, uint64(1<<40))...)
	dbl := append([]byte{tagDbl}, binary.LittleEndian.AppendUint64(nil, math.Float64bits(1.5))...)
	arr := append([]byte{tagArr}, binary.LittleEndian.AppendUint32(nil, 2)...)
	arr = append(arr, str...)
	arr = append(arr, tagNil)

	cases := []struct {
		name  string
		reply []byte
		check func(Reply) bool
	}{
		{"nil", []byte{tagNil}, func(r Reply) bool { return r.IsNil() }},
		{"str", str, func(r Reply) bool { return r.Kind == tagStr && r.Str == "hello" }},
		{"err", errp, func(r Reply) bool { return r.IsErr() && r.Code == errNotLeader && r.Str == "bad" }},
		{"int", intp, func(r Reply) bool { return r.Int == 1<<40 }},
		{"dbl", dbl, func(r Reply) bool { return r.Dbl == 1.5 }},
		{"arr", arr, func(r Reply) bool { return len(r.Arr) == 2 && r.Arr[0].Str == "hello" && r.Arr[1].IsNil() }},
	}
	for _, tc := range cases {
		var seen []string
		addr := serveOne(t, tc.reply, func(a []string) { seen = a })
		c, err := Dial(addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		rep, sent, err := c.Do(time.Second, "set", "k", "v\x00with nul")
		c.Close()
		if err != nil || !sent || !tc.check(rep) {
			t.Fatalf("%s: rep=%+v sent=%v err=%v", tc.name, rep, sent, err)
		}
		if len(seen) != 3 || seen[0] != "set" || seen[2] != "v\x00with nul" {
			t.Fatalf("%s: server saw %q", tc.name, seen)
		}
	}
}

// Whether a failed command might have run decides how it is recorded in the history.
func TestSentFlagSeparatesDefiniteFromUnknownFailures(t *testing.T) {
	// nothing listening: the command definitely did not run (Dial fails before any send)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	_ = ln.Close()
	if _, err := Dial(addr, 200*time.Millisecond); err == nil {
		t.Fatal("dial to a closed port succeeded")
	}
	// the server reads the request and dies without answering: outcome unknown
	addr = serveOne(t, nil, nil)
	c, _ := Dial(addr, time.Second)
	defer c.Close()
	_, sent, err := c.Do(time.Second, "set", "k", "v")
	if err == nil || !sent {
		t.Fatalf("want sent=true with an error, got sent=%v err=%v", sent, err)
	}
	// the server never answers at all: a timeout is also unknown
	ln2, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln2.Close()
	go func() { c, _ := ln2.Accept(); time.Sleep(time.Second); _ = c.Close() }()
	c2, _ := Dial(ln2.Addr().String(), time.Second)
	defer c2.Close()
	_, sent, err = c2.Do(100*time.Millisecond, "get", "k")
	if err == nil || !sent {
		t.Fatalf("timeout: sent=%v err=%v", sent, err)
	}
}
