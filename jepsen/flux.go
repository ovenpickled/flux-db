package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"time"
)

// Minimal client for Flux DB's binary protocol.
//
//	request:  u32 len | u32 nargs | { u32 len, bytes }*
//	response: u32 len | tag(u8) | payload   (tags below)
const (
	tagNil byte = iota
	tagErr
	tagStr
	tagInt
	tagDbl
	tagArr
)

// Error codes the harness cares about.
const (
	errNotLeader      = 5 // not executed: go to the leader
	errUnavailable    = 6 // Raft: not executed, retry
	errUnknownOutcome = 7 // Raft: leadership lost, the write may or may not happen
)

const maxFrame = 64 << 20

type Reply struct {
	Kind byte
	Str  string // tagStr value, or the message of a tagErr
	Int  int64
	Dbl  float64
	Arr  []Reply
	Code uint32 // tagErr only
}

func (r Reply) IsErr() bool { return r.Kind == tagErr }
func (r Reply) IsNil() bool { return r.Kind == tagNil }

type Conn struct {
	nc net.Conn
	br *bufio.Reader
}

func Dial(addr string, timeout time.Duration) (*Conn, error) {
	nc, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &Conn{nc: nc, br: bufio.NewReader(nc)}, nil
}

func (c *Conn) Close() { _ = c.nc.Close() }

func encodeRequest(args []string) []byte {
	n := 4
	for _, a := range args {
		n += 4 + len(a)
	}
	b := make([]byte, 0, 4+n)
	b = binary.LittleEndian.AppendUint32(b, uint32(n))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(args)))
	for _, a := range args {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(a)))
		b = append(b, a...)
	}
	return b
}

// Do sends one command and reads its reply.
//
// `sent` is the important part for checking histories: if err != nil and !sent, the
// command definitely did not reach the server. If err != nil and sent, the command may or
// may not have been executed: its outcome is unknown.
func (c *Conn) Do(timeout time.Duration, args ...string) (rep Reply, sent bool, err error) {
	_ = c.nc.SetDeadline(time.Now().Add(timeout))
	req := encodeRequest(args)
	n, werr := c.nc.Write(req)
	if werr != nil && n == 0 {
		return Reply{}, false, werr
	}
	if werr != nil {
		return Reply{}, true, werr
	}
	var hdr [4]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return Reply{}, true, err
	}
	size := binary.LittleEndian.Uint32(hdr[:])
	if size > maxFrame {
		return Reply{}, true, fmt.Errorf("reply of %d bytes is too large", size)
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(c.br, body); err != nil {
		return Reply{}, true, err
	}
	rep, rest, derr := decodeReply(body)
	if derr != nil || len(rest) != 0 {
		return Reply{}, true, fmt.Errorf("malformed reply (%v, %d trailing bytes)", derr, len(rest))
	}
	return rep, true, nil
}

func decodeReply(b []byte) (Reply, []byte, error) {
	if len(b) < 1 {
		return Reply{}, nil, io.ErrUnexpectedEOF
	}
	tag := b[0]
	b = b[1:]
	need := func(n int) error {
		if len(b) < n {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	switch tag {
	case tagNil:
		return Reply{Kind: tagNil}, b, nil
	case tagErr:
		if err := need(8); err != nil {
			return Reply{}, nil, err
		}
		code := binary.LittleEndian.Uint32(b)
		n := int(binary.LittleEndian.Uint32(b[4:]))
		b = b[8:]
		if err := need(n); err != nil {
			return Reply{}, nil, err
		}
		return Reply{Kind: tagErr, Code: code, Str: string(b[:n])}, b[n:], nil
	case tagStr:
		if err := need(4); err != nil {
			return Reply{}, nil, err
		}
		n := int(binary.LittleEndian.Uint32(b))
		b = b[4:]
		if err := need(n); err != nil {
			return Reply{}, nil, err
		}
		return Reply{Kind: tagStr, Str: string(b[:n])}, b[n:], nil
	case tagInt:
		if err := need(8); err != nil {
			return Reply{}, nil, err
		}
		return Reply{Kind: tagInt, Int: int64(binary.LittleEndian.Uint64(b))}, b[8:], nil
	case tagDbl:
		if err := need(8); err != nil {
			return Reply{}, nil, err
		}
		return Reply{Kind: tagDbl, Dbl: math.Float64frombits(binary.LittleEndian.Uint64(b))}, b[8:], nil
	case tagArr:
		if err := need(4); err != nil {
			return Reply{}, nil, err
		}
		n := int(binary.LittleEndian.Uint32(b))
		b = b[4:]
		out := Reply{Kind: tagArr}
		for i := 0; i < n; i++ {
			var el Reply
			var err error
			el, b, err = decodeReply(b)
			if err != nil {
				return Reply{}, nil, err
			}
			out.Arr = append(out.Arr, el)
		}
		return out, b, nil
	}
	return Reply{}, nil, fmt.Errorf("unknown reply tag %d", tag)
}
