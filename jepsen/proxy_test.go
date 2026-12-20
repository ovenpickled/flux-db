package main

import (
	"io"
	"net"
	"testing"
	"time"
)

// echoOnce starts a TCP server and hands every accepted connection to the test.
func listener(t *testing.T) (net.Listener, chan net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan net.Conn, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			ch <- c
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln, ch
}

func readN(t *testing.T, c net.Conn, n int, within time.Duration) ([]byte, error) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(within))
	buf := make([]byte, n)
	_, err := io.ReadFull(c, buf)
	return buf, err
}

func TestProxyPassesDataBothWays(t *testing.T) {
	ln, accepted := listener(t)
	p, err := NewProxy(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	cl, err := net.Dial("tcp", p.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	srv := <-accepted
	defer srv.Close()
	_, _ = cl.Write([]byte("ping"))
	if got, err := readN(t, srv, 4, time.Second); err != nil || string(got) != "ping" {
		t.Fatalf("server got %q, %v", got, err)
	}
	_, _ = srv.Write([]byte("pong"))
	if got, err := readN(t, cl, 4, time.Second); err != nil || string(got) != "pong" {
		t.Fatalf("client got %q, %v", got, err)
	}
}

func TestBlockStallsDeliveryUntilUnblocked(t *testing.T) {
	ln, accepted := listener(t)
	p, _ := NewProxy(ln.Addr().String())
	defer p.Close()
	cl, _ := net.Dial("tcp", p.Addr())
	defer cl.Close()
	srv := <-accepted
	defer srv.Close()

	p.Block()
	_, _ = srv.Write([]byte("held"))
	if _, err := readN(t, cl, 4, 300*time.Millisecond); err == nil {
		t.Fatal("data crossed a blocked link")
	}
	p.Unblock()
	if got, err := readN(t, cl, 4, time.Second); err != nil || string(got) != "held" {
		t.Fatalf("after unblock got %q, %v", got, err)
	}
}

// The property the failover scenario depends on: if the leader dies while the link is
// partitioned, the replication bytes it had already "sent" never reach the follower.
func TestBytesInFlightAreLostWhenSenderDiesDuringPartition(t *testing.T) {
	ln, accepted := listener(t)
	p, _ := NewProxy(ln.Addr().String())
	defer p.Close()
	cl, _ := net.Dial("tcp", p.Addr())
	defer cl.Close()
	srv := <-accepted

	p.Block()
	_, _ = srv.Write([]byte("in-flight"))
	time.Sleep(100 * time.Millisecond)
	_ = srv.Close() // the leader is killed
	time.Sleep(100 * time.Millisecond)
	p.Unblock() // healing afterwards must not resurrect it
	got, err := readN(t, cl, 9, time.Second)
	if err == nil {
		t.Fatalf("in-flight bytes were delivered after the sender died: %q", got)
	}
}

func TestWithoutPartitionDataSentBeforeCloseIsDelivered(t *testing.T) {
	ln, accepted := listener(t)
	p, _ := NewProxy(ln.Addr().String())
	defer p.Close()
	cl, _ := net.Dial("tcp", p.Addr())
	defer cl.Close()
	srv := <-accepted
	_, _ = srv.Write([]byte("bye"))
	_ = srv.Close()
	if got, err := readN(t, cl, 3, time.Second); err != nil || string(got) != "bye" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestDelayIsConstantLatencyNotPerChunkSerialization(t *testing.T) {
	ln, accepted := listener(t)
	p, _ := NewProxy(ln.Addr().String())
	defer p.Close()
	cl, _ := net.Dial("tcp", p.Addr())
	defer cl.Close()
	srv := <-accepted
	defer srv.Close()

	const delay = 200 * time.Millisecond
	p.SetDelay(delay)
	start := time.Now()
	for i := 0; i < 5; i++ {
		_, _ = srv.Write([]byte{byte('a' + i)})
		time.Sleep(5 * time.Millisecond) // separate chunks
	}
	got, err := readN(t, cl, 5, 2*time.Second)
	took := time.Since(start)
	if err != nil || string(got) != "abcde" {
		t.Fatalf("got %q, %v (order must be preserved)", got, err)
	}
	if took < delay {
		t.Fatalf("delivered after %v, before the %v delay", took, delay)
	}
	if took > 3*delay {
		t.Fatalf("took %v for 5 chunks: delay is being applied serially", took)
	}
}
