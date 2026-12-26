package main

import (
	"net"
	"sync"
	"time"
)

// Proxy is a TCP forwarder used as the replication link between a follower and the leader.
// It lets a test create the failures that matter for replication:
//
//	Block()     a network partition: nothing is delivered in either direction. Bytes that were
//	            in flight are LOST if the sending side dies (or is killed) while blocked.
//	SetDelay(d) every chunk is delivered d late, preserving order (a slow link).
type Proxy struct {
	ln     net.Listener
	target string

	mu      sync.Mutex
	cond    *sync.Cond
	blocked bool
	delay   time.Duration
	conns   []net.Conn
	closed  bool
}

func NewProxy(target string) (*Proxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &Proxy{ln: ln, target: target}
	p.cond = sync.NewCond(&p.mu)
	go p.accept()
	return p, nil
}

func (p *Proxy) Addr() string { return p.ln.Addr().String() }

// Retarget changes where new connections go (e.g. after the leader moved).
func (p *Proxy) Retarget(target string) {
	p.mu.Lock()
	p.target = target
	p.mu.Unlock()
}

func (p *Proxy) Block() {
	p.mu.Lock()
	p.blocked = true
	p.mu.Unlock()
}

func (p *Proxy) Unblock() {
	p.mu.Lock()
	p.blocked = false
	p.mu.Unlock()
	p.cond.Broadcast()
}

func (p *Proxy) SetDelay(d time.Duration) {
	p.mu.Lock()
	p.delay = d
	p.mu.Unlock()
}

func (p *Proxy) Close() {
	p.mu.Lock()
	p.closed = true
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	_ = p.ln.Close()
	p.cond.Broadcast()
}

func (p *Proxy) accept() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		target := p.target
		p.mu.Unlock()
		up, err := net.DialTimeout("tcp", target, time.Second)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, client, up)
		p.mu.Unlock()
		go p.pump(client, up)
		go p.pump(up, client)
	}
}

type chunk struct {
	data []byte
	at   time.Time
}

type pipe struct {
	queue []chunk
	dead  bool // the source side has closed
}

// pump copies src -> dst through an unbounded queue, so a blocked link does not push back
// on the sender (like a real partition: the sender keeps writing until its buffers fill).
// Everything (queue, partition flag) is guarded by p.mu with the single condition p.cond, so
// there is no window in which a wake-up can be missed.
func (p *Proxy) pump(src, dst net.Conn) {
	pp := &pipe{}
	go func() { // reader
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			p.mu.Lock()
			if n > 0 {
				pp.queue = append(pp.queue, chunk{append([]byte(nil), buf[:n]...), time.Now()})
			}
			if err != nil {
				pp.dead = true
			}
			p.mu.Unlock()
			p.cond.Broadcast()
			if err != nil {
				return
			}
		}
	}()
	defer func() { _ = dst.Close(); _ = src.Close() }()

	for {
		p.mu.Lock()
		for {
			if p.closed {
				p.mu.Unlock()
				return
			}
			if len(pp.queue) == 0 {
				if pp.dead {
					p.mu.Unlock()
					return
				}
			} else if !p.blocked {
				break
			} else if pp.dead {
				// partitioned, and the sender died: what was in flight never arrives
				p.mu.Unlock()
				return
			}
			p.cond.Wait()
		}
		c := pp.queue[0]
		pp.queue = pp.queue[1:]
		delay := p.delay
		p.mu.Unlock()

		if delay > 0 {
			if wait := time.Until(c.at.Add(delay)); wait > 0 {
				time.Sleep(wait)
			}
		}
		// the link may have been cut while this chunk was being delayed
		p.mu.Lock()
		for p.blocked && !p.closed && !pp.dead {
			p.cond.Wait()
		}
		lost := p.closed || p.blocked
		p.mu.Unlock()
		if lost {
			return
		}
		if _, err := dst.Write(c.data); err != nil {
			return
		}
	}
}
