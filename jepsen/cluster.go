package main

import (
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Node is one real ./server process.
type Node struct {
	Name    string
	Port    int
	Bin     string
	DataDir string
	LogPath string
	Fsync   string
	Extra   []string // additional server flags

	cmd    *exec.Cmd
	exited chan struct{}
}

var (
	portsMu   sync.Mutex
	portsUsed = map[int]bool{}
)

// freePort picks a port for a server to listen on later. It stays below Linux's
// ephemeral range (32768 and up), from which the OS takes ports for the proxies and
// for outgoing connections: one of those could otherwise grab a node's port before
// the node binds it, or while the node is down.
func freePort() (int, error) {
	portsMu.Lock()
	defer portsMu.Unlock()
	for attempt := 0; attempt < 500; attempt++ {
		port := 20000 + rand.Intn(10000)
		if portsUsed[port] {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
		if err != nil {
			continue
		}
		_ = l.Close()
		portsUsed[port] = true
		return port, nil
	}
	return 0, fmt.Errorf("no free port between 20000 and 30000")
}

func (n *Node) Addr() string { return fmt.Sprintf("127.0.0.1:%d", n.Port) }

func (n *Node) Running() bool {
	if n.exited == nil {
		return false
	}
	select {
	case <-n.exited:
		return false
	default:
		return true
	}
}

// Start launches the server. replicaof is "host:port" for a follower, "" for a leader.
func (n *Node) Start(replicaof string) error {
	if n.Running() {
		return fmt.Errorf("%s is already running", n.Name)
	}
	if err := os.MkdirAll(n.DataDir, 0o755); err != nil {
		return err
	}
	logf, err := os.OpenFile(n.LogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	args := []string{"--port", strconv.Itoa(n.Port), "--metrics-port", "0", "--data-dir", n.DataDir,
		"--fsync", n.Fsync, "--node-id", n.Name}
	if replicaof != "" {
		args = append(args, "--replicaof", replicaof)
	}
	args = append(args, n.Extra...)
	cmd := exec.Command(n.Bin, args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		return err
	}
	exited := make(chan struct{})
	n.cmd, n.exited = cmd, exited
	go func() {
		_ = cmd.Wait()
		_ = logf.Close()
		close(exited)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-exited:
			return fmt.Errorf("%s exited during start-up (see %s)", n.Name, n.LogPath)
		default:
		}
		if c, err := net.DialTimeout("tcp", n.Addr(), 200*time.Millisecond); err == nil {
			_ = c.Close()
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("%s did not start listening (see %s)", n.Name, n.LogPath)
}

// Kill is `kill -9`: no shutdown hooks, no flushing.
func (n *Node) Kill() {
	if !n.Running() {
		return
	}
	_ = n.cmd.Process.Kill()
	<-n.exited
}

// Pause freezes the process (SIGSTOP), like a long stall or a VM migration; Resume wakes it.
func (n *Node) Pause() {
	if n.Running() {
		_ = n.cmd.Process.Signal(syscall.SIGSTOP)
	}
}

func (n *Node) Resume() {
	if n.Running() {
		_ = n.cmd.Process.Signal(syscall.SIGCONT)
	}
}

// Stop asks for a clean shutdown (SIGTERM) and falls back to kill after 5 seconds.
func (n *Node) Stop() {
	if !n.Running() {
		return
	}
	_ = n.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-n.exited:
	case <-time.After(5 * time.Second):
		n.Kill()
	}
}

func (n *Node) Wipe() error { return os.RemoveAll(n.DataDir) }

// Admin runs one command on a fresh connection (role, replicaof, ...).
func (n *Node) Admin(args ...string) (Reply, error) {
	c, err := Dial(n.Addr(), time.Second)
	if err != nil {
		return Reply{}, err
	}
	defer c.Close()
	rep, _, err := c.Do(2*time.Second, args...)
	return rep, err
}

type RoleInfo struct {
	Role, Leader, LastError string
	LastIndex, Aux          int64 // Aux: followers (leader) or link_up (follower)
}

func (n *Node) Role() (RoleInfo, error) {
	rep, err := n.Admin("role")
	if err != nil {
		return RoleInfo{}, err
	}
	if rep.Kind != tagArr || len(rep.Arr) != 5 {
		return RoleInfo{}, fmt.Errorf("unexpected role reply %+v", rep)
	}
	a := rep.Arr
	return RoleInfo{Role: a[0].Str, Leader: a[1].Str, LastIndex: a[2].Int, Aux: a[3].Int, LastError: a[4].Str}, nil
}

// Cluster is a leader plus followers, each follower reaching the leader through a Proxy so
// a test can partition or slow the replication link.
type Cluster struct {
	Nodes   []*Node
	Proxies []*Proxy // Proxies[i] is the link into node i (nil for node 0)
	leader  atomic.Int32
	Raft    bool
	links   [][]*Proxy // Raft: links[i][j] carries node i's messages to node j
	Logf    func(format string, a ...any)
}

func NewCluster(bin, dir string, nodes int, fsync string, logf func(string, ...any)) (*Cluster, error) {
	c := &Cluster{Logf: logf}
	for i := 0; i < nodes; i++ {
		port, err := freePort()
		if err != nil {
			return nil, err
		}
		name := fmt.Sprintf("n%d", i+1)
		c.Nodes = append(c.Nodes, &Node{Name: name, Port: port, Bin: bin, Fsync: fsync,
			DataDir: filepath.Join(dir, name, "data"), LogPath: filepath.Join(dir, name+".log")})
	}
	c.Proxies = make([]*Proxy, nodes)
	return c, nil
}

// NewRaftCluster wires every ordered pair of nodes through its own Proxy, so any set of
// links can be cut. Clients talk to the nodes directly: a partitioned node is still
// reachable by clients, which is exactly when a stale leader could do harm.
func NewRaftCluster(bin, dir string, nodes int, logf func(string, ...any)) (*Cluster, error) {
	c, err := NewCluster(bin, dir, nodes, "always", logf)
	if err != nil {
		return nil, err
	}
	c.Raft = true
	raftAddr := make([]string, nodes)
	for i := range raftAddr {
		port, err := freePort()
		if err != nil {
			return nil, err
		}
		raftAddr[i] = fmt.Sprintf("127.0.0.1:%d", port)
	}
	c.links = make([][]*Proxy, nodes)
	for i := range c.links {
		c.links[i] = make([]*Proxy, nodes)
		var peers []string
		for j := range c.links[i] {
			addr := raftAddr[j]
			if i != j {
				p, err := NewProxy(raftAddr[j])
				if err != nil {
					c.Shutdown()
					return nil, err
				}
				c.links[i][j] = p
				addr = p.Addr()
			}
			peers = append(peers, fmt.Sprintf("%d=%s", j+1, addr))
		}
		c.Nodes[i].Extra = []string{"--raft-id", strconv.Itoa(i + 1), "--raft-peers", strings.Join(peers, ","),
			"--advertise", c.Nodes[i].Addr(), "--raft-tick-ms", "50"}
	}
	return c, nil
}

// FindLeader returns the running, non-excluded node that reports itself leader, or -1.
func (c *Cluster) FindLeader(timeout time.Duration, exclude int) int {
	deadline := time.Now().Add(timeout)
	for {
		for i, n := range c.Nodes {
			if i == exclude || !n.Running() {
				continue
			}
			if r, err := n.Role(); err == nil && r.Role == "leader" {
				return i
			}
		}
		if !time.Now().Before(deadline) {
			return -1
		}
		time.Sleep(30 * time.Millisecond)
	}
}

// Isolate cuts every Raft link to and from node i.
func (c *Cluster) Isolate(i int) {
	for j := range c.Nodes {
		if j != i {
			c.links[i][j].Block()
			c.links[j][i].Block()
		}
	}
}

func (c *Cluster) allLinks() []*Proxy {
	var out []*Proxy
	for _, p := range c.Proxies {
		if p != nil {
			out = append(out, p)
		}
	}
	for _, row := range c.links {
		for _, p := range row {
			if p != nil {
				out = append(out, p)
			}
		}
	}
	return out
}

func (c *Cluster) Start() error {
	if c.Raft {
		for _, n := range c.Nodes {
			if err := n.Start(""); err != nil {
				return err
			}
		}
		i := c.FindLeader(15*time.Second, -1)
		if i < 0 {
			return fmt.Errorf("no leader was elected")
		}
		if err := c.waitAllJoined(15 * time.Second); err != nil {
			return err
		}
		c.leader.Store(int32(i))
		return nil
	}
	if err := c.Nodes[0].Start(""); err != nil {
		return err
	}
	for i := 1; i < len(c.Nodes); i++ {
		p, err := NewProxy(c.Nodes[0].Addr())
		if err != nil {
			return err
		}
		c.Proxies[i] = p
		if err := c.Nodes[i].Start(p.Addr()); err != nil {
			return err
		}
	}
	for i := 1; i < len(c.Nodes); i++ {
		if err := c.waitLinked(i, 15*time.Second); err != nil {
			return err
		}
	}
	return nil
}

// waitAllJoined makes sure a Raft scenario starts with every node in the cluster.
// A majority is enough to elect a leader, so a dead node would otherwise go unnoticed.
func (c *Cluster) waitAllJoined(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var missing *Node
		for _, n := range c.Nodes {
			r, err := n.Role()
			joined := err == nil && (r.Role == "leader" || (r.Role == "follower" && r.Aux == 1))
			if !n.Running() || !joined {
				missing = n
				break
			}
		}
		if missing == nil {
			return nil
		}
		if !time.Now().Before(deadline) {
			log, _ := os.ReadFile(missing.LogPath)
			if len(log) > 2000 {
				log = log[len(log)-2000:]
			}
			return fmt.Errorf("%s never joined the cluster (running: %v); end of its log:\n%s",
				missing.Name, missing.Running(), log)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *Cluster) waitLinked(i int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r, err := c.Nodes[i].Role(); err == nil && r.Role == "follower" && r.Aux == 1 {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("%s never linked to its leader", c.Nodes[i].Name)
}

func (c *Cluster) LeaderIndex() int   { return int(c.leader.Load()) }
func (c *Cluster) Leader() *Node      { return c.Nodes[c.LeaderIndex()] }
func (c *Cluster) LeaderAddr() string { return c.Leader().Addr() }

// FollowerAddr is the address of some node that is not the leader.
func (c *Cluster) FollowerAddr() string {
	for i, n := range c.Nodes {
		if i != c.LeaderIndex() {
			return n.Addr()
		}
	}
	return c.LeaderAddr()
}

// Promote makes node i the leader and tells clients (the "operator" updating the Service).
func (c *Cluster) Promote(i int) error {
	rep, err := c.Nodes[i].Admin("replicaof", "no", "one")
	if err != nil || rep.IsErr() {
		return fmt.Errorf("promote %s: %v %+v", c.Nodes[i].Name, err, rep)
	}
	c.leader.Store(int32(i))
	return nil
}

// Follow points node i at the current leader (directly, not through a proxy).
func (c *Cluster) Follow(i int) error {
	rep, err := c.Nodes[i].Admin("replicaof", "127.0.0.1", strconv.Itoa(c.Leader().Port))
	if err != nil || rep.IsErr() {
		return fmt.Errorf("follow: %v %+v", err, rep)
	}
	return nil
}

func (c *Cluster) BlockLinks() {
	for _, p := range c.allLinks() {
		p.Block()
	}
}
func (c *Cluster) UnblockLinks() {
	for _, p := range c.allLinks() {
		p.Unblock()
	}
}
func (c *Cluster) SetLinkDelay(d time.Duration) {
	for _, p := range c.allLinks() {
		p.SetDelay(d)
	}
}

func (c *Cluster) Shutdown() {
	for _, p := range c.allLinks() {
		p.Close()
	}
	for _, n := range c.Nodes {
		n.Stop()
	}
}
