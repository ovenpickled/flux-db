package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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

	cmd    *exec.Cmd
	exited chan struct{}
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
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

func (c *Cluster) Start() error {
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
	for _, p := range c.Proxies {
		if p != nil {
			p.Block()
		}
	}
}
func (c *Cluster) UnblockLinks() {
	for _, p := range c.Proxies {
		if p != nil {
			p.Unblock()
		}
	}
}
func (c *Cluster) SetLinkDelay(d time.Duration) {
	for _, p := range c.Proxies {
		if p != nil {
			p.SetDelay(d)
		}
	}
}

func (c *Cluster) Shutdown() {
	for _, p := range c.Proxies {
		if p != nil {
			p.Close()
		}
	}
	for _, n := range c.Nodes {
		n.Stop()
	}
}
