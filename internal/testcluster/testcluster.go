// Package testcluster runs a seedkv cluster inside the current process on
// loopback ports, for end-to-end tests and runnable examples.
package testcluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/harisaisundhar/seedkv/internal/server"
)

// Cluster is a set of in-process nodes.
type Cluster struct {
	dir   string
	nodes map[uint64]*node
}

type node struct {
	srv    *server.Server
	addr   string
	cancel context.CancelFunc
	done   chan error
}

// Start boots n voters with fast ticks under a fresh temp dir and waits for a leader.
func Start(n int) (*Cluster, error) {
	dir, err := os.MkdirTemp("", "seedkv-testcluster-")
	if err != nil {
		return nil, err
	}
	c := &Cluster{dir: dir, nodes: map[uint64]*node{}}
	ports, err := freePorts(2 * n)
	if err != nil {
		return nil, err
	}
	peers := map[uint64]string{}
	for i := 1; i <= n; i++ {
		peers[uint64(i)] = ports[n+i-1]
	}
	for i := 1; i <= n; i++ {
		id := uint64(i)
		cfg := server.Config{
			ID: id, DataDir: filepath.Join(dir, fmt.Sprint(id)),
			ClientAddr: ports[i-1], PeerAddr: peers[id],
			InitialCluster: peers, Tick: 20 * time.Millisecond,
			Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		}
		s, err := server.New(cfg)
		if err != nil {
			c.Stop()
			return nil, err
		}
		ctx, cancel := context.WithCancel(context.Background())
		nd := &node{srv: s, addr: cfg.ClientAddr, cancel: cancel, done: make(chan error, 1)}
		go func() { nd.done <- s.Run(ctx) }()
		c.nodes[id] = nd
	}
	if _, err := c.WaitLeader(10 * time.Second); err != nil {
		c.Stop()
		return nil, err
	}
	return c, nil
}

// Endpoints returns the client addresses of the running nodes.
func (c *Cluster) Endpoints() []string {
	var eps []string
	for i := uint64(1); i <= uint64(len(c.nodes)); i++ {
		if nd, ok := c.nodes[i]; ok && nd.cancel != nil {
			eps = append(eps, nd.addr)
		}
	}
	return eps
}

// WaitLeader returns the id of a running node that reports itself leader.
func (c *Cluster) WaitLeader(timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, nd := range c.nodes {
			if nd.cancel != nil && nd.srv.Status().Role == "leader" {
				return id, nil
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0, errors.New("testcluster: no leader")
}

// Kill stops one node, as if its process exited.
func (c *Cluster) Kill(id uint64) error {
	nd := c.nodes[id]
	if nd == nil || nd.cancel == nil {
		return fmt.Errorf("testcluster: node %d is not running", id)
	}
	nd.cancel()
	nd.cancel = nil
	return <-nd.done
}

// Stop stops every node and removes the data.
func (c *Cluster) Stop() {
	var wg sync.WaitGroup
	for id, nd := range c.nodes {
		if nd.cancel != nil {
			wg.Add(1)
			go func() { defer wg.Done(); _ = c.Kill(id) }()
		}
	}
	wg.Wait()
	os.RemoveAll(c.dir)
}

func freePorts(n int) ([]string, error) {
	var ls []net.Listener
	defer func() {
		for _, l := range ls {
			l.Close()
		}
	}()
	var addrs []string
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		ls = append(ls, l)
		addrs = append(addrs, l.Addr().String())
	}
	return addrs, nil
}
