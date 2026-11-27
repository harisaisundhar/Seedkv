// Package client is the Go client for seedkv.
//
//	c, err := client.New(client.Config{Endpoints: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}})
//	defer c.Close()
//	ver, err := c.Put(ctx, []byte("k"), []byte("v"))
//	v, err := c.Get(ctx, []byte("k"))                               // linearizable
//	v, err = c.Get(ctx, []byte("k"), client.WithReadMode(client.Stale)) // any replica, may lag
//	ok, cur, err := c.CAS(ctx, []byte("k"), []byte("v"), []byte("v2"))
//
// Writes are exactly-once: each runs under a session, and every retry reuses
// the same (session, sequence) pair, so the cluster applies it at most once.
// The client keeps the last known leader, follows not-leader redirects, and
// backs off (50 ms base, 2 s cap, with jitter) on unavailable nodes.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/harisaisundhar/seedkv/api/seedkvpb"
)

// ReadMode picks how a read is served.
type ReadMode int

const (
	// Linearizable reads see every write acknowledged before they started.
	Linearizable ReadMode = iota
	// Lease is served by the leader inside its lease; the server's
	// --read-mode decides whether a lease is used at all.
	Lease
	// Stale reads any replica's local state; it may lag behind.
	Stale
)

// ErrNotFound is returned by Get for a missing key.
var ErrNotFound = errors.New("seedkv: key not found")

// Absent as the expected value makes CAS succeed only if the key does not
// exist. Use []byte{} to expect an empty value.
var Absent []byte = nil

const leaderTrailer = "seedkv-leader"

// Config configures a client.
type Config struct {
	Endpoints []string // client addresses of some or all nodes
	TLS       *tls.Config
	// DialTimeout bounds connection setup per endpoint (default 3s).
	DialTimeout time.Duration
	// AttemptTimeout bounds one attempt against one node (default 5s).
	AttemptTimeout time.Duration
	// Timeout bounds a whole call when ctx has no deadline (default 30s).
	Timeout time.Duration
	// Sessions is the session pool size: at most this many writes are in
	// flight at once (default 8).
	Sessions int
}

// Client is safe for concurrent use.
type Client struct {
	cfg Config

	mu        sync.Mutex
	conns     map[string]*grpc.ClientConn
	endpoints []string
	leader    string

	sessions chan *session
	made     int
}

type session struct{ id, seq uint64 }

// New connects lazily: no node needs to be up yet.
func New(cfg Config) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("seedkv: no endpoints")
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 3 * time.Second
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = 5 * time.Second
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.Sessions <= 0 {
		cfg.Sessions = 8
	}
	return &Client{
		cfg:       cfg,
		conns:     map[string]*grpc.ClientConn{},
		endpoints: slices.Clone(cfg.Endpoints),
		sessions:  make(chan *session, cfg.Sessions),
	}, nil
}

// Close closes every connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	for _, cc := range c.conns {
		errs = append(errs, cc.Close())
	}
	c.conns = map[string]*grpc.ClientConn{}
	return errors.Join(errs...)
}

func (c *Client) conn(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cc, ok := c.conns[addr]; ok {
		return cc, nil
	}
	creds := insecure.NewCredentials()
	if c.cfg.TLS != nil {
		creds = credentials.NewTLS(c.cfg.TLS)
	}
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds), grpc.WithConnectParams(grpc.ConnectParams{
		Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
		MinConnectTimeout: c.cfg.DialTimeout,
	}))
	if err != nil {
		return nil, err
	}
	c.conns[addr] = cc
	return cc, nil
}

// order is the endpoints to try: the known leader first.
func (c *Client) order(leaderFirst bool) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := slices.Clone(c.endpoints)
	rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	if leaderFirst && c.leader != "" {
		if i := slices.Index(out, c.leader); i >= 0 {
			out = append(out[:i], out[i+1:]...)
		}
		out = append([]string{c.leader}, out...)
	}
	return out
}

func (c *Client) setLeader(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leader = addr
	if addr != "" && !slices.Contains(c.endpoints, addr) {
		c.endpoints = append(c.endpoints, addr)
	}
}

// do runs fn against nodes until it succeeds, fails definitely, or ctx ends.
func (c *Client) do(ctx context.Context, leaderOnly bool, fn func(ctx context.Context, cc *grpc.ClientConn, opts ...grpc.CallOption) error) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.Timeout)
		defer cancel()
	}
	backoff := 50 * time.Millisecond
	var last error
	for attempt := 0; ; attempt++ {
		for _, addr := range c.order(leaderOnly) {
			cc, err := c.conn(addr)
			if err != nil {
				last = err
				continue
			}
			var trailer metadata.MD
			actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
			err = fn(actx, cc, grpc.Trailer(&trailer))
			cancel()
			if err == nil {
				if leaderOnly {
					c.setLeader(addr)
				}
				return nil
			}
			last = err
			if ctx.Err() != nil {
				return wrap(last)
			}
			st := status.Convert(err)
			switch {
			case st.Code() == codes.FailedPrecondition && st.Message() == "not leader":
				if l := trailer.Get(leaderTrailer); len(l) > 0 && l[0] != addr {
					c.setLeader(l[0])
					if cc, err := c.conn(l[0]); err == nil {
						actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
						err = fn(actx, cc)
						cancel()
						if err == nil {
							return nil
						}
						last = err
						if !retryable(err) {
							return wrap(err)
						}
					}
				}
				continue
			case retryable(err):
				c.setLeader("")
				continue
			}
			return wrap(err)
		}
		sleep := backoff/2 + rand.N(backoff/2+1)
		select {
		case <-time.After(sleep):
		case <-ctx.Done():
			return wrap(last)
		}
		backoff = min(2*backoff, 2*time.Second)
	}
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return true
	case codes.FailedPrecondition:
		return status.Convert(err).Message() == "not leader"
	}
	return false
}

// Error is a server error with its gRPC code.
type Error struct {
	Code    codes.Code
	Message string
}

func (e *Error) Error() string { return "seedkv: " + e.Code.String() + ": " + e.Message }

func wrap(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok {
		return &Error{Code: st.Code(), Message: st.Message()}
	}
	return err
}

// acquire takes a session from the pool, registering a new one if the pool
// has room. It blocks when every session has a write in flight.
func (c *Client) acquire(ctx context.Context) (*session, error) {
	select {
	case s := <-c.sessions:
		return s, nil
	default:
	}
	c.mu.Lock()
	if c.made < c.cfg.Sessions {
		c.made++
		c.mu.Unlock()
		s := &session{}
		if err := c.register(ctx, s); err != nil {
			c.mu.Lock()
			c.made--
			c.mu.Unlock()
			return nil, err
		}
		return s, nil
	}
	c.mu.Unlock()
	select {
	case s := <-c.sessions:
		return s, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) release(s *session) { c.sessions <- s }

func (c *Client) register(ctx context.Context, s *session) error {
	return c.do(ctx, true, func(ctx context.Context, cc *grpc.ClientConn, o ...grpc.CallOption) error {
		r, err := seedkvpb.NewSessionClient(cc).Register(ctx, &seedkvpb.RegisterRequest{}, o...)
		if err == nil {
			s.id, s.seq = r.ClientId, 0
		}
		return err
	})
}

// write runs one exactly-once write. A session that expired is replaced
// and the write is retried under the new one.
func (c *Client) write(ctx context.Context, fn func(ctx context.Context, h *seedkvpb.Header, cc *grpc.ClientConn, o ...grpc.CallOption) error) error {
	s, err := c.acquire(ctx)
	if err != nil {
		return wrap(err)
	}
	defer c.release(s)
	for {
		s.seq++
		h := &seedkvpb.Header{ClientId: s.id, Seq: s.seq}
		err := c.do(ctx, true, func(ctx context.Context, cc *grpc.ClientConn, o ...grpc.CallOption) error {
			return fn(ctx, h, cc, o...)
		})
		var e *Error
		if errors.As(err, &e) && e.Code == codes.Unauthenticated {
			if err := c.register(ctx, s); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

// Option adjusts one call.
type Option func(*callOpts)

type callOpts struct {
	mode     ReadMode
	pageSize uint32
}

// WithReadMode picks how a read is served (default Linearizable).
func WithReadMode(m ReadMode) Option { return func(o *callOpts) { o.mode = m } }

// WithPageSize sets how many pairs a Scan fetches per request (default 500).
func WithPageSize(n int) Option { return func(o *callOpts) { o.pageSize = uint32(n) } }

func opts(list []Option) callOpts {
	o := callOpts{pageSize: 500}
	for _, f := range list {
		f(&o)
	}
	return o
}

// Item is a value with its version (the Raft index of its last write).
type Item struct {
	Key, Value []byte
	Version    uint64
}

// Get returns the value of key, or ErrNotFound.
func (c *Client) Get(ctx context.Context, key []byte, o ...Option) ([]byte, error) {
	it, err := c.GetItem(ctx, key, o...)
	return it.Value, err
}

// GetItem is Get with the version.
func (c *Client) GetItem(ctx context.Context, key []byte, o ...Option) (Item, error) {
	co := opts(o)
	var r *seedkvpb.GetResponse
	err := c.do(ctx, co.mode != Stale, func(ctx context.Context, cc *grpc.ClientConn, call ...grpc.CallOption) error {
		var err error
		r, err = seedkvpb.NewKVClient(cc).Get(ctx, &seedkvpb.GetRequest{Key: key, Mode: seedkvpb.ReadMode(co.mode)}, call...)
		return err
	})
	if err != nil {
		return Item{}, err
	}
	if !r.Found {
		return Item{}, ErrNotFound
	}
	return Item{Key: key, Value: r.Value, Version: r.Version}, nil
}

// Put sets key to value and returns the new version.
func (c *Client) Put(ctx context.Context, key, value []byte) (uint64, error) {
	var ver uint64
	err := c.write(ctx, func(ctx context.Context, h *seedkvpb.Header, cc *grpc.ClientConn, o ...grpc.CallOption) error {
		r, err := seedkvpb.NewKVClient(cc).Put(ctx, &seedkvpb.PutRequest{H: h, Key: key, Value: value}, o...)
		if err == nil {
			ver = r.Version
		}
		return err
	})
	return ver, err
}

// Delete removes key. Deleting a missing key is not an error.
func (c *Client) Delete(ctx context.Context, key []byte) error {
	return c.write(ctx, func(ctx context.Context, h *seedkvpb.Header, cc *grpc.ClientConn, o ...grpc.CallOption) error {
		_, err := seedkvpb.NewKVClient(cc).Delete(ctx, &seedkvpb.DeleteRequest{H: h, Key: key}, o...)
		return err
	})
}

// CAS sets key to value if its current value equals expect (or, with
// expect == Absent, if the key does not exist). On a mismatch ok is false
// and current is the value now stored.
func (c *Client) CAS(ctx context.Context, key, expect, value []byte) (ok bool, current []byte, err error) {
	err = c.write(ctx, func(ctx context.Context, h *seedkvpb.Header, cc *grpc.ClientConn, o ...grpc.CallOption) error {
		r, err := seedkvpb.NewKVClient(cc).CAS(ctx, &seedkvpb.CASRequest{H: h, Key: key, Value: value,
			Expect: expect, ExpectAbsent: expect == nil}, o...)
		if err == nil {
			ok, current = r.Ok, r.Current
		}
		return err
	})
	return ok, current, err
}

// Iterator walks a Scan page by page.
type Iterator struct {
	c          *Client
	ctx        context.Context
	start, end []byte
	o          callOpts
	page       []Item
	pos        int
	done       bool
	err        error
}

// Scan iterates keys in [start, end) in order. A nil end means no bound.
// Each page is one consistent read; pages are not one snapshot.
func (c *Client) Scan(ctx context.Context, start, end []byte, o ...Option) *Iterator {
	return &Iterator{c: c, ctx: ctx, start: start, end: end, o: opts(o), pos: -1}
}

// Next advances to the next pair; false at the end or on error (see Err).
func (it *Iterator) Next() bool {
	it.pos++
	for it.pos >= len(it.page) {
		if it.done || it.err != nil {
			return false
		}
		it.fetch()
	}
	return true
}

func (it *Iterator) fetch() {
	var r *seedkvpb.ScanResponse
	it.err = it.c.do(it.ctx, it.o.mode != Stale, func(ctx context.Context, cc *grpc.ClientConn, call ...grpc.CallOption) error {
		var err error
		r, err = seedkvpb.NewKVClient(cc).Scan(ctx, &seedkvpb.ScanRequest{Start: it.start, End: it.end,
			Limit: it.o.pageSize, Mode: seedkvpb.ReadMode(it.o.mode)}, call...)
		return err
	})
	if it.err != nil {
		return
	}
	it.page, it.pos = it.page[:0], 0
	for _, kv := range r.Kvs {
		it.page = append(it.page, Item{Key: kv.Key, Value: kv.Value, Version: kv.Version})
	}
	if len(r.Next) == 0 {
		it.done = true
	} else {
		it.start = r.Next
	}
}

// Item is the current pair.
func (it *Iterator) Item() Item { return it.page[it.pos] }

// Err is the error that stopped the iteration, if any.
func (it *Iterator) Err() error { return it.err }
