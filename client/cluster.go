package client

import (
	"context"

	"google.golang.org/grpc"

	"github.com/harisaisundhar/seedkv/api/seedkvpb"
)

// Member is one node in the cluster configuration.
type Member struct {
	ID         uint64 `json:"id"`
	PeerAddr   string `json:"peer_addr"`
	ClientAddr string `json:"client_addr,omitempty"`
	Learner    bool   `json:"learner"`
	Match      uint64 `json:"match,omitempty"` // leader's view of the node's log
	Next       uint64 `json:"next,omitempty"`
}

// Status is one node's view of the cluster.
type Status struct {
	Endpoint   string   `json:"endpoint"`
	ID         uint64   `json:"id"`
	Role       string   `json:"role"`
	Term       uint64   `json:"term"`
	Leader     uint64   `json:"leader"`
	LeaderAddr string   `json:"leader_addr,omitempty"`
	Commit     uint64   `json:"commit"`
	Applied    uint64   `json:"applied"`
	Checkpoint uint64   `json:"checkpoint"`
	Members    []Member `json:"members"`
	Err        string   `json:"error,omitempty"`
}

func members(ms []*seedkvpb.Member) []Member {
	out := make([]Member, len(ms))
	for i, m := range ms {
		out[i] = Member{ID: m.Id, PeerAddr: m.PeerAddr, ClientAddr: m.ClientAddr, Learner: m.Learner, Match: m.Match, Next: m.Next}
	}
	return out
}

// Statuses asks every endpoint for its status. A node that does not answer
// gets a Status with Err set.
func (c *Client) Statuses(ctx context.Context) []Status {
	var out []Status
	for _, addr := range c.cfg.Endpoints {
		st := Status{Endpoint: addr}
		cc, err := c.conn(addr)
		if err == nil {
			actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
			var r *seedkvpb.StatusResponse
			r, err = seedkvpb.NewClusterClient(cc).Status(actx, &seedkvpb.StatusRequest{})
			cancel()
			if err == nil {
				st = Status{Endpoint: addr, ID: r.Id, Role: r.Role, Term: r.Term, Leader: r.Leader, LeaderAddr: r.LeaderAddr,
					Commit: r.Commit, Applied: r.Applied, Checkpoint: r.Checkpoint, Members: members(r.Members)}
			}
		}
		if err != nil {
			st.Err = wrap(err).Error()
		}
		out = append(out, st)
	}
	return out
}

// Members lists the configuration as the leader sees it (with progress).
func (c *Client) Members(ctx context.Context) ([]Member, error) {
	var out []Member
	err := c.do(ctx, false, func(ctx context.Context, cc *grpc.ClientConn, o ...grpc.CallOption) error {
		r, err := seedkvpb.NewClusterClient(cc).Status(ctx, &seedkvpb.StatusRequest{}, o...)
		if err != nil {
			return err
		}
		if r.Leader != r.Id && r.LeaderAddr != "" {
			if lc, err := c.conn(r.LeaderAddr); err == nil {
				if lr, err := seedkvpb.NewClusterClient(lc).Status(ctx, &seedkvpb.StatusRequest{}); err == nil {
					r = lr
				}
			}
		}
		out = members(r.Members)
		return nil
	})
	return out, err
}

func (c *Client) change(ctx context.Context, fn func(ctx context.Context, cl seedkvpb.ClusterClient, o ...grpc.CallOption) (*seedkvpb.MemberResponse, error)) ([]Member, error) {
	var out []Member
	err := c.do(ctx, true, func(ctx context.Context, cc *grpc.ClientConn, o ...grpc.CallOption) error {
		r, err := fn(ctx, seedkvpb.NewClusterClient(cc), o...)
		if err == nil {
			out = members(r.Members)
		}
		return err
	})
	return out, err
}

// MemberAdd adds node id as a learner. Start the node with --join first.
func (c *Client) MemberAdd(ctx context.Context, id uint64, peerAddr string) ([]Member, error) {
	return c.change(ctx, func(ctx context.Context, cl seedkvpb.ClusterClient, o ...grpc.CallOption) (*seedkvpb.MemberResponse, error) {
		return cl.MemberAdd(ctx, &seedkvpb.MemberAddRequest{Id: id, PeerAddr: peerAddr}, o...)
	})
}

// MemberPromote makes a caught-up learner a voter.
func (c *Client) MemberPromote(ctx context.Context, id uint64) ([]Member, error) {
	return c.change(ctx, func(ctx context.Context, cl seedkvpb.ClusterClient, o ...grpc.CallOption) (*seedkvpb.MemberResponse, error) {
		return cl.MemberPromote(ctx, &seedkvpb.MemberPromoteRequest{Id: id}, o...)
	})
}

// MemberRemove removes node id. A removed node exits on its own.
func (c *Client) MemberRemove(ctx context.Context, id uint64) ([]Member, error) {
	return c.change(ctx, func(ctx context.Context, cl seedkvpb.ClusterClient, o ...grpc.CallOption) (*seedkvpb.MemberResponse, error) {
		return cl.MemberRemove(ctx, &seedkvpb.MemberRemoveRequest{Id: id}, o...)
	})
}
