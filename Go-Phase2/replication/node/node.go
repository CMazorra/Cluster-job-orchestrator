// Package node runs one replica in real time: it serializes every event on
// it, advances its timers, and exchanges its messages with the other replicas
// over HTTP.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"runtime/debug"
	"sync"
	"time"

	"orchestrator/replication"
)

// ErrStopped is returned once the node was closed or has failed.
var ErrStopped = errors.New("replica stopped")

// Config of a node. Addrs has the host:port of every member of Replica,
// including this one.
type Config struct {
	Replica replication.Config
	Addrs   map[replication.ReplicaID]string
	Token   string // shared by the replicas, never empty

	TickInterval   time.Duration
	RequestTimeout time.Duration // a message not answered by then is lost
	Logger         *slog.Logger
}

const (
	DefaultTickInterval   = 10 * time.Millisecond
	DefaultRequestTimeout = 500 * time.Millisecond
)

// Node is a running replica.
//
// A failed save leaves the replica's memory ahead of its disk. From then on
// it must not answer anything, so any error of the replica stops the node for
// good: Done is closed, and the process is expected to exit.
type Node struct {
	cfg    Config
	log    *slog.Logger
	start  time.Time
	client *http.Client
	peers  map[replication.ReplicaID]*peer

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup // the timer and the messages being sent

	mu      sync.Mutex
	r       *replication.Replica
	err     error // why the node stopped
	stopped bool
	changed chan struct{} // closed after the next event; nil if nobody waits
	last    Status        // what was last logged
}

// Status describes a replica.
type Status struct {
	ReplicaID replication.ReplicaID `json:"replica_id"`
	Role      string                `json:"role"`
	Term      uint64                `json:"term"`
	Leader    replication.ReplicaID `json:"leader_id"` // 0: unknown
	Ready     bool                  `json:"ready"`
	// Unseeded: started without a state file and has received no state yet.
	Unseeded  bool   `json:"unseeded"`
	StateTerm uint64 `json:"state_term"`
	Version   uint64 `json:"version"`
	// Accepted is the version a majority holds, as far as a leader knows.
	Accepted uint64 `json:"accepted_version"`
}

// Start loads the replica from its storage and starts its timers. Requests of
// the other replicas must be served with Handler.
func Start(cfg Config, storage replication.Storage) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	n := &Node{
		cfg:   cfg,
		log:   cfg.Logger,
		start: time.Now(),
		peers: map[replication.ReplicaID]*peer{},
	}
	n.client = newClient()
	for _, id := range cfg.Replica.Members {
		if id != cfg.Replica.ID {
			n.peers[id] = &peer{id: id, addr: cfg.Addrs[id]}
		}
	}
	rng := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	r, err := replication.New(cfg.Replica, storage, rng, n.now())
	if err != nil {
		return nil, err
	}
	n.r = r
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.last = n.status()
	n.log.Info("replica_started", "term", n.last.Term, "state_term", n.last.StateTerm, "version", n.last.Version)
	if r.Unseeded() {
		n.log.Warn("replica_without_state", "meaning",
			"no state was found on disk: this replica will not vote until a leader sends it one")
	}
	n.wg.Add(1)
	go n.timer()
	return n, nil
}

func (c *Config) validate() error {
	if c.Token == "" {
		return errors.New("empty replica token")
	}
	if c.TickInterval <= 0 || c.RequestTimeout <= 0 {
		return errors.New("tick interval and request timeout must be positive")
	}
	seen := map[string]bool{}
	for _, id := range c.Replica.Members {
		addr := c.Addrs[id]
		if addr == "" || seen[addr] {
			return fmt.Errorf("replica %d has no address of its own", id)
		}
		seen[addr] = true
	}
	if len(c.Addrs) != len(c.Replica.Members) {
		return errors.New("there must be one address per member")
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return nil
}

// now is the monotonic time the replica works with.
func (n *Node) now() time.Duration { return time.Since(n.start) }

// Done is closed when the node stops, whether closed or failed.
func (n *Node) Done() <-chan struct{} { return n.ctx.Done() }

// Err returns why the node failed, or nil if it runs or was closed.
func (n *Node) Err() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.err
}

// Close stops the node and waits for its goroutines.
func (n *Node) Close() {
	n.mu.Lock()
	n.stopped = true
	n.mu.Unlock()
	n.cancel()
	n.wg.Wait()
	n.client.CloseIdleConnections()
}

func (n *Node) timer() {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.TickInterval)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
			n.step(func(now time.Duration) ([]replication.Envelope, error) { return n.r.Tick(now) })
		}
	}
}

// step runs one event on the replica and sends what it returns. Nothing of
// the event may be answered to anyone when step returns an error.
func (n *Node) step(event func(now time.Duration) ([]replication.Envelope, error)) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	out, err := n.run(event)
	if err != nil {
		n.err, n.stopped = err, true
		n.log.Error("replica_failed", "error", err.Error())
		n.cancel()
		return ErrStopped
	}
	n.logChanges()
	if n.changed != nil {
		close(n.changed)
		n.changed = nil
	}
	for _, env := range out {
		n.send(env)
	}
	return nil
}

// run turns a panic into an error. net/http recovers panics of its handlers,
// so without this a replica left half way through an event would go on.
func (n *Node) run(event func(now time.Duration) ([]replication.Envelope, error)) (out []replication.Envelope, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("panic: %v\n%s", v, debug.Stack())
		}
	}()
	// The time is read with the lock held, so events never see it go back.
	return event(n.now())
}

func (n *Node) status() Status {
	s := Status{
		ReplicaID: n.r.ID(),
		Role:      n.r.Role().String(),
		Term:      n.r.Term(),
		Leader:    n.r.LeaderHint(),
		Ready:     n.r.Ready(),
		Unseeded:  n.r.Unseeded(),
		Accepted:  n.r.AcceptedVersion(),
	}
	if st := n.r.LatestState(); st != nil {
		s.StateTerm, s.Version = st.Term, st.Version
	}
	return s
}

// Status returns the current status of the replica.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.status()
}

func (n *Node) logChanges() {
	s, old := n.status(), n.last
	n.last = s
	if s.Role != old.Role || s.Term != old.Term || s.Leader != old.Leader {
		n.log.Info("role_changed", "term", s.Term, "role", s.Role, "leader_id", s.Leader)
	}
	if s.Ready && !old.Ready {
		n.log.Info("leader_ready", "term", s.Term, "version", s.Version)
	}
	if s.StateTerm != old.StateTerm || s.Version != old.Version {
		n.log.Info("state_saved", "term", s.Term, "state_term", s.StateTerm, "version", s.Version)
	}
	if s.Accepted != old.Accepted && s.Accepted != 0 {
		n.log.Info("version_accepted", "term", s.Term, "version", s.Accepted)
	}
}

// Propose applies a change to the latest state and returns the barrier to
// Wait for before telling anyone that it was accepted. See
// replication.Replica.Propose; apply runs with the replica locked.
func (n *Node) Propose(apply func(data []byte) (newData []byte, changed bool)) (replication.Barrier, error) {
	return n.barrier(func(now time.Duration) (replication.Barrier, []replication.Envelope, error, error) {
		version, out, err := n.r.Propose(now, apply)
		if errors.Is(err, replication.ErrNotLeader) || errors.Is(err, replication.ErrNotReady) {
			return replication.Barrier{}, nil, err, nil
		}
		if err != nil {
			return replication.Barrier{}, nil, nil, err
		}
		b, err := n.r.WaitAccepted(version)
		return b, out, err, nil
	})
}

// ConfirmLeadership returns the barrier to Wait for before answering a read
// with its snapshot.
func (n *Node) ConfirmLeadership() (replication.Barrier, error) {
	return n.barrier(func(time.Duration) (replication.Barrier, []replication.Envelope, error, error) {
		b, err := n.r.ConfirmLeadership()
		return b, nil, err, nil
	})
}

// barrier runs fn as an event. fn separates a refusal, which is an answer for
// the caller, from a failure, which stops the node.
func (n *Node) barrier(fn func(now time.Duration) (b replication.Barrier, out []replication.Envelope, refused, failed error)) (replication.Barrier, error) {
	var b replication.Barrier
	var refused error
	err := n.step(func(now time.Duration) (out []replication.Envelope, failed error) {
		b, out, refused, failed = fn(now)
		return out, failed
	})
	if err != nil {
		return replication.Barrier{}, err
	}
	return b, refused
}

// Wait blocks until the barrier is done. Any error means that the outcome is
// unknown: the change may still be accepted later.
func (n *Node) Wait(ctx context.Context, b replication.Barrier) error {
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return ErrStopped
		}
		done, err := n.r.Check(b)
		if done || err != nil {
			n.mu.Unlock()
			return err
		}
		if n.changed == nil {
			n.changed = make(chan struct{})
		}
		changed := n.changed
		n.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return ErrStopped
		}
	}
}
