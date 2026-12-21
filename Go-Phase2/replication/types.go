// Package replication keeps a full copy of the controller state on five
// replicas. A leader elected by majority, with terms, replicates the whole
// state tagged with (state_term, version); a change is accepted once three
// replicas hold it on disk.
//
// A Replica is a deterministic state machine: it owns no goroutines, no
// network and no clock. The caller passes the current monotonic time and every
// received message, and sends the envelopes the replica returns. The caller
// must serialize all calls on one replica (one event at a time).
package replication

import (
	"errors"
	"time"
)

// ReplicaID identifies a replica. Valid IDs are positive; 0 means "none".
type ReplicaID int

// State is the full replicated state, tagged with the term of the leader that
// wrote it and a version. Only the pair (Term, Version) is ordered; Version
// alone may go down when a new leader's state replaces an unaccepted one.
// Data is opaque to this package and must never be modified in place.
type State struct {
	Term    uint64
	Version uint64
	Data    []byte
}

// Less reports whether a is older than b. A nil state is older than any state.
func (a *State) Less(b *State) bool {
	if b == nil {
		return false
	}
	if a == nil {
		return true
	}
	if a.Term != b.Term {
		return a.Term < b.Term
	}
	return a.Version < b.Version
}

// Persistent is everything a replica keeps on disk. State is nil only when the
// replica started without a state file and has not yet received a state from
// a leader (the disk was lost); such a replica neither votes nor stands for
// election.
type Persistent struct {
	Term     uint64
	VotedFor ReplicaID
	State    *State
}

// Storage saves the persistent record atomically and durably. Save must not
// return before the record would survive a crash (write a temporary file,
// fsync it, rename it over the old one and fsync the directory).
type Storage interface {
	// Load returns the saved record, or found=false if there is none.
	Load() (p Persistent, found bool, err error)
	Save(p Persistent) error
}

// Initialize writes the initial record (term 0, no vote, empty non-nil state)
// to a storage that has none. It refuses a storage that already has a record:
// running it on a volume with data would be the same as losing that disk.
func Initialize(s Storage) error {
	_, found, err := s.Load()
	if err != nil {
		return err
	}
	if found {
		return ErrAlreadyInitialized
	}
	return s.Save(Persistent{State: &State{}})
}

// Message is one of VoteRequest, VoteResponse, AppendRequest, AppendResponse.
type Message interface{ term() uint64 }

// VoteRequest asks for a vote in Term. StateTerm and Version describe the
// state the candidate has on disk.
type VoteRequest struct {
	Term      uint64
	Candidate ReplicaID
	StateTerm uint64
	Version   uint64
}

// VoteResponse answers a VoteRequest with the responder's term after
// processing it.
type VoteResponse struct {
	Term    uint64
	Granted bool
}

// AppendRequest is the leader's heartbeat, state transfer and leadership
// confirmation round in one message. State is set only when the follower is
// not known to hold the leader's latest version.
type AppendRequest struct {
	Term   uint64
	Leader ReplicaID
	Round  uint64
	State  *State
}

// AppendResponse answers an AppendRequest. Round, HasState, StateTerm and
// Version are only meaningful when OK is true; HasState is false while the
// follower has no state at all.
type AppendResponse struct {
	Term      uint64
	OK        bool
	Round     uint64
	HasState  bool
	StateTerm uint64
	Version   uint64
}

func (m VoteRequest) term() uint64    { return m.Term }
func (m VoteResponse) term() uint64   { return m.Term }
func (m AppendRequest) term() uint64  { return m.Term }
func (m AppendResponse) term() uint64 { return m.Term }

// Envelope is a message to send to another replica.
type Envelope struct {
	To  ReplicaID
	Msg Message
}

// Role of a replica.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// Config holds the identity of a replica and its timing parameters.
type Config struct {
	ID ReplicaID
	// Members lists all replicas, including ID. Its order fixes the order in
	// which messages are produced, which keeps runs reproducible.
	Members []ReplicaID

	HeartbeatInterval time.Duration // leader round interval; also vote resend
	ElectionMin       time.Duration
	ElectionMax       time.Duration
	// QuorumTimeout: a leader that has not confirmed a round sent within this
	// long steps down without changing term.
	QuorumTimeout time.Duration
}

// DefaultConfig returns the configured timings: rounds every 250 ms, election
// timeout 1-2 s, leader steps down after 2 s without a confirmed round.
func DefaultConfig(id ReplicaID, members []ReplicaID) Config {
	return Config{
		ID:                id,
		Members:           members,
		HeartbeatInterval: 250 * time.Millisecond,
		ElectionMin:       1 * time.Second,
		ElectionMax:       2 * time.Second,
		QuorumTimeout:     2 * time.Second,
	}
}

var (
	ErrNotLeader          = errors.New("not the leader")
	ErrNotReady           = errors.New("leader not ready")
	ErrLeadershipLost     = errors.New("leadership lost")
	ErrAlreadyInitialized = errors.New("storage already initialized")
	ErrBadConfig          = errors.New("invalid replica configuration")
	ErrSameTermLeader     = errors.New("append from another leader of the same term")
)
