package replication

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"
)

// Replica is one member of the replicated controller state.
type Replica struct {
	cfg     Config
	storage Storage
	rng     *rand.Rand
	p       Persistent // cached copy of what is on disk

	role             Role
	leader           ReplicaID // last known leader of the current term
	electionDeadline time.Duration

	// Candidate.
	votes         map[ReplicaID]bool
	voteResponded map[ReplicaID]bool
	nextVoteSend  time.Duration

	// Leader. All of it refers to the current term only.
	ready           bool
	startupVersion  uint64
	round           uint64
	roundSentAt     map[uint64]time.Duration
	nextRound       time.Duration
	ackedRound      map[ReplicaID]uint64
	match           map[ReplicaID]uint64
	accepted        uint64
	confirmedRound  uint64
	lastConfirmedAt time.Duration
}

// New loads the replica from storage. A storage without a record is a lost
// disk: the replica saves a record with a nil state, so that it stays unable
// to vote across restarts until a leader sends it a state.
func New(cfg Config, storage Storage, rng *rand.Rand, now time.Duration) (*Replica, error) {
	if cfg.ID <= 0 || !slices.Contains(cfg.Members, cfg.ID) || len(cfg.Members) < 1 {
		return nil, ErrBadConfig
	}
	p, found, err := storage.Load()
	if err != nil {
		return nil, err
	}
	r := &Replica{cfg: cfg, storage: storage, rng: rng, p: p}
	if !found {
		r.p = Persistent{}
		if err := r.persist(); err != nil {
			return nil, err
		}
	}
	r.resetElectionDeadline(now)
	return r, nil
}

// Accessors used by the server and by checks.

func (r *Replica) ID() ReplicaID         { return r.cfg.ID }
func (r *Replica) Role() Role            { return r.role }
func (r *Replica) Term() uint64          { return r.p.Term }
func (r *Replica) Ready() bool           { return r.role == Leader && r.ready }
func (r *Replica) Unseeded() bool        { return r.p.State == nil }
func (r *Replica) LeaderHint() ReplicaID { return r.leader }
func (r *Replica) AcceptedVersion() uint64 {
	if r.role != Leader {
		return 0
	}
	return r.accepted
}

// LatestState returns the newest state this replica has on disk (nil if none).
// It must not be modified.
func (r *Replica) LatestState() *State { return r.p.State }

func (r *Replica) majority() int { return len(r.cfg.Members)/2 + 1 }

func (r *Replica) peers() []ReplicaID {
	out := make([]ReplicaID, 0, len(r.cfg.Members)-1)
	for _, m := range r.cfg.Members {
		if m != r.cfg.ID {
			out = append(out, m)
		}
	}
	return out
}

func (r *Replica) persist() error {
	return r.storage.Save(r.p)
}

func (r *Replica) resetElectionDeadline(now time.Duration) {
	span := int64(r.cfg.ElectionMax - r.cfg.ElectionMin)
	jitter := time.Duration(0)
	if span > 0 {
		jitter = time.Duration(r.rng.Int64N(span + 1))
	}
	r.electionDeadline = now + r.cfg.ElectionMin + jitter
}

// observeTerm applies the common rule for any message or response carrying a
// higher term: save the new term with no vote, and become a follower. It does
// not reset the election deadline.
func (r *Replica) observeTerm(t uint64) error {
	if t <= r.p.Term {
		return nil
	}
	r.p.Term = t
	r.p.VotedFor = 0
	if err := r.persist(); err != nil {
		return err
	}
	r.becomeFollower()
	r.leader = 0
	return nil
}

func (r *Replica) becomeFollower() {
	r.role = Follower
	r.votes, r.voteResponded = nil, nil
	r.ready = false
	r.roundSentAt, r.ackedRound, r.match = nil, nil, nil
}

// Tick advances timers. Call it often (every few milliseconds).
func (r *Replica) Tick(now time.Duration) ([]Envelope, error) {
	switch r.role {
	case Leader:
		if now-r.lastConfirmedAt > r.cfg.QuorumTimeout {
			// Isolated leader: step down in the same term, nothing to save.
			r.becomeFollower()
			r.leader = 0
			r.resetElectionDeadline(now)
			return nil, nil
		}
		if now >= r.nextRound {
			return r.startRound(now), nil
		}
	case Candidate:
		if now >= r.electionDeadline {
			return r.startElection(now)
		}
		if now >= r.nextVoteSend {
			return r.sendVotes(now, true), nil
		}
	case Follower:
		if now >= r.electionDeadline {
			if r.Unseeded() {
				r.resetElectionDeadline(now)
				return nil, nil
			}
			return r.startElection(now)
		}
	}
	return nil, nil
}

func (r *Replica) startElection(now time.Duration) ([]Envelope, error) {
	r.p.Term++
	r.p.VotedFor = r.cfg.ID
	if err := r.persist(); err != nil {
		return nil, err
	}
	r.becomeFollower()
	r.role = Candidate
	r.leader = 0
	r.votes = map[ReplicaID]bool{r.cfg.ID: true}
	r.voteResponded = map[ReplicaID]bool{}
	r.resetElectionDeadline(now)
	if len(r.votes) >= r.majority() {
		return r.becomeLeader(now)
	}
	return r.sendVotes(now, false), nil
}

func (r *Replica) sendVotes(now time.Duration, onlyMissing bool) []Envelope {
	req := VoteRequest{Term: r.p.Term, Candidate: r.cfg.ID}
	if s := r.p.State; s != nil {
		req.StateTerm, req.Version = s.Term, s.Version
	}
	var out []Envelope
	for _, peer := range r.peers() {
		if onlyMissing && r.voteResponded[peer] {
			continue
		}
		out = append(out, Envelope{To: peer, Msg: req})
	}
	r.nextVoteSend = now + r.cfg.HeartbeatInterval
	return out
}

func (r *Replica) becomeLeader(now time.Duration) ([]Envelope, error) {
	r.role = Leader
	r.leader = r.cfg.ID
	r.votes, r.voteResponded = nil, nil
	r.ready = false
	r.round = 0
	r.roundSentAt = map[uint64]time.Duration{}
	r.ackedRound = map[ReplicaID]uint64{}
	r.match = map[ReplicaID]uint64{}
	r.accepted = 0
	r.confirmedRound = 0
	r.lastConfirmedAt = now
	// Startup write: the stored state under this leader's own term. The +1 on
	// the version is a convention; the new term alone already makes the pair
	// different from every earlier state.
	old := r.p.State
	r.p.State = &State{Term: r.p.Term, Version: old.Version + 1, Data: old.Data}
	if err := r.persist(); err != nil {
		return nil, err
	}
	r.startupVersion = r.p.State.Version
	r.updateProgress()
	return r.startRound(now), nil
}

func (r *Replica) startRound(now time.Duration) []Envelope {
	r.round++
	r.roundSentAt[r.round] = now
	r.nextRound = now + r.cfg.HeartbeatInterval
	latest := r.p.State
	var out []Envelope
	for _, peer := range r.peers() {
		req := AppendRequest{Term: r.p.Term, Leader: r.cfg.ID, Round: r.round}
		if r.match[peer] < latest.Version {
			req.State = latest
		}
		out = append(out, Envelope{To: peer, Msg: req})
	}
	return out
}

// Receive handles a message from another replica and returns what to send.
func (r *Replica) Receive(now time.Duration, from ReplicaID, msg Message) ([]Envelope, error) {
	switch m := msg.(type) {
	case VoteRequest:
		return r.onVoteRequest(now, from, m)
	case VoteResponse:
		return r.onVoteResponse(now, from, m)
	case AppendRequest:
		return r.onAppendRequest(now, from, m)
	case AppendResponse:
		return nil, r.onAppendResponse(from, m)
	}
	return nil, fmt.Errorf("unknown message %T", msg)
}

func (r *Replica) onVoteRequest(now time.Duration, from ReplicaID, m VoteRequest) ([]Envelope, error) {
	if m.Term < r.p.Term {
		return reply(from, VoteResponse{Term: r.p.Term}), nil
	}
	if err := r.observeTerm(m.Term); err != nil {
		return nil, err
	}
	cand := &State{Term: m.StateTerm, Version: m.Version}
	grant := (r.p.VotedFor == 0 || r.p.VotedFor == m.Candidate) &&
		r.p.State != nil && !cand.Less(r.p.State)
	if grant {
		if r.p.VotedFor != m.Candidate {
			r.p.VotedFor = m.Candidate
			if err := r.persist(); err != nil {
				return nil, err
			}
		}
		r.resetElectionDeadline(now)
	}
	return reply(from, VoteResponse{Term: r.p.Term, Granted: grant}), nil
}

func (r *Replica) onVoteResponse(now time.Duration, from ReplicaID, m VoteResponse) ([]Envelope, error) {
	if m.Term > r.p.Term {
		return nil, r.observeTerm(m.Term)
	}
	if r.role != Candidate || m.Term != r.p.Term {
		return nil, nil
	}
	r.voteResponded[from] = true
	if m.Granted {
		r.votes[from] = true
	}
	if len(r.votes) >= r.majority() {
		return r.becomeLeader(now)
	}
	return nil, nil
}

func (r *Replica) onAppendRequest(now time.Duration, from ReplicaID, m AppendRequest) ([]Envelope, error) {
	if m.Term < r.p.Term {
		return reply(from, AppendResponse{Term: r.p.Term}), nil
	}
	if err := r.observeTerm(m.Term); err != nil {
		return nil, err
	}
	if r.role == Leader {
		// Two leaders in one term: impossible if the rules hold.
		return nil, fmt.Errorf("%w: term %d, from %d", ErrSameTermLeader, m.Term, from)
	}
	if r.role == Candidate {
		r.becomeFollower()
	}
	r.leader = m.Leader
	r.resetElectionDeadline(now)
	if m.State != nil && r.p.State.Less(m.State) {
		r.p.State = m.State
		if err := r.persist(); err != nil {
			return nil, err
		}
	}
	resp := AppendResponse{Term: r.p.Term, OK: true, Round: m.Round}
	if s := r.p.State; s != nil {
		resp.HasState, resp.StateTerm, resp.Version = true, s.Term, s.Version
	}
	return reply(from, resp), nil
}

func (r *Replica) onAppendResponse(from ReplicaID, m AppendResponse) error {
	if m.Term > r.p.Term {
		return r.observeTerm(m.Term)
	}
	if r.role != Leader || m.Term != r.p.Term || !m.OK {
		return nil
	}
	if m.Round > r.ackedRound[from] {
		r.ackedRound[from] = m.Round
	}
	if !m.HasState {
		// The first round of a term carries the state, so this follower lost
		// its disk after that. Forget what it had, or it would get no state
		// until the next change. What was accepted stays accepted.
		delete(r.match, from)
	} else if m.StateTerm == r.p.Term && m.Version > r.match[from] {
		r.match[from] = m.Version
	}
	r.updateProgress()
	return nil
}

// updateProgress recomputes the accepted version and the confirmed round:
// the values held by at least majority-1 followers (the leader is the rest).
func (r *Replica) updateProgress() {
	need := r.majority() - 1
	if v := kthHighest(r.match, r.peers(), need); v > r.accepted {
		r.accepted = min(v, r.p.State.Version)
	}
	if need == 0 {
		r.accepted = r.p.State.Version
	}
	if r.accepted >= r.startupVersion {
		r.ready = true
	}
	c := kthHighest(r.ackedRound, r.peers(), need)
	if need == 0 {
		c = r.round
	}
	if c > r.confirmedRound {
		r.confirmedRound = c
		r.lastConfirmedAt = r.roundSentAt[c]
		for k := range r.roundSentAt {
			if k < c {
				delete(r.roundSentAt, k)
			}
		}
	}
}

// kthHighest returns the k-th highest value among ids (0 if fewer or k == 0).
func kthHighest(values map[ReplicaID]uint64, ids []ReplicaID, k int) uint64 {
	if k <= 0 {
		return 0
	}
	vals := make([]uint64, 0, len(ids))
	for _, id := range ids {
		vals = append(vals, values[id])
	}
	slices.Sort(vals)
	slices.Reverse(vals)
	if k > len(vals) {
		return 0
	}
	return vals[k-1]
}

func reply(to ReplicaID, m Message) []Envelope { return []Envelope{{To: to, Msg: m}} }

// Propose applies a change to the leader's latest state, accepted or not, and
// saves it on the leader's disk. apply receives the current data and returns
// the new data, or changed=false to leave the state untouched. It returns the
// version to wait for (with WaitAccepted) and the envelopes of an immediate
// round that sends the new state.
func (r *Replica) Propose(now time.Duration, apply func(data []byte) (newData []byte, changed bool)) (uint64, []Envelope, error) {
	if r.role != Leader {
		return 0, nil, ErrNotLeader
	}
	if !r.ready {
		return 0, nil, ErrNotReady
	}
	cur := r.p.State
	data, changed := apply(cur.Data)
	if !changed {
		return cur.Version, nil, nil
	}
	r.p.State = &State{Term: r.p.Term, Version: cur.Version + 1, Data: data}
	if err := r.persist(); err != nil {
		return 0, nil, err
	}
	return r.p.State.Version, r.startRound(now), nil
}

// Barrier is a condition a leader waits for before answering: a version that
// must be accepted and, for reads and lease renewals, a confirmation round
// started after the request arrived.
type Barrier struct {
	Term      uint64
	Version   uint64
	NeedRound bool
	Round     uint64 // last round already started when the request arrived
	// Snapshot is the leader's latest state when the barrier was taken: the
	// state a read must answer with once the barrier is done, never a newer
	// one that may not be accepted.
	Snapshot *State
}

// WaitAccepted returns a barrier for a version proposed in the current term.
func (r *Replica) WaitAccepted(version uint64) (Barrier, error) {
	if r.role != Leader {
		return Barrier{}, ErrNotLeader
	}
	return Barrier{Term: r.p.Term, Version: version, Snapshot: r.p.State}, nil
}

// ConfirmLeadership returns a barrier that is done once a majority confirms a
// round started after now and the latest state at now is accepted.
func (r *Replica) ConfirmLeadership() (Barrier, error) {
	if r.role != Leader {
		return Barrier{}, ErrNotLeader
	}
	if !r.ready {
		return Barrier{}, ErrNotReady
	}
	return Barrier{Term: r.p.Term, Version: r.p.State.Version, NeedRound: true, Round: r.round, Snapshot: r.p.State}, nil
}

// Check reports whether a barrier is done. ErrLeadershipLost means it will
// never be: the outcome of the change it waited for is unknown.
func (r *Replica) Check(b Barrier) (bool, error) {
	if r.role != Leader || r.p.Term != b.Term {
		return false, ErrLeadershipLost
	}
	if !r.ready || r.accepted < b.Version {
		return false, nil
	}
	if b.NeedRound && r.confirmedRound <= b.Round {
		return false, nil
	}
	return true, nil
}
