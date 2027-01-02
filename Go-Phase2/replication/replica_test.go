package replication

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"
)

type memStore struct {
	p     Persistent
	found bool
	saves int
}

func (m *memStore) Load() (Persistent, bool, error) { return m.p, m.found, nil }
func (m *memStore) Save(p Persistent) error {
	m.p, m.found = p, true
	m.saves++
	return nil
}

var members = []ReplicaID{1, 2, 3, 4, 5}

func newReplica(t *testing.T, id ReplicaID, store *memStore) *Replica {
	t.Helper()
	r, err := New(DefaultConfig(id, members), store, rand.New(rand.NewPCG(uint64(id), 7)), 0)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func initialized(t *testing.T) *memStore {
	t.Helper()
	s := &memStore{}
	if err := Initialize(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestInitializeRefusesExistingRecord(t *testing.T) {
	s := initialized(t)
	if err := Initialize(s); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("got %v, want ErrAlreadyInitialized", err)
	}
}

func TestMissingDiskStaysUnseededAcrossRestart(t *testing.T) {
	s := &memStore{}
	r := newReplica(t, 1, s)
	if !r.Unseeded() || !s.found || s.p.State != nil {
		t.Fatal("a replica without a disk must save a record with a nil state")
	}
	// A higher term is saved, then the replica restarts before any state.
	if _, err := r.Receive(0, 2, VoteRequest{Term: 3, Candidate: 2}); err != nil {
		t.Fatal(err)
	}
	r = newReplica(t, 1, s)
	out, _ := r.Receive(0, 3, VoteRequest{Term: 4, Candidate: 3})
	if out[0].Msg.(VoteResponse).Granted {
		t.Fatal("an unseeded replica must not vote, also after a restart")
	}
	if out, _ := r.Tick(10 * time.Second); len(out) != 0 || r.Role() != Follower {
		t.Fatal("an unseeded replica must not stand for election")
	}
}

func TestOneVotePerTermSurvivesRestart(t *testing.T) {
	s := initialized(t)
	r := newReplica(t, 1, s)
	out, _ := r.Receive(0, 2, VoteRequest{Term: 1, Candidate: 2})
	if !out[0].Msg.(VoteResponse).Granted {
		t.Fatal("first vote of the term must be granted")
	}
	r = newReplica(t, 1, s)
	out, _ = r.Receive(0, 3, VoteRequest{Term: 1, Candidate: 3})
	if out[0].Msg.(VoteResponse).Granted {
		t.Fatal("second vote in the same term after a restart")
	}
	out, _ = r.Receive(0, 2, VoteRequest{Term: 1, Candidate: 2})
	if !out[0].Msg.(VoteResponse).Granted {
		t.Fatal("a repeated request from the same candidate gets the same answer")
	}
}

func TestNoVoteForOlderState(t *testing.T) {
	s := initialized(t)
	s.p.State = &State{Term: 2, Version: 5}
	r := newReplica(t, 1, s)
	out, _ := r.Receive(0, 2, VoteRequest{Term: 3, Candidate: 2, StateTerm: 1, Version: 9})
	if out[0].Msg.(VoteResponse).Granted {
		t.Fatal("voted for a candidate whose state is older (lower state term)")
	}
	if r.Term() != 3 {
		t.Fatal("the higher term must still be saved")
	}
}

func TestHigherTermDoesNotResetElectionDeadline(t *testing.T) {
	s := initialized(t)
	r := newReplica(t, 1, s)
	deadline := r.electionDeadline
	// A candidate with an older state: the vote is refused.
	s.p.State = &State{Term: 0, Version: 3}
	r.p.State = s.p.State
	if _, err := r.Receive(deadline-time.Millisecond, 2, VoteRequest{Term: 5, Candidate: 2}); err != nil {
		t.Fatal(err)
	}
	if r.electionDeadline != deadline {
		t.Fatal("seeing a higher term must not reset the election deadline")
	}
}

func TestStaleAppendRejectedWithTerm(t *testing.T) {
	s := initialized(t)
	s.p.Term = 4
	r := newReplica(t, 1, s)
	out, _ := r.Receive(0, 2, AppendRequest{Term: 3, Leader: 2, Round: 1, State: &State{Term: 3, Version: 9}})
	resp := out[0].Msg.(AppendResponse)
	if resp.OK || resp.Term != 4 || r.LatestState().Version != 0 {
		t.Fatalf("stale append must be refused with the current term, got %+v", resp)
	}
}

func TestOlderStateNeverOverwritesNewer(t *testing.T) {
	s := initialized(t)
	r := newReplica(t, 1, s)
	newer := &State{Term: 2, Version: 6}
	r.Receive(0, 2, AppendRequest{Term: 2, Leader: 2, Round: 2, State: newer})
	out, _ := r.Receive(0, 2, AppendRequest{Term: 2, Leader: 2, Round: 1, State: &State{Term: 2, Version: 5}})
	resp := out[0].Msg.(AppendResponse)
	if r.LatestState() != newer || !resp.OK || resp.Version != 6 {
		t.Fatalf("a late copy replaced a newer state: %+v", resp)
	}
	// A new leader's startup state replaces an unaccepted higher version.
	r.Receive(0, 3, AppendRequest{Term: 3, Leader: 3, Round: 1, State: &State{Term: 3, Version: 4}})
	if st := r.LatestState(); st.Term != 3 || st.Version != 4 {
		t.Fatalf("state of a higher term must replace the old one, got %+v", st)
	}
}

// elect makes replica 1 leader of term 1 with the votes of 2 and 3.
func elect(t *testing.T) *Replica {
	t.Helper()
	r := newReplica(t, 1, initialized(t))
	now := 3 * time.Second
	if _, err := r.Tick(now); err != nil || r.Role() != Candidate {
		t.Fatalf("expected candidate, got %v %v", r.Role(), err)
	}
	r.Receive(now, 2, VoteResponse{Term: 1, Granted: true})
	r.Receive(now, 3, VoteResponse{Term: 1, Granted: true})
	if r.Role() != Leader || r.Ready() {
		t.Fatal("expected a leader that is not ready yet")
	}
	return r
}

func TestLeaderReadyOnlyAfterStartupOnMajority(t *testing.T) {
	r := elect(t)
	st := r.LatestState()
	if st.Term != 1 || st.Version != 1 {
		t.Fatalf("startup state must carry the new term, got %+v", st)
	}
	r.Receive(0, 2, AppendResponse{Term: 1, OK: true, Round: 1, HasState: true, StateTerm: 1, Version: 1})
	if r.Ready() {
		t.Fatal("ready with two of five")
	}
	if _, _, err := r.Propose(0, func(d []byte) ([]byte, bool) { return d, true }); !errors.Is(err, ErrNotReady) {
		t.Fatal("proposals must wait for the startup write")
	}
	r.Receive(0, 3, AppendResponse{Term: 1, OK: true, Round: 1, HasState: true, StateTerm: 1, Version: 1})
	if !r.Ready() {
		t.Fatal("not ready with three of five")
	}
}

func TestConfirmationNeedsRoundAfterRequest(t *testing.T) {
	r := elect(t)
	for _, id := range []ReplicaID{2, 3} {
		r.Receive(0, id, AppendResponse{Term: 1, OK: true, Round: 1, HasState: true, StateTerm: 1, Version: 1})
	}
	b, err := r.ConfirmLeadership()
	if err != nil {
		t.Fatal(err)
	}
	if done, _ := r.Check(b); done {
		t.Fatal("confirmed with acks of a round sent before the request")
	}
	out, _ := r.Tick(4 * time.Second)
	round := out[0].Msg.(AppendRequest).Round
	r.Receive(0, 2, AppendResponse{Term: 1, OK: true, Round: round, HasState: true, StateTerm: 1, Version: 1})
	if done, _ := r.Check(b); done {
		t.Fatal("confirmed by two of five")
	}
	r.Receive(0, 4, AppendResponse{Term: 1, OK: true, Round: round, HasState: true, StateTerm: 1, Version: 1})
	if done, _ := r.Check(b); !done {
		t.Fatal("not confirmed by three of five on a later round")
	}
}

func TestReadSnapshotIsTakenAtRequest(t *testing.T) {
	r := elect(t)
	for _, id := range []ReplicaID{2, 3} {
		r.Receive(0, id, AppendResponse{Term: 1, OK: true, Round: 1, HasState: true, StateTerm: 1, Version: 1})
	}
	b, _ := r.ConfirmLeadership()
	if _, _, err := r.Propose(0, func([]byte) ([]byte, bool) { return []byte("x"), true }); err != nil {
		t.Fatal(err)
	}
	if b.Snapshot.Version != 1 || r.LatestState().Version != 2 {
		t.Fatal("a read must answer with the state at its arrival, not a newer unaccepted one")
	}
}

func TestIsolatedLeaderStepsDown(t *testing.T) {
	r := elect(t)
	b, _ := r.WaitAccepted(1)
	r.Tick(3*time.Second + 2*time.Second + time.Millisecond)
	if r.Role() != Follower || r.Term() != 1 {
		t.Fatalf("isolated leader must step down in the same term, got %v term %d", r.Role(), r.Term())
	}
	if _, err := r.Check(b); !errors.Is(err, ErrLeadershipLost) {
		t.Fatal("waits must fail when the leader steps down")
	}
	// Responses of its old rounds are ignored.
	r.Receive(0, 2, AppendResponse{Term: 1, OK: true, Round: 1, HasState: true, StateTerm: 1, Version: 1})
	if r.AcceptedVersion() != 0 || r.Ready() {
		t.Fatal("a stepped-down replica must ignore responses to its rounds")
	}
}

func TestResponseWithHigherTermDemotesLeader(t *testing.T) {
	r := elect(t)
	r.Receive(0, 4, AppendResponse{Term: 7})
	if r.Role() != Follower || r.Term() != 7 {
		t.Fatal("a response with a higher term must demote the leader")
	}
}

// A follower that comes back without its disk during the same term must get
// the state again, even though it had confirmed it before.
func TestLeaderSendsStateAgainAfterLostDisk(t *testing.T) {
	r := elect(t)
	term, version := r.Term(), r.LatestState().Version
	for _, id := range []ReplicaID{2, 3, 4, 5} {
		if _, err := r.Receive(0, id, AppendResponse{Term: term, OK: true, Round: 1, HasState: true, StateTerm: term, Version: version}); err != nil {
			t.Fatal(err)
		}
	}
	round := func(now time.Duration) map[ReplicaID]AppendRequest {
		out, err := r.Tick(now)
		if err != nil || len(out) != 4 {
			t.Fatalf("round: %d messages, error %v", len(out), err)
		}
		sent := map[ReplicaID]AppendRequest{}
		for _, env := range out {
			sent[env.To] = env.Msg.(AppendRequest)
		}
		return sent
	}
	sent := round(4 * time.Second)
	if sent[2].State != nil {
		t.Fatal("the state was sent to a follower that has it")
	}

	empty := newReplica(t, 2, &memStore{})
	out, err := empty.Receive(0, 1, sent[2])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Receive(4*time.Second, 2, out[0].Msg); err != nil {
		t.Fatal(err)
	}
	if r.AcceptedVersion() != version || !r.Ready() {
		t.Fatal("an accepted version was taken back")
	}
	sent = round(4500 * time.Millisecond)
	if sent[2].State == nil || sent[3].State != nil {
		t.Fatal("only the follower without a state must get it again")
	}
	if _, err := empty.Receive(time.Second, 1, sent[2]); err != nil || empty.Unseeded() {
		t.Fatalf("still without a state, error %v", err)
	}
}
