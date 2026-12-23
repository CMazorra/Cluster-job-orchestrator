package sim

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"orchestrator/replication"
)

const maxViolations = 20

type voteKey struct {
	voter replication.ReplicaID
	term  uint64
}

type pair struct{ term, version uint64 }

// checker holds the ground truth of a run, which no replica can see, and
// verifies the invariants against it:
//
//  1. at most one leader per term;
//  2. no accepted change is lost: every leader, once ready, holds every change
//     committed in an earlier term;
//  3. the (state_term, version) pair on each disk never goes down;
//  4. no confirmation by a replaced leader: a leader of term T never confirms
//     a request it received after a leader of a higher term was elected;
//  5. no client operation is applied twice;
//  6. no replica grants two different votes in one term;
//  7. a leader never claims as accepted a version that is not on a majority
//     of disks, and a client never sees a success that is not committed;
//  8. reads are linearizable: a read includes every write acknowledged before
//     it started, and answers with a committed state;
//  9. progress: in the final quiet period every client completes operations.
type checker struct {
	s          *Sim
	violations []string

	leaderOf  map[uint64]replication.ReplicaID
	electedAt map[uint64]time.Duration
	votes     map[voteKey]replication.ReplicaID

	disk        map[replication.ReplicaID]*replication.State
	lastPair    map[replication.ReplicaID]pair
	statesByKey map[pair][]byte // every state ever saved, by its pair

	committed      map[uint64]uint64 // term -> highest committed version
	committedUnion map[string]bool   // every op of every committed state
	readyStartup   map[uint64]map[string]bool

	acked      map[string]time.Duration
	quietStart time.Duration
	progress   map[int]int // client -> completed operations in the quiet period

	cache map[string]*appState

	ag agentChecker
}

func newChecker(s *Sim) *checker {
	return &checker{
		s:              s,
		leaderOf:       map[uint64]replication.ReplicaID{},
		electedAt:      map[uint64]time.Duration{},
		votes:          map[voteKey]replication.ReplicaID{},
		disk:           map[replication.ReplicaID]*replication.State{},
		lastPair:       map[replication.ReplicaID]pair{},
		statesByKey:    map[pair][]byte{},
		committed:      map[uint64]uint64{},
		committedUnion: map[string]bool{},
		readyStartup:   map[uint64]map[string]bool{},
		acked:          map[string]time.Duration{},
		progress:       map[int]int{},
		cache:          map[string]*appState{},
		quietStart:     -1,
		ag:             newAgentChecker(),
	}
}

func (c *checker) violate(format string, args ...any) {
	if len(c.violations) < maxViolations {
		c.violations = append(c.violations, fmt.Sprintf("t=%v: ", c.s.now)+fmt.Sprintf(format, args...))
	}
}

// decode parses replicated data; results are cached and must not be modified.
func (c *checker) decode(data []byte) *appState {
	key := string(data)
	if a, ok := c.cache[key]; ok {
		return a
	}
	a := &appState{}
	if len(data) > 0 {
		if err := json.Unmarshal(data, a); err != nil {
			panic(err)
		}
	}
	c.cache[key] = a
	return a
}

func (c *checker) opsOf(data []byte) map[string]bool {
	set := map[string]bool{}
	for _, op := range c.decode(data).Ops {
		set[op] = true
	}
	return set
}

func (c *checker) onSave(id replication.ReplicaID, p replication.Persistent) {
	st := p.State
	if st == nil {
		return
	}
	cur := pair{st.Term, st.Version}
	if last, ok := c.lastPair[id]; ok && (cur.term < last.term || (cur.term == last.term && cur.version < last.version)) {
		c.violate("invariant 3: replica %d disk went from %v to %v", id, last, cur)
	}
	c.lastPair[id] = cur
	c.disk[id] = st
	if prev, ok := c.statesByKey[cur]; ok && string(prev) != string(st.Data) {
		c.violate("invariant 1: two different states share the pair %v", cur)
	}
	c.statesByKey[cur] = st.Data
	c.onOrchSaved(c.decode(st.Data).Orch, false)
	ops := c.decode(st.Data).Ops
	if len(ops) != len(c.opsOf(st.Data)) {
		c.violate("invariant 5: replica %d state %v applies an operation twice", id, cur)
	}
	c.updateCommitted(st.Term)
}

func (c *checker) onDiskLost(id replication.ReplicaID) {
	delete(c.disk, id)
	delete(c.lastPair, id)
}

// updateCommitted recomputes the highest version of term t held by a
// majority of disks at this moment.
func (c *checker) updateCommitted(t uint64) {
	var versions []uint64
	for _, st := range c.disk {
		if st.Term == t {
			versions = append(versions, st.Version)
		}
	}
	need := replicaCount/2 + 1
	if len(versions) < need {
		return
	}
	slices.Sort(versions)
	slices.Reverse(versions)
	v := versions[need-1]
	if v <= c.committed[t] {
		return
	}
	c.committed[t] = v
	data, ok := c.statesByKey[pair{t, v}]
	if !ok {
		c.violate("committed state %v was never saved", pair{t, v})
		return
	}
	c.onOrchSaved(c.decode(data).Orch, true)
	ops := c.opsOf(data)
	for op := range ops {
		c.committedUnion[op] = true
	}
	// A commit in term t after a leader of a higher term was ready would be a
	// change that leader cannot have.
	for lt, startup := range c.readyStartup {
		if lt > t {
			for op := range ops {
				if !startup[op] {
					c.violate("invariant 2: %s committed in term %d after leader of term %d started without it", op, t, lt)
				}
			}
		}
	}
}

func (c *checker) onVoteGranted(voter replication.ReplicaID, term uint64, candidate replication.ReplicaID) {
	k := voteKey{voter, term}
	if prev, ok := c.votes[k]; ok && prev != candidate {
		c.violate("invariant 6: replica %d voted for %d and %d in term %d", voter, prev, candidate, term)
	}
	c.votes[k] = candidate
}

// afterEvent runs the checks that look at every replica's role.
func (c *checker) afterEvent() {
	for _, id := range c.s.members {
		r := c.s.replicas[id]
		if r == nil || r.Role() != replication.Leader {
			continue
		}
		t := r.Term()
		if prev, ok := c.leaderOf[t]; ok && prev != id {
			c.violate("invariant 1: replicas %d and %d are both leaders of term %d", prev, id, t)
		} else if !ok {
			c.leaderOf[t] = id
			c.electedAt[t] = c.s.now
		}
		if a := r.AcceptedVersion(); a > 0 && c.committed[t] < a {
			c.violate("invariant 7: leader %d of term %d claims version %d accepted, majority holds %d", id, t, a, c.committed[t])
		}
		if r.Ready() {
			if _, ok := c.readyStartup[t]; !ok {
				c.onLeaderReady(t, r.LatestState())
			}
		}
	}
}

func (c *checker) onLeaderReady(t uint64, st *replication.State) {
	startup := c.opsOf(st.Data)
	c.readyStartup[t] = startup
	for ct, v := range c.committed {
		if ct >= t {
			continue
		}
		for op := range c.opsOf(c.statesByKey[pair{ct, v}]) {
			if !startup[op] {
				c.violate("invariant 2: leader of term %d is ready without %s, committed in term %d", t, op, ct)
			}
		}
	}
}

// onReadConfirmed checks invariant 4 for a read confirmed by a leader of
// term t that received the request at received.
func (c *checker) onReadConfirmed(t uint64, received time.Duration) {
	for lt, at := range c.electedAt {
		if lt > t && at < received {
			c.violate("invariant 4: leader of term %d confirmed a request received at %v, after term %d was elected at %v", t, received, lt, at)
		}
	}
}

func (c *checker) onAck(client int, op string) {
	if !c.committedUnion[op] {
		c.violate("invariant 7: client %d saw %s acknowledged but it is not committed", client, op)
	}
	if _, ok := c.acked[op]; !ok {
		c.acked[op] = c.s.now
	}
}

func (c *checker) onRead(client int, started time.Duration, resp clientResponse) {
	if c.committed[resp.Term] < resp.Version {
		c.violate("invariant 8: client %d read state %v, which is not committed", client, pair{resp.Term, resp.Version})
	}
	got := map[string]bool{}
	for _, op := range resp.Ops {
		got[op] = true
	}
	for op, at := range c.acked {
		if at < started && !got[op] {
			c.violate("invariant 8: client %d read started at %v misses %s, acknowledged at %v", client, started, op, at)
		}
	}
}

func (c *checker) onClientProgress(client int) {
	if c.quietStart >= 0 && c.s.now >= c.quietStart {
		c.progress[client]++
	}
}

func (c *checker) finish() {
	for i := range c.s.clients {
		if c.progress[i] == 0 {
			c.violate("invariant 9: client %d completed nothing in the quiet period that started at %v", i, c.quietStart)
		}
	}
	c.finishAgents()
}
