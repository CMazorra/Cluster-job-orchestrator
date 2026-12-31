package sim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"orchestrator/agent"
	"orchestrator/replication"
)

// Attempt states, as in the contract.
const (
	statePending  = "PENDING"
	stateRunning  = "RUNNING"
	stateUnknown  = "UNKNOWN"
	stateStopping = "STOPPING"
	stateStopped  = "STOPPED"
	stateFailed   = "FAILED"
)

const (
	simJob      = "job"
	attemptCPU  = 1.0
	intervalMs  = 250
	keepEnded   = 20 // ended attempts kept per job
	scaleMarker = "/scale="
)

// orchState is the replicated orchestration state of the simulation: one
// job, the agent registry and the attempts. It is a small model of the
// domain, enough to exercise leases, fencing and replacement.
type orchState struct {
	Desired         int                     `json:"desired"`
	NextAttempt     int                     `json:"next_attempt"`
	NextIncarnation uint64                  `json:"next_incarnation"`
	Agents          map[string]*agentRecord `json:"agents,omitempty"`
	Attempts        []*attempt              `json:"attempts,omitempty"`
}

type agentRecord struct {
	CPU         float64 `json:"cpu"`
	BootID      uint64  `json:"boot_id"`
	Incarnation uint64  `json:"incarnation"`
	Lost        bool    `json:"lost,omitempty"`
}

type attempt struct {
	ID          string `json:"id"`
	Replaces    string `json:"replaces,omitempty"`
	Agent       string `json:"agent,omitempty"`
	Incarnation uint64 `json:"incarnation,omitempty"`
	State       string `json:"state"`
	// Released: a FAILED attempt whose process can no longer be alive. An
	// unreleased one still holds its slot, so it is not replaced yet.
	Released bool `json:"released,omitempty"`
	Replaced bool `json:"replaced,omitempty"`
}

func (a *attempt) active() bool {
	return a.State == statePending || a.State == stateRunning || a.State == stateUnknown
}

// occupies reports whether the attempt counts for the target.
func (a *attempt) occupies() bool {
	return a.active() || (a.State == stateFailed && !a.Released)
}

// holdsCPU reports whether the attempt may still have a process on its agent.
func (a *attempt) holdsCPU() bool { return a.occupies() || a.State == stateStopping }

func (a *attempt) ended() bool {
	return a.State == stateStopped || (a.State == stateFailed && a.Released)
}

func cloneOrch(o *orchState, initialDesired int) *orchState {
	if o == nil {
		return &orchState{Desired: initialDesired, Agents: map[string]*agentRecord{}}
	}
	b, err := json.Marshal(o)
	if err != nil {
		panic(err)
	}
	n := &orchState{}
	if err := json.Unmarshal(b, n); err != nil {
		panic(err)
	}
	if n.Agents == nil {
		n.Agents = map[string]*agentRecord{}
	}
	return n
}

func (o *orchState) sortedAgents() []string {
	ids := make([]string, 0, len(o.Agents))
	for id := range o.Agents {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (o *orchState) find(id string) *attempt {
	for _, a := range o.Attempts {
		if a.ID == id {
			return a
		}
	}
	return nil
}

// release marks every attempt of an incarnation as no longer able to run:
// its agent was lost or came back as a new process.
func (o *orchState) release(agentID string, inc uint64) {
	for _, a := range o.Attempts {
		if a.Agent != agentID || a.Incarnation != inc {
			continue
		}
		switch {
		case a.active():
			a.State, a.Released = stateFailed, true
		case a.State == stateStopping:
			a.State = stateStopped
		case a.State == stateFailed:
			a.Released = true
		}
	}
}

// observe applies the latest report of one agent.
func (o *orchState) observe(rep agent.HeartbeatRequest, maxMissed int, releaseAbandoned bool) {
	rec := o.Agents[rep.AgentID]
	if rec == nil || rec.Lost || rec.Incarnation != rep.Incarnation {
		return
	}
	for _, in := range rep.Instances {
		a := o.find(in.InstanceID)
		if a == nil || a.Agent != rep.AgentID || a.Incarnation != rep.Incarnation {
			continue
		}
		switch in.Status {
		case agent.Exited:
			switch {
			case a.active():
				a.State, a.Released = stateFailed, true
			case a.State == stateStopping:
				a.State = stateStopped
			case a.State == stateFailed:
				a.Released = true
			}
		case agent.Running:
			if a.State == statePending || a.State == stateUnknown {
				a.State = stateRunning
			}
		case agent.Unanswered:
			if a.State != stateRunning && a.State != stateUnknown {
				continue
			}
			if in.Missed >= maxMissed {
				a.State, a.Released = stateFailed, releaseAbandoned // abandoned: wait for its end
			} else {
				a.State = stateUnknown
			}
		}
	}
}

// silence marks what an agent was running when it stopped reporting. It counts
// no missed probe: the attempts are RUNNING again if the agent comes back, and
// FAILED only if it is given up.
func (o *orchState) silence(agentID string) {
	for _, a := range o.Attempts {
		if a.Agent == agentID && a.State == stateRunning {
			a.State = stateUnknown
		}
	}
}

// reconcile moves the attempts towards the target.
func (o *orchState) reconcile() {
	var occupied []*attempt
	for _, a := range o.Attempts {
		if a.occupies() {
			occupied = append(occupied, a)
		}
	}
	if excess := len(occupied) - o.Desired; excess > 0 {
		rank := map[string]int{statePending: 0, stateUnknown: 1, stateRunning: 2}
		var stoppable []*attempt
		for _, a := range occupied {
			if a.active() {
				stoppable = append(stoppable, a)
			}
		}
		slices.SortStableFunc(stoppable, func(x, y *attempt) int {
			if rank[x.State] != rank[y.State] {
				return rank[x.State] - rank[y.State]
			}
			return attemptNumber(y.ID) - attemptNumber(x.ID) // newest first
		})
		for _, a := range stoppable[:min(excess, len(stoppable))] {
			if a.State == statePending && a.Agent == "" {
				a.State = stateStopped // never had a process
			} else {
				a.State = stateStopping
			}
		}
	}
	for n := len(occupied); n < o.Desired; n++ {
		replaces := ""
		for _, a := range o.Attempts {
			if a.State == stateFailed && a.Released && !a.Replaced {
				a.Replaced = true
				replaces = a.ID
				break
			}
		}
		o.NextAttempt++
		o.Attempts = append(o.Attempts, &attempt{
			ID:       fmt.Sprintf("%s/%d", simJob, o.NextAttempt),
			Replaces: replaces,
			State:    statePending,
		})
	}
	o.prune()
}

// prune keeps at most keepEnded ended attempts. A failed attempt that is not
// replaced yet is kept: its replacement must name it.
func (o *orchState) prune() {
	ended := 0
	for _, a := range o.Attempts {
		if a.ended() && (a.State == stateStopped || a.Replaced) {
			ended++
		}
	}
	kept := o.Attempts[:0]
	for _, a := range o.Attempts {
		if ended > keepEnded && a.ended() && (a.State == stateStopped || a.Replaced) {
			ended--
			continue
		}
		kept = append(kept, a)
	}
	o.Attempts = kept
}

func attemptNumber(id string) int {
	n, _ := strconv.Atoi(id[strings.LastIndexByte(id, '/')+1:])
	return n
}

// place assigns pending attempts without an agent: the eligible agent with
// the fewest attempts of the job, then the most free CPU.
func (o *orchState) place(eligible func(id string) bool) {
	for _, a := range o.Attempts {
		if a.State != statePending || a.Agent != "" {
			continue
		}
		best, bestCount, bestFree := "", 0, 0.0
		for _, id := range o.sortedAgents() {
			rec := o.Agents[id]
			if rec.Lost || !eligible(id) {
				continue
			}
			used, count := 0.0, 0
			for _, b := range o.Attempts {
				if b.Agent == id && b.Incarnation == rec.Incarnation && b.holdsCPU() {
					used += attemptCPU
					count++
				}
			}
			free := rec.CPU - used
			if free < attemptCPU {
				continue
			}
			if best == "" || count < bestCount || (count == bestCount && free > bestFree) {
				best, bestCount, bestFree = id, count, free
			}
		}
		if best != "" {
			a.Agent, a.Incarnation = best, o.Agents[best].Incarnation
		}
	}
}

// toStop lists the attempts of one incarnation whose end is still awaited.
func (o *orchState) toStop(agentID string, inc uint64) []string {
	var out []string
	for _, a := range o.Attempts {
		if a.Agent == agentID && a.Incarnation == inc && (a.State == stateStopping || (a.State == stateFailed && !a.Released)) {
			out = append(out, a.ID)
		}
	}
	return out
}

// assigned lists what one incarnation must run.
func (o *orchState) assigned(agentID string, inc uint64) []agent.Assignment {
	var out []agent.Assignment
	for _, a := range o.Attempts {
		if a.Agent == agentID && a.Incarnation == inc && a.active() {
			out = append(out, agent.Assignment{InstanceID: a.ID, IntervalMs: intervalMs, CPU: attemptCPU})
		}
	}
	return out
}

// applyScale changes the target when a client operation carries one.
func applyScale(a *appState, op string, initialDesired int) {
	i := strings.Index(op, scaleMarker)
	if i < 0 {
		return
	}
	n, err := strconv.Atoi(op[i+len(scaleMarker):])
	if err != nil {
		return
	}
	o := cloneOrch(a.Orch, initialDesired)
	o.Desired = n
	a.Orch = o
}

// Agent requests and responses travel through the simulated network.
type agentReqKind int

const (
	agentRegister agentReqKind = iota
	agentHeartbeat
)

type agentRequest struct {
	Node  int
	Nonce uint64
	Kind  agentReqKind
	Reg   agent.RegisterRequest
	HB    agent.HeartbeatRequest
}

type agentStatus int

const (
	agOK agentStatus = iota
	agNotLeader
	agUnavailable
	agReregister
)

type agentResponse struct {
	Nonce       uint64
	Status      agentStatus
	Hint        replication.ReplicaID
	Term        uint64
	Incarnation uint64 // for agReregister: the retired incarnation
	Reg         agent.RegisterResponse
	HB          agent.HeartbeatResponse
}

type agentPending struct {
	req      agentRequest
	barrier  replication.Barrier
	deadline time.Duration
	received time.Duration
	inc      uint64 // for a registration: the incarnation to answer with
}

// control is the agent-facing side of a replica: what its HTTP handlers for
// agents and its reconciliation loop will do. Everything in it is memory and
// is lost when the replica restarts.
type control struct {
	sv *server

	term      uint64        // term these fields belong to
	electedAt time.Duration // when this replica saw itself leader of term
	lastSeen  map[string]time.Duration
	reports   map[string]agent.HeartbeatRequest
	reported  map[string]time.Duration // when the report in reports arrived
	nextCycle time.Duration
	waiting   []*agentPending
}

func newControl(sv *server) *control {
	return &control{sv: sv, lastSeen: map[string]time.Duration{}, reports: map[string]agent.HeartbeatRequest{}, reported: map[string]time.Duration{}}
}

// sync starts the memory of a new term. The election instant it records is
// never earlier than the real one, so waits counted from it are never short.
func (c *control) sync() {
	r := c.sv.r
	if r.Role() != replication.Leader || r.Term() == c.term {
		return
	}
	c.term = r.Term()
	c.electedAt = c.sv.s.now
	if c.sv.s.opt.MutantNoElectionWait {
		c.electedAt = -time.Hour
	}
	c.lastSeen = map[string]time.Duration{}
	c.reports = map[string]agent.HeartbeatRequest{}
	c.reported = map[string]time.Duration{}
	c.nextCycle = c.sv.s.now
}

func (c *control) respond(req agentRequest, resp agentResponse) {
	resp.Nonce = req.Nonce
	c.sv.s.sendToAgent(req.Node, c.sv.r.ID(), resp)
}

func (c *control) handle(req agentRequest) {
	s, r := c.sv.s, c.sv.r
	c.sync()
	id := req.Reg.AgentID
	if req.Kind == agentHeartbeat {
		id = req.HB.AgentID
	}
	// Any message proves the agent was alive when it was sent, so it pushes
	// back the moment the agent may be given up; that never shortens a wait.
	c.lastSeen[id] = s.now
	if r.Role() != replication.Leader {
		c.respond(req, agentResponse{Status: agNotLeader, Hint: r.LeaderHint()})
		return
	}
	if !r.Ready() {
		c.respond(req, agentResponse{Status: agUnavailable})
		return
	}
	switch req.Kind {
	case agentHeartbeat:
		hb := req.HB
		if prev, ok := c.reports[id]; !ok || hb.Incarnation > prev.Incarnation ||
			(hb.Incarnation == prev.Incarnation && hb.Seq > prev.Seq) {
			c.reports[id] = hb
			c.reported[id] = s.now
		}
		b, err := r.ConfirmLeadership()
		if err != nil {
			c.respond(req, agentResponse{Status: agUnavailable})
			return
		}
		c.wait(req, b, 0)
	case agentRegister:
		reg := req.Reg
		var inc uint64
		version, out, err := r.Propose(s.now, func(data []byte) ([]byte, bool) {
			a := s.check.decode(data)
			rec := (*agentRecord)(nil)
			if a.Orch != nil {
				rec = a.Orch.Agents[reg.AgentID]
			}
			if rec != nil && !rec.Lost && rec.BootID == reg.BootID {
				inc = rec.Incarnation
				return nil, false // the same registration again
			}
			next := cloneApp(a)
			o := cloneOrch(a.Orch, s.opt.InitialDesired)
			if rec != nil && !rec.Lost {
				// A new boot proves the previous agent process died, and its
				// processes with it: they were in its container.
				o.release(reg.AgentID, rec.Incarnation)
			}
			o.NextIncarnation++
			inc = o.NextIncarnation
			o.Agents[reg.AgentID] = &agentRecord{CPU: reg.CPU, BootID: reg.BootID, Incarnation: inc}
			next.Orch = o
			return encodeApp(next), true
		})
		if err != nil {
			c.respond(req, agentResponse{Status: agUnavailable})
			return
		}
		s.sendAll(r.ID(), out)
		b, err := r.WaitAccepted(version)
		if err != nil {
			c.respond(req, agentResponse{Status: agUnavailable})
			return
		}
		c.wait(req, b, inc)
	}
}

func (c *control) wait(req agentRequest, b replication.Barrier, inc uint64) {
	s := c.sv.s
	c.waiting = append(c.waiting, &agentPending{req: req, barrier: b, deadline: s.now + s.opt.ServerTimeout, received: s.now, inc: inc})
}

func (c *control) tick() {
	s, r := c.sv.s, c.sv.r
	c.sync()
	kept := c.waiting[:0]
	for _, p := range c.waiting {
		done, err := r.Check(p.barrier)
		switch {
		case err != nil || (!done && s.now > p.deadline):
			c.respond(p.req, agentResponse{Status: agUnavailable})
		case done:
			c.answer(p)
		default:
			kept = append(kept, p)
		}
	}
	c.waiting = kept

	if r.Role() == replication.Leader && r.Ready() && s.now >= c.nextCycle {
		c.nextCycle = s.now + s.opt.ReconcileInterval
		c.cycle()
	}
}

func (c *control) answer(p *agentPending) {
	s := c.sv.s
	snap := s.check.decode(p.barrier.Snapshot.Data).Orch
	switch p.req.Kind {
	case agentRegister:
		c.respond(p.req, agentResponse{Status: agOK, Reg: agent.RegisterResponse{
			Term: p.barrier.Term, BootID: p.req.Reg.BootID, Incarnation: p.inc,
		}})
	case agentHeartbeat:
		hb := p.req.HB
		var rec *agentRecord
		if snap != nil {
			rec = snap.Agents[hb.AgentID]
		}
		if rec == nil || rec.Lost || rec.Incarnation != hb.Incarnation {
			c.respond(p.req, agentResponse{Status: agReregister, Term: p.barrier.Term, Incarnation: hb.Incarnation})
			return
		}
		// A renewal uses the same confirmation as a read (invariant 4).
		s.check.onReadConfirmed(p.barrier.Term, p.received)
		s.stats.Renewals++
		c.respond(p.req, agentResponse{Status: agOK, HB: agent.HeartbeatResponse{
			Term:        p.barrier.Term,
			Incarnation: hb.Incarnation,
			RenewedSeq:  hb.Seq,
			Assigned:    snap.assigned(hb.AgentID, hb.Incarnation),
			Stop:        snap.toStop(hb.AgentID, hb.Incarnation),
		}})
	}
}

// cycle is one reconciliation: every change goes in a single write. It does
// not wait for the write: agents only ever see accepted states.
func (c *control) cycle() {
	s, r := c.sv.s, c.sv.r
	now := s.now
	giveUp := s.opt.AgentConfig.Lease + s.opt.LeaseSlack
	var decided *orchState
	_, out, err := r.Propose(now, func(data []byte) ([]byte, bool) {
		a := s.check.decode(data)
		o := cloneOrch(a.Orch, s.opt.InitialDesired)
		decided = o
		for _, id := range o.sortedAgents() {
			if rep, ok := c.reports[id]; ok {
				o.observe(rep, s.opt.MaxMissed, s.opt.MutantReleaseAbandoned)
			}
			if now-max(c.electedAt, c.reported[id]) > s.opt.AgentSilence {
				o.silence(id) // after observe: that report is no longer news
			}
		}
		for _, id := range o.sortedAgents() {
			rec := o.Agents[id]
			if rec.Lost {
				continue
			}
			last := c.electedAt
			if t, ok := c.lastSeen[id]; ok && t > last {
				last = t
			}
			if now-last > giveUp {
				rec.Lost = true
				o.release(id, rec.Incarnation)
				s.stats.AgentsLost++
			}
		}
		o.reconcile()
		o.place(func(id string) bool {
			// The election instant does not count: a new leader only places
			// on agents that have reported to it.
			t, ok := c.reported[id]
			return ok && now-t <= s.opt.AgentSilence
		})
		next := cloneApp(a)
		next.Orch = o
		newData := encodeApp(next)
		if bytes.Equal(newData, data) {
			return nil, false
		}
		return newData, true
	})
	if err != nil {
		return
	}
	s.check.onCycle(decided, c.electedAt)
	s.sendAll(r.ID(), out)
}
