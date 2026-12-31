package sim

import (
	"fmt"
	"slices"
	"time"

	"orchestrator/agent"
	"orchestrator/replication"
)

// agentNode is one agent container: the agent state machine, the workload
// processes it started, and its own monotonic clock, which may run slightly
// faster or slower than the replicas' clocks.
type agentNode struct {
	idx int
	id  string
	a   *agent.Agent // nil while the container is down

	offset time.Duration
	rate   float64

	downSince  time.Duration // when the container last crashed
	paused     bool
	deferred   []func() // deliveries held while paused, in arrival order
	isolatedTo time.Duration
	side       int

	procs   map[string]*proc
	pending map[uint64]bool // requests sent and not answered
	nonce   uint64
	nextPID int
}

// local is the node's CLOCK_MONOTONIC at simulated time now.
func (n *agentNode) local(now time.Duration) time.Duration {
	return n.offset + time.Duration(float64(now)*n.rate)
}

// proc is a simulated workload process. It counts every interval while it
// is neither hung nor paused, and checks its deadline before every count,
// with its node's clock, like the real one.
type proc struct {
	id       string
	node     *agentNode
	pid      int
	interval time.Duration
	until    time.Duration // node-local deadline
	progress uint64
	hungTill time.Duration // global time; hung while now < hungTill
	stuck    bool          // hung from the start; only a kill ends it
	dead     bool
}

func (s *Sim) newAgents() {
	for i := 1; i <= s.opt.Agents; i++ {
		n := &agentNode{
			idx:    i,
			id:     fmt.Sprintf("agent-%d", i),
			offset: time.Duration(s.rng.Int64N(int64(1000 * time.Second))),
			rate:   1 + (2*s.rng.Float64()-1)*s.opt.ClockDrift,
		}
		s.agents = append(s.agents, n)
		s.bootAgent(n)
	}
}

func (s *Sim) bootAgent(n *agentNode) {
	cfg := s.opt.AgentConfig
	cfg.ID, cfg.CPU, cfg.Labels, cfg.Replicas = n.id, s.opt.AgentCPU, nil, replicaCount
	a, err := agent.New(cfg, s.rng.Uint64()|1, n.local(s.now))
	if err != nil {
		s.fail(fmt.Errorf("%s start: %w", n.id, err))
		return
	}
	n.a = a
	n.paused = false
	n.deferred = nil
	n.procs = map[string]*proc{}
	n.pending = map[uint64]bool{}
}

func (s *Sim) agentCut(n *agentNode, r replication.ReplicaID) bool {
	return s.now < n.isolatedTo || (s.parted && n.side != s.side[r])
}

// deliver runs fn on the agent now, or when it resumes if it is paused.
func (s *Sim) deliver(n *agentNode, fn func(now time.Duration) []agent.Action) {
	if n.a == nil {
		return
	}
	if n.paused {
		n.deferred = append(n.deferred, func() { s.deliver(n, fn) })
		return
	}
	s.agentActions(n, fn(n.local(s.now)))
}

func (s *Sim) tickAgents() {
	for _, n := range s.agents {
		if n.a != nil && !n.paused {
			s.agentActions(n, n.a.Tick(n.local(s.now)))
		}
	}
}

func (s *Sim) agentActions(n *agentNode, acts []agent.Action) {
	for _, act := range acts {
		switch x := act.(type) {
		case agent.SendRegister:
			s.sendAgentRequest(n, x.To, agentRequest{Kind: agentRegister, Reg: x.Req})
		case agent.SendHeartbeat:
			s.sendAgentRequest(n, x.To, agentRequest{Kind: agentHeartbeat, HB: x.Req})
		case agent.StartProcess:
			s.startProc(n, x)
		case agent.KillProcess:
			if p := n.procs[x.InstanceID]; p != nil && !p.dead {
				at := s.now + s.uniform(time.Millisecond, 30*time.Millisecond)
				if s.opt.SlowKills && s.now < p.hungTill {
					at = p.hungTill + s.uniform(time.Millisecond, s.opt.AgentFaultMax)
				}
				s.push(&event{at: at, kind: evProcKilled, node: n.idx, inst: x.InstanceID})
			}
		case agent.SetLease:
			if p := n.procs[x.InstanceID]; p != nil && x.Until > p.until {
				p.until = x.Until
			}
		case agent.Probe:
			p := n.procs[x.InstanceID]
			if p == nil || p.dead {
				continue
			}
			// A hung process reads the probe from its pipe when it wakes.
			at := max(s.now, p.hungTill) + s.uniform(time.Millisecond, 5*time.Millisecond)
			s.push(&event{at: at, kind: evProbeAnswer, node: n.idx, inst: x.InstanceID, probe: x.ProbeID})
		}
	}
}

func (s *Sim) startProc(n *agentNode, x agent.StartProcess) {
	if old := n.procs[x.InstanceID]; old != nil && !old.dead {
		s.fail(fmt.Errorf("%s asked to start %s twice", n.id, x.InstanceID))
		return
	}
	n.nextPID++
	p := &proc{id: x.InstanceID, node: n, pid: n.nextPID, interval: time.Duration(x.IntervalMs) * time.Millisecond, until: x.LeaseUntil}
	n.procs[x.InstanceID] = p
	if s.opt.StuckStartRate > 0 && !s.inQuiet() && s.rng.Float64() < s.opt.StuckStartRate {
		p.stuck = true
		p.hungTill = s.opt.Duration + time.Hour
		s.stats.StuckStarts++
	}
	s.stats.ProcsStarted++
	s.check.onProcStart(p)
	n.a.OnProcessStarted(x.InstanceID, p.pid)
	s.push(&event{at: s.now + p.interval, kind: evProcStep, node: n.idx, inst: x.InstanceID})
}

func (s *Sim) endProc(p *proc) {
	if p.dead {
		return
	}
	p.dead = true
	s.check.onProcEnd(p)
}

func (s *Sim) procStep(n *agentNode, id string) {
	p := n.procs[id]
	if p == nil || p.dead {
		return
	}
	defer s.push(&event{at: s.now + p.interval, kind: evProcStep, node: n.idx, inst: id})
	if n.paused || s.now < p.hungTill {
		return
	}
	if n.local(s.now) >= p.until {
		s.endProc(p) // its own deadline: it stops without counting
		s.stats.SelfStops++
		s.deliver(n, func(now time.Duration) []agent.Action { return n.a.OnProcessExit(now, id) })
		return
	}
	if !s.inQuiet() && s.rng.Float64() < s.opt.ProcCrashRate*p.interval.Seconds() {
		s.endProc(p)
		s.deliver(n, func(now time.Duration) []agent.Action { return n.a.OnProcessExit(now, id) })
		return
	}
	p.progress++
	s.check.onProgress(p)
}

func (s *Sim) sendAgentRequest(n *agentNode, to int, req agentRequest) {
	n.nonce++
	req.Node, req.Nonce = n.idx, n.nonce
	n.pending[req.Nonce] = true
	timeout := time.Duration(float64(s.opt.AgentConfig.RequestTimeout) / n.rate)
	s.push(&event{at: s.now + timeout, kind: evAgentTimeout, node: n.idx, nonce: req.Nonce})
	rid := replication.ReplicaID(to)
	s.stats.Messages++
	if s.agentCut(n, rid) || s.rng.Float64() < s.dropRate() {
		s.stats.Dropped++
		return
	}
	s.push(&event{at: s.now + s.delay(), kind: evAgentReq, to: rid, areq: req})
	if s.rng.Float64() < s.dupRate() {
		s.stats.Duplicated++
		s.push(&event{at: s.now + s.delay(), kind: evAgentReq, to: rid, areq: req})
	}
}

func (s *Sim) sendToAgent(node int, from replication.ReplicaID, resp agentResponse) {
	n := s.agents[node-1]
	s.stats.Messages++
	if s.agentCut(n, from) || s.rng.Float64() < s.dropRate() {
		s.stats.Dropped++
		return
	}
	s.push(&event{at: s.now + s.delay(), kind: evAgentResp, node: node, from: from, aresp: resp})
	if s.rng.Float64() < s.dupRate() {
		s.stats.Duplicated++
		s.push(&event{at: s.now + s.delay(), kind: evAgentResp, node: node, from: from, aresp: resp})
	}
}

func (s *Sim) handleAgentEvent(e *event) {
	switch e.kind {
	case evAgentReq:
		n := s.agents[e.areq.Node-1]
		if s.replicas[e.to] == nil || s.agentCut(n, e.to) {
			s.stats.Dropped++
			return
		}
		s.servers[e.to].ctl.handle(e.areq)
		return
	case evAgentRestart:
		n := s.agents[e.node-1]
		if n.a == nil {
			s.bootAgent(n)
		}
		return
	case evAgentResume:
		n := s.agents[e.node-1]
		if n.a != nil && n.paused {
			n.paused = false
			held := n.deferred
			n.deferred = nil
			for _, fn := range held {
				fn()
			}
		}
		return
	}
	n := s.agents[e.node-1]
	if n.a == nil {
		return
	}
	switch e.kind {
	case evAgentResp:
		if s.agentCut(n, e.from) {
			s.stats.Dropped++
			return
		}
		resp := e.aresp
		s.deliver(n, func(now time.Duration) []agent.Action {
			if !n.pending[resp.Nonce] {
				return nil // timed out, or a duplicate
			}
			delete(n.pending, resp.Nonce)
			switch resp.Status {
			case agNotLeader:
				n.a.OnNotLeader(now, int(resp.Hint))
			case agUnavailable:
				n.a.OnUnavailable(now)
			case agReregister:
				return n.a.OnReregister(now, resp.Term, resp.Incarnation)
			case agOK:
				if resp.Reg.Incarnation != 0 {
					return n.a.OnRegisterResponse(now, resp.Reg)
				}
				return n.a.OnHeartbeatResponse(now, resp.HB)
			}
			return nil
		})
	case evAgentTimeout:
		nonce := e.nonce
		s.deliver(n, func(now time.Duration) []agent.Action {
			if n.pending[nonce] {
				delete(n.pending, nonce)
				n.a.OnUnavailable(now)
			}
			return nil
		})
	case evProcStep:
		s.procStep(n, e.inst)
	case evProcKilled:
		p := n.procs[e.inst]
		if p == nil || p.dead {
			return
		}
		s.endProc(p)
		id := e.inst
		s.deliver(n, func(now time.Duration) []agent.Action { return n.a.OnProcessExit(now, id) })
	case evProbeAnswer:
		p := n.procs[e.inst]
		if p == nil || p.dead {
			return
		}
		id, probe := e.inst, e.probe
		pid, progress := p.pid, p.progress
		s.deliver(n, func(now time.Duration) []agent.Action {
			n.a.OnProbeAnswer(now, id, probe, pid, progress)
			return nil
		})
	}
}

func (s *Sim) injectAgentFaults() {
	dt := s.opt.Step.Seconds()
	for _, n := range s.agents {
		if n.a == nil {
			continue
		}
		switch {
		case s.rng.Float64() < s.opt.AgentCrashRate*dt:
			s.crashAgent(n)
			continue
		case !n.paused && s.rng.Float64() < s.opt.AgentPauseRate*dt:
			n.paused = true
			s.stats.AgentPauses++
			s.push(&event{at: s.now + s.uniform(s.opt.AgentFaultMin, s.opt.AgentFaultMax), kind: evAgentResume, node: n.idx})
		case s.now >= n.isolatedTo && s.rng.Float64() < s.opt.AgentIsolateRate*dt:
			n.isolatedTo = s.now + s.uniform(s.opt.AgentFaultMin, s.opt.AgentFaultMax)
			s.stats.AgentIsolations++
		}
		for _, id := range sortedProcs(n) {
			p := n.procs[id]
			if !p.dead && s.now >= p.hungTill && s.rng.Float64() < s.opt.HangRate*dt {
				p.hungTill = s.now + s.uniform(s.opt.AgentFaultMin, s.opt.AgentFaultMax)
				s.stats.Hangs++
			}
		}
	}
}

// crashAgent takes the whole container down: the agent and every process it
// started, which were in its PID namespace.
func (s *Sim) crashAgent(n *agentNode) {
	for _, id := range sortedProcs(n) {
		s.endProc(n.procs[id])
	}
	n.a = nil
	n.downSince = s.now
	n.paused = false
	n.deferred = nil
	s.stats.AgentCrashes++
	s.push(&event{at: s.now + s.uniform(s.opt.AgentFaultMin, s.opt.AgentFaultMax), kind: evAgentRestart, node: n.idx})
}

func sortedProcs(n *agentNode) []string {
	ids := make([]string, 0, len(n.procs))
	for id := range n.procs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// quietAgents repairs every agent fault for the final period.
func (s *Sim) quietAgents() {
	for _, n := range s.agents {
		n.isolatedTo = 0
		n.side = 0
		if n.a == nil {
			s.push(&event{at: s.now, kind: evAgentRestart, node: n.idx})
			continue
		}
		if n.paused {
			s.push(&event{at: s.now, kind: evAgentResume, node: n.idx})
		}
		for _, p := range n.procs {
			if !p.stuck {
				p.hungTill = 0
			}
		}
	}
}
