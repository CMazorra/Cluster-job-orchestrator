package agent

import (
	"errors"
	"slices"
	"time"
)

// ErrBadConfig is returned by New for an unusable configuration.
var ErrBadConfig = errors.New("invalid agent configuration")

type child struct {
	intervalMs int64
	pid        int
	progress   uint64
	answered   bool // answered at least one probe
	missed     int

	probeID       uint64 // outstanding probe, 0 if none
	probeDeadline time.Duration
	nextProbe     time.Duration

	killReason ExitReason // set once a kill was requested
	exited     bool
	exitReason ExitReason
}

func (c *child) alive() bool { return !c.exited }

func (c *child) report(id string) InstanceReport {
	r := InstanceReport{InstanceID: id, Missed: c.missed, PID: c.pid, Progress: c.progress}
	switch {
	case c.exited:
		r.Status, r.ExitReason = Exited, c.exitReason
	case !c.answered:
		r.Status = Starting
	case c.missed > 0:
		r.Status = Unanswered
	default:
		r.Status = Running
	}
	return r
}

// Agent is the state of one agent process. Nothing of it is saved: if the
// agent dies, its container dies with every process it started, and the
// node comes back as a new incarnation.
type Agent struct {
	cfg    Config
	bootID uint64

	target      int    // replica the next request goes to
	incarnation uint64 // 0 until registered
	nextSend    time.Duration

	seq    uint64
	sentAt map[uint64]time.Duration // heartbeats in flight

	maxTerm     uint64
	appliedTerm uint64 // (appliedTerm, appliedSeq): newest list applied
	appliedSeq  uint64

	leaseUntil time.Duration // 0: no lease

	children map[string]*child
	seen     map[string]bool // every attempt started in this incarnation
	probeSeq uint64
}

// New returns an agent that starts by registering. bootID must be different
// on every start of the agent process.
func New(cfg Config, bootID uint64, now time.Duration) (*Agent, error) {
	if cfg.ID == "" || cfg.Replicas < 1 || cfg.Lease <= cfg.LeaseMargin || cfg.HeartbeatInterval <= 0 ||
		cfg.MaxInFlight < 1 || cfg.ProbeInterval <= 0 || cfg.ProbeTimeout <= 0 || cfg.RequestTimeout <= 0 || cfg.MaxMissed < 1 {
		return nil, ErrBadConfig
	}
	return &Agent{
		cfg:      cfg,
		bootID:   bootID,
		target:   1,
		nextSend: now,
		sentAt:   map[uint64]time.Duration{},
		children: map[string]*child{},
		seen:     map[string]bool{},
	}, nil
}

func (a *Agent) Incarnation() uint64       { return a.incarnation }
func (a *Agent) LeaseUntil() time.Duration { return a.leaseUntil }
func (a *Agent) MaxTerm() uint64           { return a.maxTerm }

// Running lists the instances whose process has not exited, sorted.
func (a *Agent) Running() []string {
	var ids []string
	for _, id := range a.sortedChildren() {
		if a.children[id].alive() {
			ids = append(ids, id)
		}
	}
	return ids
}

func (a *Agent) sortedChildren() []string {
	ids := make([]string, 0, len(a.children))
	for id := range a.children {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// leaseValid reports whether a process started now would not be killed at
// once by the lease check.
func (a *Agent) leaseValid(now time.Duration) bool {
	return a.leaseUntil > 0 && now < a.leaseUntil-a.cfg.LeaseMargin
}

// Tick advances timers: registration and heartbeats, the lease, probes.
func (a *Agent) Tick(now time.Duration) []Action {
	var out []Action
	for seq, at := range a.sentAt {
		if now-at > a.cfg.RequestTimeout {
			delete(a.sentAt, seq)
		}
	}
	out = append(out, a.checkLease(now)...)
	out = append(out, a.probes(now)...)
	if now >= a.nextSend {
		if a.incarnation == 0 {
			out = append(out, SendRegister{To: a.target, Req: a.registerRequest()})
			a.nextSend = now + a.cfg.HeartbeatInterval
		} else if len(a.sentAt) < a.cfg.MaxInFlight {
			out = append(out, a.heartbeat(now))
			a.nextSend = now + a.cfg.HeartbeatInterval
		}
	}
	return out
}

func (a *Agent) registerRequest() RegisterRequest {
	return RegisterRequest{
		AgentID: a.cfg.ID,
		BootID:  a.bootID,
		CPU:     a.cfg.CPU,
		Labels:  slices.Clone(a.cfg.Labels),
		LeaseMs: a.cfg.Lease.Milliseconds(),
	}
}

func (a *Agent) heartbeat(now time.Duration) Action {
	a.seq++
	a.sentAt[a.seq] = now
	req := HeartbeatRequest{AgentID: a.cfg.ID, Incarnation: a.incarnation, Seq: a.seq}
	for _, id := range a.sortedChildren() {
		req.Instances = append(req.Instances, a.children[id].report(id))
	}
	return SendHeartbeat{To: a.target, Req: req}
}

// checkLease kills every process once the lease is about to run out, so
// that they are dead before it does.
func (a *Agent) checkLease(now time.Duration) []Action {
	if a.leaseUntil != 0 && now < a.leaseUntil-a.cfg.LeaseMargin {
		return nil
	}
	return a.killAll(ExitLease)
}

func (a *Agent) killAll(reason ExitReason) []Action {
	var out []Action
	for _, id := range a.sortedChildren() {
		if c := a.children[id]; c.alive() && c.killReason == "" {
			c.killReason = reason
			out = append(out, KillProcess{InstanceID: id})
		}
	}
	return out
}

func (a *Agent) probes(now time.Duration) []Action {
	var out []Action
	for _, id := range a.sortedChildren() {
		c := a.children[id]
		if !c.alive() {
			continue
		}
		if c.probeID != 0 && now >= c.probeDeadline {
			c.probeID = 0
			c.missed++
			c.nextProbe = now
			if !c.answered && c.missed >= a.cfg.MaxMissed && c.killReason == "" {
				// It hung before its first answer. The leader cannot tell it
				// from one that is still starting, so it is ended here and
				// reported as dead once its exit is confirmed.
				c.killReason = ExitNoAnswer
				out = append(out, KillProcess{InstanceID: id})
				continue
			}
		}
		if c.probeID == 0 && now >= c.nextProbe {
			a.probeSeq++
			c.probeID = a.probeSeq
			c.probeDeadline = now + a.cfg.ProbeTimeout
			c.nextProbe = now + a.cfg.ProbeInterval
			out = append(out, Probe{InstanceID: id, ProbeID: c.probeID})
		}
	}
	return out
}

// OnRegisterResponse handles the answer to a registration.
func (a *Agent) OnRegisterResponse(now time.Duration, resp RegisterResponse) []Action {
	if a.incarnation != 0 || resp.BootID != a.bootID || resp.Incarnation == 0 || resp.Term < a.maxTerm {
		return nil
	}
	a.observeTerm(resp.Term)
	a.incarnation = resp.Incarnation
	a.nextSend = now
	return nil
}

func (a *Agent) observeTerm(t uint64) {
	if t > a.maxTerm {
		a.maxTerm = t
	}
}

// OnHeartbeatResponse handles a successful answer to a heartbeat: renew the
// lease from the moment that heartbeat was sent, then apply the list if it
// is newer than the last one applied.
func (a *Agent) OnHeartbeatResponse(now time.Duration, resp HeartbeatResponse) []Action {
	if resp.Term < a.maxTerm || resp.Incarnation != a.incarnation || a.incarnation == 0 {
		return nil // fencing: a replaced leader, or another incarnation
	}
	a.observeTerm(resp.Term)
	sent, ok := a.sentAt[resp.RenewedSeq]
	if !ok {
		return nil // timed out: the request is given up
	}
	delete(a.sentAt, resp.RenewedSeq)

	var out []Action
	if until := sent + a.cfg.Lease; until > a.leaseUntil {
		a.leaseUntil = until
		for _, id := range a.sortedChildren() {
			// A process already ordered to die keeps the deadline it had: it
			// is the safety net for a kill that takes long to take effect,
			// and it may belong to a retired incarnation whose attempt the
			// leader has already released.
			if c := a.children[id]; c.alive() && c.killReason == "" {
				out = append(out, SetLease{InstanceID: id, Until: until})
			}
		}
	}
	out = append(out, a.checkLease(now)...)

	if resp.Term < a.appliedTerm || (resp.Term == a.appliedTerm && resp.RenewedSeq <= a.appliedSeq) {
		return out // an older list arriving after a newer one
	}
	a.appliedTerm, a.appliedSeq = resp.Term, resp.RenewedSeq
	return append(out, a.apply(now, resp.Assigned, resp.Stop)...)
}

func (a *Agent) apply(now time.Duration, assigned []Assignment, stop []string) []Action {
	var out []Action
	waited := map[string]bool{}
	for _, id := range stop {
		waited[id] = true
		if !a.seen[id] {
			// Never started here: it never will be, and it is over.
			a.seen[id] = true
			a.children[id] = &child{exited: true, exitReason: ExitOrdered}
		}
	}
	want := map[string]bool{}
	for _, as := range assigned {
		want[as.InstanceID] = true
		if a.seen[as.InstanceID] || !a.leaseValid(now) {
			continue // each attempt runs at most once per incarnation
		}
		a.seen[as.InstanceID] = true
		a.children[as.InstanceID] = &child{intervalMs: as.IntervalMs, nextProbe: now + a.cfg.ProbeInterval}
		out = append(out, StartProcess{InstanceID: as.InstanceID, IntervalMs: as.IntervalMs, LeaseUntil: a.leaseUntil})
	}
	for _, id := range a.sortedChildren() {
		if want[id] {
			continue
		}
		c := a.children[id]
		switch {
		case !c.alive():
			if !waited[id] {
				delete(a.children, id) // the leader already knows it ended
			}
		case c.killReason == "":
			c.killReason = ExitOrdered
			out = append(out, KillProcess{InstanceID: id})
		}
	}
	return out
}

// OnNotLeader handles an answer from a replica that is not the leader; hint
// is the leader it knows, or 0.
func (a *Agent) OnNotLeader(now time.Duration, hint int) {
	if hint >= 1 && hint <= a.cfg.Replicas {
		a.target = hint
	} else {
		a.nextTarget()
	}
}

// OnUnavailable handles a 503 or a request that got no answer in time.
func (a *Agent) OnUnavailable(now time.Duration) { a.nextTarget() }

func (a *Agent) nextTarget() { a.target = a.target%a.cfg.Replicas + 1 }

// OnReregister handles a 410: the leader retired incarnation. If that is the
// current one, every process is killed and the agent registers again.
// Processes already started keep their slot in children until their end is
// confirmed, but none of them belongs to the new incarnation. A late 410 for
// an earlier incarnation, sent to one of the heartbeats still in flight when
// that incarnation was retired, is ignored: acting on it would kill the
// processes of the new incarnation and forget which attempts it started.
func (a *Agent) OnReregister(now time.Duration, term, incarnation uint64) []Action {
	if term < a.maxTerm || a.incarnation == 0 || incarnation != a.incarnation {
		return nil
	}
	a.observeTerm(term)
	out := a.killAll(ExitOrdered)
	a.incarnation = 0
	a.leaseUntil = 0
	a.sentAt = map[uint64]time.Duration{}
	a.appliedTerm, a.appliedSeq = 0, 0
	a.seen = map[string]bool{}
	for _, id := range a.sortedChildren() {
		if !a.children[id].alive() {
			delete(a.children, id)
		}
	}
	a.nextSend = now
	return out
}

// OnProcessStarted records the PID of a started process.
func (a *Agent) OnProcessStarted(id string, pid int) {
	if c := a.children[id]; c != nil {
		c.pid = pid
	}
}

// OnProcessExit records the confirmed end of a process and sends a heartbeat
// at once.
func (a *Agent) OnProcessExit(now time.Duration, id string) []Action {
	c := a.children[id]
	if c == nil || c.exited {
		return nil
	}
	c.exited = true
	c.probeID = 0
	c.exitReason = c.killReason
	if c.exitReason == "" {
		c.exitReason = ExitDied
	}
	if a.incarnation == 0 {
		delete(a.children, id) // from a retired incarnation: nobody to tell
		return nil
	}
	a.nextSend = now
	return nil
}

// OnProbeAnswer records the answer to a probe. A late answer, after its
// probe timed out, is ignored.
func (a *Agent) OnProbeAnswer(now time.Duration, id string, probeID uint64, pid int, progress uint64) {
	c := a.children[id]
	if c == nil || !c.alive() || c.probeID != probeID {
		return
	}
	c.probeID = 0
	c.answered = true
	c.missed = 0
	c.pid = pid
	c.progress = progress
}

// Shutdown kills every process, for SIGTERM.
func (a *Agent) Shutdown(now time.Duration) []Action { return a.killAll(ExitShutdown) }
