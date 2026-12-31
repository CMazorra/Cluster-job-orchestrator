package sim

import (
	"slices"
	"time"
)

// procTruth is what really happened to the process of one attempt, which no
// replica or agent can see.
type procTruth struct {
	starts        int
	firstProgress time.Duration // -1 until it counts once
	lastProgress  time.Duration
	releasedAt    time.Duration // -1 until a committed state releases it
}

// Invariants with agents, checked on every count of every process:
//
//  10. one process per replica: an attempt and any attempt that replaces it,
//     directly or down a chain of replacements, never count in overlapping
//     intervals of time;
//  11. a process never counts after a committed state says it can no longer
//     be running (FAILED released or STOPPED);
//  12. each attempt is started at most once, on one agent, and an attempt ID
//     in a committed state never changes what it replaces;
//  13. progress: at the end of the quiet period, exactly the target number
//     of processes is counting, and the state calls them all RUNNING;
//  14. replicate first, act after: a process is only started for an attempt
//     that is already in a committed state;
//  15. no stale RUNNING: a leader that reconciles does not call an attempt
//     RUNNING once its agent has been down for longer than the silence limit
//     plus the slowest message;
//  16. no attempt is placed on an agent that has been down for longer than
//     the same limit.
type agentChecker struct {
	committed map[string]bool // every attempt seen in a committed state
	truth     map[string]*procTruth
	replaces  map[string]string   // attempt -> the attempt it replaces
	children  map[string][]string // attempt -> attempts that replace it
	placed    map[string]bool     // attempts a leader has already placed
}

func newAgentChecker() agentChecker {
	return agentChecker{committed: map[string]bool{}, truth: map[string]*procTruth{}, replaces: map[string]string{}, children: map[string][]string{}, placed: map[string]bool{}}
}

func (c *checker) truthOf(id string) *procTruth {
	t := c.ag.truth[id]
	if t == nil {
		t = &procTruth{firstProgress: -1, releasedAt: -1}
		c.ag.truth[id] = t
	}
	return t
}

func (c *checker) onProcStart(p *proc) {
	t := c.truthOf(p.id)
	t.starts++
	if t.starts > 1 {
		c.violate("invariant 12: %s started a second time, on %s", p.id, p.node.id)
	}
	if !c.ag.committed[p.id] {
		c.violate("invariant 14: %s started on %s at %v, but no committed state has it", p.id, p.node.id, c.s.now)
	}
}

func (c *checker) onProcEnd(p *proc) {}

func (c *checker) onProgress(p *proc) {
	now := c.s.now
	t := c.truthOf(p.id)
	if t.firstProgress < 0 {
		t.firstProgress = now
	}
	t.lastProgress = now
	if t.releasedAt >= 0 {
		c.violate("invariant 11: %s on %s counted at %v, after a committed state released it at %v", p.id, p.node.id, now, t.releasedAt)
	}
	for anc := c.ag.replaces[p.id]; anc != ""; anc = c.ag.replaces[anc] {
		if at := c.ag.truth[anc]; at != nil && at.firstProgress >= 0 && at.lastProgress >= t.firstProgress {
			c.violate("invariant 10: %s counted at %v while %s, which it replaces, counted at %v", p.id, t.firstProgress, anc, at.lastProgress)
		}
	}
	queue := slices.Clone(c.ag.children[p.id])
	for len(queue) > 0 {
		d := queue[0]
		queue = queue[1:]
		if dt := c.ag.truth[d]; dt != nil && dt.firstProgress >= 0 && dt.firstProgress <= now {
			c.violate("invariant 10: %s counted at %v after %s, which replaces it, started counting at %v", p.id, now, d, dt.firstProgress)
		}
		queue = append(queue, c.ag.children[d]...)
	}
}

// onOrchSaved learns attempts, replacement links and releases from committed
// states. An uncommitted state may use an attempt ID that a later leader,
// which never saw it, gives to another attempt; only committed IDs are
// unique. No process can run an attempt before it is committed (invariant
// 14), so links are always known before the processes count.
func (c *checker) onOrchSaved(o *orchState, committed bool) {
	if o == nil || !committed {
		return
	}
	for _, a := range o.Attempts {
		if prev, ok := c.ag.replaces[a.ID]; ok && prev != a.Replaces {
			c.violate("invariant 12: committed attempt %s replaced %q and now %q", a.ID, prev, a.Replaces)
		}
		if _, ok := c.ag.replaces[a.ID]; !ok {
			c.ag.replaces[a.ID] = a.Replaces
			if a.Replaces != "" {
				c.ag.children[a.Replaces] = append(c.ag.children[a.Replaces], a.ID)
			}
		}
		c.ag.committed[a.ID] = true
		if a.ended() {
			if t := c.truthOf(a.ID); t.releasedAt < 0 {
				t.releasedAt = c.s.now
			}
		}
	}
}

// onCycle checks the state a leader, elected at electedAt, has just decided.
func (c *checker) onCycle(o *orchState, electedAt time.Duration) {
	opt := c.s.opt
	limit := opt.ReconcileInterval + 2*time.Second + max(opt.MaxDelay, opt.LongDelayMax)
	for _, a := range o.Attempts {
		if a.Agent == "" || c.ag.placed[a.ID] {
			continue
		}
		c.ag.placed[a.ID] = true
		for _, n := range c.s.agents {
			if n.id == a.Agent && n.a == nil && c.s.now-n.downSince > limit {
				c.violate("invariant 16: %s placed at %v on %s, down since %v", a.ID, c.s.now, n.id, n.downSince)
			}
		}
	}
	for _, n := range c.s.agents {
		if n.a != nil || c.s.now-max(n.downSince, electedAt) <= limit {
			continue
		}
		for _, a := range o.Attempts {
			if a.Agent == n.id && a.State == stateRunning {
				c.violate("invariant 15: %s still RUNNING at %v on %s, down since %v", a.ID, c.s.now, n.id, n.downSince)
			}
		}
	}
}

// finishAgents checks progress at the end of the run against the newest
// committed state.
func (c *checker) finishAgents() {
	if c.s.opt.Agents == 0 {
		return
	}
	var best pair
	found := false
	for t, v := range c.committed {
		if !found || t > best.term {
			best, found = pair{t, v}, true
		}
	}
	if !found {
		c.violate("invariant 13: nothing was ever committed")
		return
	}
	o := c.decode(c.statesByKey[best]).Orch
	desired := c.s.opt.InitialDesired
	if o != nil {
		desired = o.Desired
	}
	window := 2 * time.Second
	counting := 0
	for _, t := range c.ag.truth {
		if t.firstProgress >= 0 && c.s.now-t.lastProgress < window {
			counting++
		}
	}
	if counting != desired {
		c.violate("invariant 13: %d processes counting at the end, target %d", counting, desired)
	}
	running := 0
	if o != nil {
		for _, a := range o.Attempts {
			if a.State == stateRunning {
				running++
			}
		}
	}
	if running != desired {
		c.violate("invariant 13: %d attempts RUNNING at the end, target %d", running, desired)
	}
}
