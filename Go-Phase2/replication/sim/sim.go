// Package sim runs five replicas against a simulated network and a manual
// clock. Messages can be lost, delayed, duplicated and reordered; replicas
// crash and restart with their disk; partitions come and go. Every run is
// fully determined by its seed. After every event a checker verifies the
// safety invariants of the replication.
package sim

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"time"

	"orchestrator/agent"
	"orchestrator/replication"
)

// Options control one run.
type Options struct {
	Seed     uint64
	Duration time.Duration // total simulated time, including Quiet
	// Quiet is the final period with every replica up, no partition and a
	// repaired network (normal delays only). Every client must complete an operation in
	// it, or the run fails for lack of progress.
	Quiet time.Duration
	Step  time.Duration // tick interval of replicas, servers and clients

	Clients int

	DropRate      float64       // probability a message is lost
	DupRate       float64       // probability a message is delivered twice
	MinDelay      time.Duration // normal delay range
	MaxDelay      time.Duration
	LongDelayRate float64       // probability of a long delay (stale copies)
	LongDelayMax  time.Duration // long delays are in (MaxDelay, LongDelayMax]

	CrashRate     float64 // crashes per replica per second
	MaxDown       int     // at most this many replicas down at once
	RestartMin    time.Duration
	RestartMax    time.Duration
	PartitionRate float64 // new partitions per second (one at a time)
	PartitionMin  time.Duration
	PartitionMax  time.Duration

	// ReinitDisks makes a restarted replica come back with a freshly
	// initialized disk, as if the operator ran the init command on a lost
	// volume. That breaks the disk assumption on purpose: it exists only to
	// show that the checker catches what it must catch.
	ReinitDisks bool

	ReplicaConfig func(id replication.ReplicaID, members []replication.ReplicaID) replication.Config
	ServerTimeout time.Duration // a server waits this long before answering "unavailable"
	ClientRetry   time.Duration // a client repeats an unanswered request after this

	// Agents is the number of agent nodes; 0 runs the replication alone.
	Agents            int
	AgentCPU          float64
	AgentConfig       agent.Config  // ID, CPU, labels and replicas are set per node
	LeaseSlack        time.Duration // delta: an agent is given up after L + delta
	MaxMissed         int           // K
	ReconcileInterval time.Duration
	InitialDesired    int
	MaxDesired        int     // clients set targets in [0, MaxDesired]
	ClockDrift        float64 // agent clocks run at 1 +- up to this rate

	AgentCrashRate   float64 // per agent per second; the container restarts later
	AgentPauseRate   float64 // per agent per second (docker pause)
	AgentIsolateRate float64 // per agent per second: cut from every replica
	AgentFaultMin    time.Duration
	AgentFaultMax    time.Duration
	HangRate         float64 // per process per second; it stops answering and counting
	ProcCrashRate    float64 // per process per second

	// SlowKills makes a SIGKILL sent to a hung process take effect only
	// some time after the process wakes, up to AgentFaultMax, so it may go
	// on counting meanwhile. It stands for any kill that takes long to take
	// effect; the process's own deadline is what must stop it.
	SlowKills bool

	// AgentSilence is how long a leader goes without a new report from an
	// agent before it stops calling its attempts RUNNING and placing new
	// ones on it.
	AgentSilence time.Duration

	// StuckStartRate is the probability that a new process hangs from the
	// start and never wakes: only a kill ends it, not even the quiet period.
	StuckStartRate float64

	// MutantNoElectionWait makes a new leader give agents up without waiting
	// L + delta from its election. It breaks the lease rule on purpose, to
	// show that the checker catches it.
	MutantNoElectionWait bool
	// MutantReleaseAbandoned releases an attempt abandoned after K missed
	// probes at once, without waiting for its end (design, section 7.3).
	MutantReleaseAbandoned bool
}

// DefaultOptions returns a hostile but recoverable run of 60 s.
func DefaultOptions(seed uint64) Options {
	return Options{
		Seed:          seed,
		Duration:      60 * time.Second,
		Quiet:         15 * time.Second,
		Step:          5 * time.Millisecond,
		Clients:       3,
		DropRate:      0.05,
		DupRate:       0.03,
		MinDelay:      1 * time.Millisecond,
		MaxDelay:      20 * time.Millisecond,
		LongDelayRate: 0.02,
		LongDelayMax:  4 * time.Second,
		CrashRate:     0.03,
		MaxDown:       3,
		RestartMin:    300 * time.Millisecond,
		RestartMax:    5 * time.Second,
		PartitionRate: 0.08,
		PartitionMin:  500 * time.Millisecond,
		PartitionMax:  6 * time.Second,
		ReplicaConfig: replication.DefaultConfig,
		ServerTimeout: 2 * time.Second,
		ClientRetry:   3 * time.Second,
	}
}

// AgentOptions adds three agents to the default run, with their own faults:
// container crashes, pauses, isolation from the replicas, hung and crashing
// processes, and clocks that drift by up to 1 %. The quiet period is longer
// because a lost agent is only replaced after L + delta.
func AgentOptions(seed uint64) Options {
	o := DefaultOptions(seed)
	o.Quiet = 25 * time.Second
	o.Agents = 3
	o.AgentCPU = 2
	o.AgentConfig = agent.DefaultConfig("", 0, nil, replicaCount)
	o.LeaseSlack = 1 * time.Second
	o.MaxMissed = 3
	o.AgentSilence = 2 * time.Second
	o.ReconcileInterval = 500 * time.Millisecond
	o.InitialDesired = 2
	o.MaxDesired = 3
	o.ClockDrift = 0.01
	o.AgentCrashRate = 0.01
	o.AgentPauseRate = 0.015
	o.AgentIsolateRate = 0.02
	o.AgentFaultMin = 200 * time.Millisecond
	o.AgentFaultMax = 12 * time.Second
	o.HangRate = 0.03
	o.ProcCrashRate = 0.005
	return o
}

// HangOptions isolates the abandonment of hung processes: the replicas and
// the network are healthy, agents neither crash, pause nor get isolated, and
// processes hang often, for up to 12 s, and are slow to die. A hung process is
// abandoned after K missed probes and may wake before its own deadline, while
// the kill ordered by its agent has not taken effect yet: only the rule that
// an abandoned attempt keeps its slot until its end is confirmed (design,
// section 7.3) keeps it from counting next to its replacement.
func HangOptions(seed uint64) Options {
	o := AgentOptions(seed)
	o.DropRate, o.DupRate, o.LongDelayRate = 0, 0, 0
	o.CrashRate, o.PartitionRate = 0, 0
	o.AgentCrashRate, o.AgentPauseRate, o.AgentIsolateRate = 0, 0, 0
	o.ProcCrashRate = 0
	o.Clients = 0 // the target stays fixed: no scale-down stops a hung process first
	o.HangRate = 0.2
	o.AgentFaultMin = 6 * time.Second
	o.SlowKills = true
	return o
}

// StuckStartOptions adds to the agent run processes that hang before their
// first answer and never wake.
func StuckStartOptions(seed uint64) Options {
	o := AgentOptions(seed)
	o.StuckStartRate = 0.25
	return o
}

// FastRestartOptions crash replicas often and restart them within
// milliseconds, so that a replica comes back in the middle of the election it
// was voting in.
func FastRestartOptions(seed uint64) Options {
	o := DefaultOptions(seed)
	o.CrashRate = 0.4
	o.RestartMin = 2 * time.Millisecond
	o.RestartMax = 300 * time.Millisecond
	return o
}

// Result of one run.
type Result struct {
	Seed       uint64   `json:"seed"`
	Violations []string `json:"violations,omitempty"`
	Stats      Stats    `json:"stats"`
}

// Stats summarize what happened in a run.
type Stats struct {
	Messages       int `json:"messages"`
	Dropped        int `json:"dropped"`
	Duplicated     int `json:"duplicated"`
	Crashes        int `json:"crashes"`
	Partitions     int `json:"partitions"`
	Terms          int `json:"terms_with_leader"`
	CommittedLast  int `json:"ops_committed"`
	Acked          int `json:"writes_acked"`
	Reads          int `json:"reads_done"`
	Superseded     int `json:"session_superseded"`
	Unavailable    int `json:"unavailable_answers"`
	SessionsOpened int `json:"sessions_opened"`

	ProcsStarted    int `json:"procs_started"`
	Renewals        int `json:"lease_renewals"`
	AgentsLost      int `json:"agents_given_up"`
	SelfStops       int `json:"procs_stopped_by_own_deadline"`
	AgentCrashes    int `json:"agent_crashes"`
	AgentPauses     int `json:"agent_pauses"`
	AgentIsolations int `json:"agent_isolations"`
	Hangs           int `json:"hangs"`
	StuckStarts     int `json:"stuck_starts"`
}

const replicaCount = 5

type eventKind int

const (
	evReplicaMsg eventKind = iota
	evClientReq
	evClientResp
	evRestart
	evHeal
	evAgentReq
	evAgentResp
	evAgentTimeout
	evAgentRestart
	evAgentResume
	evProcStep
	evProcKilled
	evProbeAnswer
)

type event struct {
	at   time.Duration
	seq  uint64
	kind eventKind

	from, to replication.ReplicaID
	msg      replication.Message
	req      clientRequest
	resp     clientResponse
	client   int

	node  int // agent node, from 1
	inst  string
	probe uint64
	nonce uint64
	areq  agentRequest
	aresp agentResponse
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

// Sim is one run in progress.
type Sim struct {
	opt     Options
	rng     *rand.Rand
	now     time.Duration
	queue   eventQueue
	seq     uint64
	members []replication.ReplicaID

	replicas [replicaCount + 1]*replication.Replica // nil while down
	storages [replicaCount + 1]*memStorage
	servers  [replicaCount + 1]*server
	side     [replicaCount + 1]int // partition side; all 0 when healed
	parted   bool
	down     int

	clients []*client
	agents  []*agentNode
	check   *checker
	stats   Stats
	fatal   error
}

// Run executes one run and returns its result.
func Run(opt Options) Result {
	s := newSim(opt)
	s.run()
	res := Result{Seed: opt.Seed, Stats: s.stats}
	if s.fatal != nil {
		res.Violations = append(res.Violations, "fatal: "+s.fatal.Error())
	}
	res.Violations = append(res.Violations, s.check.violations...)
	res.Stats.Terms = len(s.check.leaderOf)
	res.Stats.CommittedLast = len(s.check.committedUnion)
	return res
}

func newSim(opt Options) *Sim {
	s := &Sim{opt: opt, rng: rand.New(rand.NewPCG(opt.Seed, opt.Seed^0x9e3779b97f4a7c15))}
	for i := 1; i <= replicaCount; i++ {
		s.members = append(s.members, replication.ReplicaID(i))
	}
	s.check = newChecker(s)
	for _, id := range s.members {
		st := &memStorage{id: id, check: s.check}
		if err := replication.Initialize(st); err != nil {
			panic(err)
		}
		s.storages[id] = st
		s.start(id)
	}
	for i := 0; i < opt.Clients; i++ {
		s.clients = append(s.clients, newClient(s, i))
	}
	s.newAgents()
	return s
}

func (s *Sim) start(id replication.ReplicaID) {
	cfg := s.opt.ReplicaConfig(id, s.members)
	rng := rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64()))
	r, err := replication.New(cfg, s.storages[id], rng, s.now)
	if err != nil {
		s.fail(fmt.Errorf("replica %d start: %w", id, err))
		return
	}
	s.replicas[id] = r
	s.servers[id] = newServer(s, r)
}

func (s *Sim) fail(err error) {
	if s.fatal == nil {
		s.fatal = fmt.Errorf("t=%v: %w", s.now, err)
	}
}

func (s *Sim) push(e *event) {
	s.seq++
	e.seq = s.seq
	heap.Push(&s.queue, e)
}

func (s *Sim) inQuiet() bool { return s.now >= s.opt.Duration-s.opt.Quiet }

func (s *Sim) run() {
	quietStarted := false
	for s.now = 0; s.now <= s.opt.Duration && s.fatal == nil; s.now += s.opt.Step {
		tickAt := s.now
		for len(s.queue) > 0 && s.queue[0].at <= tickAt && s.fatal == nil {
			e := heap.Pop(&s.queue).(*event)
			s.now = e.at
			s.handle(e)
			s.check.afterEvent()
		}
		s.now = tickAt
		if s.inQuiet() && !quietStarted {
			quietStarted = true
			s.startQuiet()
		}
		if !s.inQuiet() {
			s.injectFaults()
			if s.opt.Agents > 0 {
				s.injectAgentFaults()
			}
		}
		for _, id := range s.members {
			if r := s.replicas[id]; r != nil {
				out, err := r.Tick(s.now)
				if err != nil {
					s.fail(err)
				}
				s.sendAll(id, out)
				s.servers[id].tick()
				s.check.afterEvent()
			}
		}
		for _, c := range s.clients {
			c.tick()
		}
		s.tickAgents()
	}
	if s.fatal == nil {
		s.check.finish()
	}
}

func (s *Sim) handle(e *event) {
	switch e.kind {
	case evReplicaMsg:
		r := s.replicas[e.to]
		if r == nil || s.partitioned(e.from, e.to) {
			s.stats.Dropped++
			return
		}
		out, err := r.Receive(s.now, e.from, e.msg)
		if err != nil {
			s.fail(fmt.Errorf("replica %d: %w", e.to, err))
			return
		}
		s.sendAll(e.to, out)
	case evClientReq:
		if r := s.replicas[e.to]; r != nil {
			s.servers[e.to].handle(e.req)
		}
	case evClientResp:
		s.clients[e.client].onResponse(e.resp)
	case evRestart:
		if s.replicas[e.to] == nil {
			if s.opt.ReinitDisks {
				s.storages[e.to].lose()
				_ = replication.Initialize(s.storages[e.to])
			}
			s.down--
			s.start(e.to)
		}
	case evHeal:
		s.heal()
	default:
		s.handleAgentEvent(e)
	}
}

func (s *Sim) sendAll(from replication.ReplicaID, out []replication.Envelope) {
	for _, env := range out {
		if vr, ok := env.Msg.(replication.VoteResponse); ok && vr.Granted {
			s.check.onVoteGranted(from, vr.Term, env.To)
		}
		s.stats.Messages++
		if s.partitioned(from, env.To) || s.rng.Float64() < s.dropRate() {
			s.stats.Dropped++
			continue
		}
		s.push(&event{at: s.now + s.delay(), kind: evReplicaMsg, from: from, to: env.To, msg: env.Msg})
		if s.rng.Float64() < s.dupRate() {
			s.stats.Duplicated++
			s.push(&event{at: s.now + s.delay(), kind: evReplicaMsg, from: from, to: env.To, msg: env.Msg})
		}
	}
}

// sendClient delivers a client request or response through the same lossy
// network. Clients are not affected by partitions between replicas.
func (s *Sim) sendClient(e *event) {
	if s.rng.Float64() < s.dropRate() {
		return
	}
	at := s.now + s.delay()
	if s.rng.Float64() < s.dupRate() {
		dup := *e
		dup.at = s.now + s.delay()
		s.push(&dup)
	}
	e.at = at
	s.push(e)
}

// In the quiet period the network is repaired: no loss, no duplicates, no
// long delays. Progress is only promised under those conditions.
func (s *Sim) dropRate() float64 {
	if s.inQuiet() {
		return 0
	}
	return s.opt.DropRate
}

func (s *Sim) dupRate() float64 {
	if s.inQuiet() {
		return 0
	}
	return s.opt.DupRate
}

func (s *Sim) delay() time.Duration {
	if !s.inQuiet() && s.rng.Float64() < s.opt.LongDelayRate {
		return s.opt.MaxDelay + 1 + time.Duration(s.rng.Int64N(int64(s.opt.LongDelayMax-s.opt.MaxDelay)))
	}
	return s.opt.MinDelay + time.Duration(s.rng.Int64N(int64(s.opt.MaxDelay-s.opt.MinDelay)+1))
}

func (s *Sim) partitioned(a, b replication.ReplicaID) bool {
	return s.parted && s.side[a] != s.side[b]
}

func (s *Sim) uniform(lo, hi time.Duration) time.Duration {
	return lo + time.Duration(s.rng.Int64N(int64(hi-lo)+1))
}

func (s *Sim) injectFaults() {
	dt := s.opt.Step.Seconds()
	for _, id := range s.members {
		if s.replicas[id] != nil && s.down < s.opt.MaxDown && s.rng.Float64() < s.opt.CrashRate*dt {
			s.crash(id)
		}
	}
	if !s.parted && s.rng.Float64() < s.opt.PartitionRate*dt {
		s.partition()
	}
}

func (s *Sim) crash(id replication.ReplicaID) {
	s.replicas[id] = nil
	s.servers[id] = nil
	s.down++
	s.stats.Crashes++
	s.push(&event{at: s.now + s.uniform(s.opt.RestartMin, s.opt.RestartMax), kind: evRestart, to: id})
}

// partition splits the replicas in two non-empty sides. Half of the time it
// isolates the current leader with at most one other replica, the case that
// exercises stale leaders.
func (s *Sim) partition() {
	var leader replication.ReplicaID
	for _, id := range s.members {
		if r := s.replicas[id]; r != nil && r.Role() == replication.Leader {
			leader = id
		}
	}
	for {
		ones := 0
		for _, id := range s.members {
			s.side[id] = s.rng.IntN(2)
			ones += s.side[id]
		}
		if leader != 0 && s.rng.IntN(2) == 0 {
			for _, id := range s.members {
				s.side[id] = 0
			}
			s.side[leader] = 1
			if s.rng.IntN(2) == 0 {
				other := s.members[s.rng.IntN(len(s.members))]
				s.side[other] = 1
			}
			ones = 0
			for _, id := range s.members {
				ones += s.side[id]
			}
		}
		if ones > 0 && ones < len(s.members) {
			break
		}
	}
	for _, n := range s.agents {
		n.side = s.rng.IntN(2)
	}
	s.parted = true
	s.stats.Partitions++
	s.push(&event{at: s.now + s.uniform(s.opt.PartitionMin, s.opt.PartitionMax), kind: evHeal})
}

func (s *Sim) heal() {
	s.parted = false
	for _, id := range s.members {
		s.side[id] = 0
	}
}

func (s *Sim) startQuiet() {
	s.heal()
	for _, id := range s.members {
		if s.replicas[id] == nil {
			s.push(&event{at: s.now, kind: evRestart, to: id})
		}
	}
	s.quietAgents()
	s.check.quietStart = s.now
}

// memStorage is a disk that survives crashes. Save is atomic: a record is
// either fully saved or not at all.
type memStorage struct {
	id    replication.ReplicaID
	p     replication.Persistent
	found bool
	check *checker
}

func (m *memStorage) Load() (replication.Persistent, bool, error) { return m.p, m.found, nil }

func (m *memStorage) Save(p replication.Persistent) error {
	m.p, m.found = p, true
	m.check.onSave(m.id, p)
	return nil
}

func (m *memStorage) lose() {
	m.p, m.found = replication.Persistent{}, false
	m.check.onDiskLost(m.id)
}
