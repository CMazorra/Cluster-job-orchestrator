package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Config holds the parameters of the domain.
type Config struct {
	// MaxMissed is K: an UNKNOWN attempt with this many probes in a row
	// without an answer is given up.
	MaxMissed int
	// BackoffBase is the wait before replacing the second failure in a row of
	// a chain; each further failure doubles it, up to BackoffMax. The first
	// failure is replaced at once. Zero disables the wait.
	BackoffBase time.Duration
	BackoffMax  time.Duration
	// StableAfter is how long an attempt must run for its failure to start a
	// new chain.
	StableAfter time.Duration
	// KeepEnded is how many ended attempts are kept per job, so that a
	// workload that keeps failing does not grow the state without bound.
	KeepEnded int
}

// DefaultConfig returns the parameters used by the system.
func DefaultConfig() Config {
	return Config{
		MaxMissed:   3,
		BackoffBase: time.Second,
		BackoffMax:  30 * time.Second,
		StableAfter: 10 * time.Second,
		KeepEnded:   20,
	}
}

// Event is one entry of the history of a replica. The caller stamps it with
// its clocks and writes it; events are not replicated.
type Event struct {
	Name   string
	Fields map[string]any
}

// Actions is what must happen after a reconcile pass. The decisions are
// already in the state: new attempts exist as PENDING, and the ones to kill
// are already STOPPING (scale-down) or FAILED (given up).
type Actions struct {
	Start []string // new attempts, each needs one process
	Kill  []string // attempts whose process must be terminated
}

// Live gives the latest values an agent reported for an attempt. They change
// every cycle, so they are not replicated.
type Live func(instanceID string) (pid int, progress uint64, ok bool)

// Orchestrator applies the domain rules to a State. It holds the leader's
// memory of waits, so a new leader must use a new Orchestrator.
type Orchestrator struct {
	cfg    Config
	record func(Event)
	// runningSince is when this leader first saw each attempt RUNNING.
	runningSince map[string]time.Duration
	// retryAt is when each failure may be replaced, measured by this leader.
	retryAt map[string]time.Duration
}

// New returns an Orchestrator with empty memory. record receives every event
// and may be nil.
func New(cfg Config, record func(Event)) (*Orchestrator, error) {
	switch {
	case cfg.MaxMissed < 1:
		return nil, errors.New("MaxMissed must be at least 1")
	case cfg.BackoffBase < 0 || cfg.BackoffMax < cfg.BackoffBase || cfg.StableAfter < 0:
		return nil, errors.New("backoff and stability times must be non-negative, with max >= base")
	case cfg.KeepEnded < 0:
		return nil, errors.New("KeepEnded must be non-negative")
	}
	if record == nil {
		record = func(Event) {}
	}
	return &Orchestrator{
		cfg:          cfg,
		record:       record,
		runningSince: map[string]time.Duration{},
		retryAt:      map[string]time.Duration{},
	}, nil
}

// --- Client operations -------------------------------------------------------

// SubmitJob registers a job. Resubmitting the same spec is safe and returns
// the same job.
func (o *Orchestrator) SubmitJob(st *State, data []byte) (string, error) {
	spec, err := ParseSpec(data)
	if err != nil {
		return "", err
	}
	if existing := st.Jobs[spec.JobID]; existing != nil {
		if existing.Spec.Equal(spec) {
			o.emit("job_submit_repeated", "job_id", spec.JobID)
			return spec.JobID, nil
		}
		return "", &Error{Code: JobAlreadyExists, Message: fmt.Sprintf("job %q already exists with a different spec", spec.JobID)}
	}
	st.Jobs[spec.JobID] = &Job{Spec: spec, Desired: spec.Replicas, Instances: []*Instance{}, NextAttempt: 1}
	o.emit("job_submitted", "job_id", spec.JobID, "spec", spec)
	return spec.JobID, nil
}

// JobView is the answer to get_job.
type JobView struct {
	JobID      string         `json:"job_id"`
	Desired    int            `json:"desired_replicas"`
	Observed   Observed       `json:"observed"`
	Instances  []InstanceView `json:"instances"`
	ObservedAt string         `json:"observed_at"`
}

type Observed struct {
	Running  int `json:"running"`
	Pending  int `json:"pending"`
	Unknown  int `json:"unknown"`
	Stopping int `json:"stopping"`
}

type InstanceView struct {
	InstanceID string        `json:"instance_id"`
	State      InstanceState `json:"state"`
	PID        *int          `json:"pid"`
	NodeID     *string       `json:"node_id"`
	Progress   *uint64       `json:"progress"`
}

// GetJob describes a job. live may be nil; values it does not know are null.
func (o *Orchestrator) GetJob(st *State, jobID string, live Live, observedAt time.Time) (JobView, error) {
	job, err := findJob(st, jobID)
	if err != nil {
		return JobView{}, err
	}
	view := JobView{
		JobID:      jobID,
		Desired:    job.Desired,
		Instances:  make([]InstanceView, 0, len(job.Instances)),
		ObservedAt: observedAt.UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	for _, in := range job.Instances {
		switch in.State {
		case Running:
			view.Observed.Running++
		case Pending:
			view.Observed.Pending++
		case Unknown:
			view.Observed.Unknown++
		case Stopping:
			view.Observed.Stopping++
		}
		iv := InstanceView{InstanceID: in.ID, State: in.State}
		if in.AgentID != "" {
			node := in.AgentID
			iv.NodeID = &node
		}
		if live != nil {
			if pid, progress, ok := live(in.ID); ok {
				iv.PID, iv.Progress = &pid, &progress
			}
		}
		view.Instances = append(view.Instances, iv)
	}
	return view, nil
}

// SetReplicas sets the absolute goal and returns the accepted value.
// Repeating it changes nothing. Only the goal changes here; attempts are
// started or stopped by the next reconcile pass.
func (o *Orchestrator) SetReplicas(st *State, jobID string, replicas json.RawMessage) (int, error) {
	job, err := findJob(st, jobID)
	if err != nil {
		return 0, err
	}
	n, err := ParseReplicas(replicas)
	if err != nil {
		return 0, err
	}
	if n != job.Desired {
		o.emit("replicas_set", "job_id", jobID, "from_replicas", job.Desired, "replicas", n)
		job.Desired = n
	}
	return job.Desired, nil
}

// StopJob is the same as setting zero replicas; the job stays registered and
// can be scaled up again.
func (o *Orchestrator) StopJob(st *State, jobID string) (int, error) {
	return o.SetReplicas(st, jobID, json.RawMessage("0"))
}

// --- Controller operations ---------------------------------------------------

// JobIDs returns every job, sorted.
func JobIDs(st *State) []string {
	ids := make([]string, 0, len(st.Jobs))
	for id := range st.Jobs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// ActiveInstances returns the attempts that may still have a live process.
func ActiveInstances(st *State, jobID string) []string {
	job := st.Jobs[jobID]
	if job == nil {
		return nil
	}
	var ids []string
	for _, in := range job.Instances {
		if in.State.replica() || in.State == Stopping {
			ids = append(ids, in.ID)
		}
	}
	return ids
}

// Assign places a PENDING attempt that has no agent yet. It reports whether
// the attempt was placed.
func (o *Orchestrator) Assign(st *State, instanceID, agentID string, incarnation uint64) bool {
	in := st.Instance(instanceID)
	if in == nil || in.State != Pending || in.AgentID != "" {
		return false
	}
	in.AgentID, in.Incarnation = agentID, incarnation
	o.emit("instance_assigned", "job_id", jobOf(instanceID), "instance_id", instanceID,
		"agent_id", agentID, "incarnation", incarnation)
	return true
}

// Reconcile compares goal and attempts, records the decisions and returns
// what must be done. Running it again without new reports returns no
// actions: pending and uncertain attempts already count toward the goal.
func (o *Orchestrator) Reconcile(st *State, jobID string, now time.Duration) (Actions, error) {
	job, err := findJob(st, jobID)
	if err != nil {
		return Actions{}, err
	}
	var act Actions

	// Give up on attempts that stayed silent too long. Their failure keeps its
	// slot until the death of its process is confirmed, so a slow original
	// and its replacement are never both active.
	for _, in := range job.Instances {
		if in.State == Unknown && in.MissedProbes >= o.cfg.MaxMissed {
			o.decide(in, Failed, "given_up_after_missed_probes")
			o.countFailure(in, now)
			act.Kill = append(act.Kill, in.ID)
		}
	}

	occupied := 0
	for _, in := range job.Instances {
		if in.occupies() {
			occupied++
		}
	}
	missing := job.Desired - occupied

	if missing <= 0 {
		// The goal is covered, so earlier failures no longer need a replacement.
		for _, id := range job.Unreplaced {
			delete(o.retryAt, id)
		}
		job.Unreplaced = nil
	}
	if missing > 0 {
		firstPass := job.NextAttempt == 1
		// Failures still inside their wait keep their slot empty until it ends.
		var due []string
		for _, id := range job.Unreplaced {
			if len(due) < missing && o.retryTime(job, id, now) <= now {
				due = append(due, id)
			}
		}
		for _, id := range due {
			job.Unreplaced = slices.DeleteFunc(job.Unreplaced, func(u string) bool { return u == id })
			delete(o.retryAt, id)
			act.Start = append(act.Start, o.addInstance(job, "replacement", id))
		}
		reason := "scale_up"
		if firstPass {
			reason = "initial"
		}
		for range max(0, missing-len(due)-len(job.Unreplaced)) {
			act.Start = append(act.Start, o.addInstance(job, reason, ""))
		}
	} else if missing < 0 {
		// Attempts that are not serving yet go first; RUNNING ones go last.
		// Among attempts in the same state, the newest goes first.
		priority := map[InstanceState]int{Pending: 0, Unknown: 1, Running: 2}
		var stoppable []int
		for i, in := range job.Instances {
			if in.active() {
				stoppable = append(stoppable, i)
			}
		}
		slices.SortStableFunc(stoppable, func(a, b int) int {
			pa, pb := priority[job.Instances[a].State], priority[job.Instances[b].State]
			if pa != pb {
				return pa - pb
			}
			return b - a
		})
		for _, i := range stoppable[:min(-missing, len(stoppable))] {
			in := job.Instances[i]
			o.decide(in, Stopping, "scale_down")
			act.Kill = append(act.Kill, in.ID)
		}
	}

	o.trim(job)
	return act, nil
}

// ReportHealthy says that the attempt answered its latest probe.
func (o *Orchestrator) ReportHealthy(st *State, instanceID string, now time.Duration) {
	in := st.Instance(instanceID)
	if in == nil {
		return
	}
	if in.State.Final() {
		// Late answer from an attempt already given up or stopped: it must not revive it.
		o.emit("stale_report_ignored", "job_id", jobOf(instanceID), "instance_id", instanceID)
		return
	}
	var changes map[string]any
	if in.State == Pending || in.State == Unknown {
		changes = in.move(Running)
	}
	if _, seen := o.runningSince[instanceID]; !seen {
		o.runningSince[instanceID] = now
	}
	in.MissedProbes = 0
	o.observed(in, changes)
}

// ReportUnresponsive says that the latest probe of the attempt timed out, and
// how many probes in a row the agent counted without an answer. A timeout
// alone does not prove death. The count comes from the agent, so applying
// the same report again changes nothing and a new leader does not reset it.
func (o *Orchestrator) ReportUnresponsive(st *State, instanceID string, missed int) {
	in := st.Instance(instanceID)
	if in == nil {
		return
	}
	missed = max(missed, 1)
	switch in.State {
	case Running:
		changes := in.move(Unknown)
		in.MissedProbes = missed
		changes["missed_probes"] = missed
		o.observed(in, changes)
	case Unknown:
		if in.MissedProbes != missed {
			in.MissedProbes = missed
			o.observed(in, map[string]any{"missed_probes": missed})
		}
	}
	// PENDING may still be starting; STOPPING and final states need nothing.
}

// ReportSilent says that the agent of a RUNNING attempt sent no report for a
// while. The attempt becomes uncertain, but no probe is counted as missed:
// the next report decides.
func (o *Orchestrator) ReportSilent(st *State, instanceID string) {
	in := st.Instance(instanceID)
	if in == nil || in.State != Running {
		return
	}
	changes := in.move(Unknown)
	changes["reason"] = "agent_silent"
	o.observed(in, changes)
}

// ReportDeath says that the process of the attempt is confirmed gone.
func (o *Orchestrator) ReportDeath(st *State, instanceID string, now time.Duration) {
	o.gone(st, instanceID, now, "")
}

// ReportAgentLost says that the agent of the attempt was given up, or came
// back as a new process. Either way its processes can no longer be alive, so
// the attempt is released as if its death were confirmed.
func (o *Orchestrator) ReportAgentLost(st *State, instanceID string, now time.Duration) {
	o.gone(st, instanceID, now, "agent_lost")
}

func (o *Orchestrator) gone(st *State, instanceID string, now time.Duration, decision string) {
	in := st.Instance(instanceID)
	if in == nil || in.State == Stopped {
		return
	}
	job := st.Jobs[jobOf(instanceID)]
	if in.State == Failed {
		if !in.Released {
			// A given-up attempt whose process is now gone: its slot is free.
			in.Released = true
			o.emit("instance_released", "job_id", job.Spec.JobID, "instance_id", instanceID)
			o.queueFailure(job, in, now)
		}
		return
	}
	// A death after a requested stop is the stop completing, never a failure.
	target := Failed
	if in.State == Stopping {
		target = Stopped
	}
	if decision != "" {
		o.decide(in, target, decision)
	} else {
		o.observed(in, in.move(target))
	}
	if target == Failed {
		in.Released = true
		o.countFailure(in, now)
		o.queueFailure(job, in, now)
	}
}

// --- Helpers -----------------------------------------------------------------

func findJob(st *State, jobID string) (*Job, error) {
	job := st.Jobs[jobID]
	if job == nil {
		return nil, &Error{Code: JobNotFound, Message: fmt.Sprintf("job %q does not exist", jobID)}
	}
	return job, nil
}

// addInstance creates a PENDING attempt "<job_id>/<n>"; n is never reused
// within a job.
func (o *Orchestrator) addInstance(job *Job, reason, replaces string) string {
	in := &Instance{
		ID:     fmt.Sprintf("%s/%d", job.Spec.JobID, job.NextAttempt),
		State:  Pending,
		Reason: reason,
	}
	fields := []any{"job_id", job.Spec.JobID, "instance_id", in.ID, "reason", reason}
	if replaces != "" {
		in.Replaces = replaces
		if old := job.instance(replaces); old != nil {
			in.FailuresInRow = old.FailuresInRow
		}
		fields = append(fields, "replaces", replaces)
	}
	job.NextAttempt++
	job.Instances = append(job.Instances, in)
	o.emit("instance_requested", fields...)
	return in.ID
}

// countFailure updates the chain of consecutive failures of an attempt that
// just failed. A run of at least StableAfter starts a new chain.
func (o *Orchestrator) countFailure(in *Instance, now time.Duration) {
	since, seen := o.runningSince[in.ID]
	if seen && now-since >= o.cfg.StableAfter {
		in.FailuresInRow = 1
	} else {
		in.FailuresInRow++
	}
}

// queueFailure lines up a released failure for replacement, after a wait if
// its chain keeps failing.
func (o *Orchestrator) queueFailure(job *Job, in *Instance, now time.Duration) {
	delay := o.backoff(in.FailuresInRow)
	o.retryAt[in.ID] = now + delay
	job.Unreplaced = append(job.Unreplaced, in.ID)
	if delay > 0 {
		o.emit("replacement_backoff", "job_id", job.Spec.JobID, "instance_id", in.ID,
			"failures_in_row", in.FailuresInRow, "delay_s", delay.Seconds())
	}
}

// retryTime returns when a queued failure may be replaced. A leader that did
// not see the failure starts its wait now.
func (o *Orchestrator) retryTime(job *Job, id string, now time.Duration) time.Duration {
	if at, ok := o.retryAt[id]; ok {
		return at
	}
	failures := 0
	if in := job.instance(id); in != nil {
		failures = in.FailuresInRow
	}
	o.retryAt[id] = now + o.backoff(failures)
	return o.retryAt[id]
}

func (o *Orchestrator) backoff(failuresInRow int) time.Duration {
	if failuresInRow <= 1 || o.cfg.BackoffBase <= 0 {
		return 0
	}
	delay := o.cfg.BackoffBase
	for i := 2; i < failuresInRow && delay < o.cfg.BackoffMax; i++ {
		delay *= 2
	}
	return min(delay, o.cfg.BackoffMax)
}

// trim keeps only the newest KeepEnded ended attempts of a job. Failures
// still waiting for their replacement are kept, because the replacement
// inherits their chain.
func (o *Orchestrator) trim(job *Job) {
	ended := 0
	for _, in := range job.Instances {
		if in.ended() && !slices.Contains(job.Unreplaced, in.ID) {
			ended++
		}
	}
	drop := ended - o.cfg.KeepEnded
	if drop <= 0 {
		return
	}
	job.Instances = slices.DeleteFunc(job.Instances, func(in *Instance) bool {
		if drop > 0 && in.ended() && !slices.Contains(job.Unreplaced, in.ID) {
			drop--
			delete(o.runningSince, in.ID)
			delete(o.retryAt, in.ID)
			return true
		}
		return false
	})
}

func (o *Orchestrator) observed(in *Instance, changes map[string]any) {
	if len(changes) == 0 {
		return
	}
	fields := map[string]any{"job_id": jobOf(in.ID), "instance_id": in.ID}
	for k, v := range changes {
		fields[k] = v
	}
	o.record(Event{Name: "instance_observed", Fields: fields})
}

func (o *Orchestrator) decide(in *Instance, to InstanceState, reason string) {
	fields := in.move(to)
	fields["job_id"], fields["instance_id"], fields["reason"] = jobOf(in.ID), in.ID, reason
	o.record(Event{Name: "instance_decision", Fields: fields})
}

func (o *Orchestrator) emit(name string, kv ...any) {
	fields := make(map[string]any, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		fields[kv[i].(string)] = kv[i+1]
	}
	o.record(Event{Name: name, Fields: fields})
}
