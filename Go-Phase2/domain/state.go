// Package domain decides every state change of jobs and their attempts: the
// four client operations, what reports from the agents mean, and what a
// reconciliation pass must start or stop.
//
// The domain owns no goroutines, no network and no clock. Its state is split
// in two:
//
//   - State is replicated by the controller replicas. It has no instants of
//     any clock, because the monotonic clock of one leader means nothing on
//     another node.
//   - Orchestrator keeps, in the leader's memory, the instants that only
//     measure waits: since when an attempt runs, and until when the
//     replacement of a failure must wait. A new leader starts with empty
//     memory, which can only make a wait longer, never shorter.
//
// The caller passes the current monotonic time and serializes all calls.
package domain

import (
	"encoding/json"
	"fmt"
	"strings"
)

// InstanceState is the state of one attempt, as the contract defines it.
type InstanceState string

const (
	Pending  InstanceState = "PENDING"
	Running  InstanceState = "RUNNING"
	Unknown  InstanceState = "UNKNOWN"
	Stopping InstanceState = "STOPPING"
	Stopped  InstanceState = "STOPPED"
	Failed   InstanceState = "FAILED"
)

var allowedTransitions = map[InstanceState][]InstanceState{
	Pending:  {Running, Failed, Stopping},
	Running:  {Unknown, Failed, Stopping},
	Unknown:  {Running, Failed, Stopping},
	Stopping: {Stopped},
	Stopped:  {},
	Failed:   {},
}

// Final reports whether no transition leaves the state.
func (s InstanceState) Final() bool { return s == Stopped || s == Failed }

// replica reports whether an attempt in this state is one of the replicas the
// goal asks for. Pending and uncertain attempts count, so that reconciliation
// does not create duplicates; STOPPING ones are already leaving.
func (s InstanceState) replica() bool { return s == Pending || s == Running || s == Unknown }

// Instance is one concrete attempt of a replica. A replacement is a new
// attempt with a new ID.
type Instance struct {
	ID    string        `json:"instance_id"`
	State InstanceState `json:"state"`
	// Reason it was created: initial, scale_up or replacement.
	Reason string `json:"reason"`
	// Replaces is the failed attempt this one replaces, if any.
	Replaces string `json:"replaces,omitempty"`
	// MissedProbes is the number of probes in a row without an answer, as the
	// agent counts them. Kept while UNKNOWN.
	MissedProbes int `json:"missed_probes,omitempty"`
	// FailuresInRow counts the consecutive failures, without a stable run in
	// between, in the chain of attempts this one belongs to. A replacement
	// inherits the count of the attempt it replaces.
	FailuresInRow int `json:"failures_in_row,omitempty"`
	// Released is only meaningful while FAILED: its process can no longer be
	// alive. An unreleased failure still holds its slot, so it is not
	// replaced until its death is confirmed or its agent is lost.
	Released bool `json:"released,omitempty"`
	// AgentID and Incarnation say where the attempt was placed; empty while
	// it waits for an agent.
	AgentID     string `json:"agent_id,omitempty"`
	Incarnation uint64 `json:"incarnation,omitempty"`
}

// active reports whether the attempt is a replica the goal counts.
func (in *Instance) active() bool { return in.State.replica() }

// occupies reports whether the attempt holds a slot of the goal: an active
// one, or a failure whose process may still be alive.
func (in *Instance) occupies() bool { return in.active() || (in.State == Failed && !in.Released) }

// ended reports whether the attempt is over and its process is gone.
func (in *Instance) ended() bool { return in.State == Stopped || (in.State == Failed && in.Released) }

// HoldsProcess reports whether the attempt may still have a live process on
// its agent, so its agent must be told to run it or to stop it.
func (in *Instance) HoldsProcess() bool { return !in.ended() }

// move changes the state. An illegal transition is a bug in the domain, not
// a client error.
func (in *Instance) move(to InstanceState) map[string]any {
	from := in.State
	for _, allowed := range allowedTransitions[from] {
		if allowed == to {
			in.State = to
			return map[string]any{"from_state": string(from), "state": string(to)}
		}
	}
	panic(fmt.Sprintf("illegal transition for %s: %s -> %s", in.ID, from, to))
}

// Job is a submitted job, its goal and its attempts.
type Job struct {
	// Spec is the spec as originally submitted.
	Spec      JobSpec     `json:"spec"`
	Desired   int         `json:"desired_replicas"`
	Instances []*Instance `json:"instances"`
	// NextAttempt numbers the next attempt. Numbers are never reused.
	NextAttempt int `json:"next_attempt"`
	// Unreplaced are released failures that counted toward the goal and have
	// not been replaced yet, oldest first.
	Unreplaced []string `json:"unreplaced_failures,omitempty"`
}

// State is the replicated part of the domain.
type State struct {
	Jobs map[string]*Job `json:"jobs"`
}

// NewState returns a state with no jobs.
func NewState() *State { return &State{Jobs: map[string]*Job{}} }

// DecodeState reads a state from its JSON form. Empty data is a new state.
func DecodeState(data []byte) (*State, error) {
	st := NewState()
	if len(data) == 0 {
		return st, nil
	}
	if err := json.Unmarshal(data, st); err != nil {
		return nil, err
	}
	if st.Jobs == nil {
		st.Jobs = map[string]*Job{}
	}
	return st, nil
}

// Encode returns the JSON form of the state. The same state always encodes
// to the same bytes.
func (st *State) Encode() []byte {
	data, err := json.Marshal(st)
	if err != nil {
		panic(err)
	}
	return data
}

// Clone returns an independent copy of the state.
func (st *State) Clone() *State {
	c, err := DecodeState(st.Encode())
	if err != nil {
		panic(err)
	}
	return c
}

// Instance returns the attempt with this ID, or nil.
func (st *State) Instance(instanceID string) *Instance {
	job := st.Jobs[jobOf(instanceID)]
	if job == nil {
		return nil
	}
	return job.instance(instanceID)
}

func (job *Job) instance(instanceID string) *Instance {
	for _, in := range job.Instances {
		if in.ID == instanceID {
			return in
		}
	}
	return nil
}

func jobOf(instanceID string) string {
	jobID, _, _ := strings.Cut(instanceID, "/")
	return jobID
}
