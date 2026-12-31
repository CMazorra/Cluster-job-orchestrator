// Package agent runs workload processes on one node for the leader of the
// controller replicas. It sends heartbeats with the state of its processes;
// the leader answers, after confirming its leadership with a majority, with a
// lease renewal and the full list of attempts this agent must run, taken from
// an accepted state. The agent starts what is missing, kills what is not
// listed, and kills everything when its lease runs out.
//
// An Agent is a deterministic state machine, like a replica: it owns no
// goroutines, no network, no processes and no clock. The caller passes the
// current CLOCK_MONOTONIC time and every event, and carries out the actions
// the agent returns. The caller must serialize all calls on one agent.
package agent

import "time"

// Status of an instance as the agent reports it.
type Status string

const (
	// Starting: the process was started and has not answered a probe yet.
	Starting Status = "starting"
	// Running: the process answered its latest probe.
	Running Status = "running"
	// Unanswered: the process answered before, but its latest probe timed out.
	Unanswered Status = "unanswered"
	// Exited: the process is gone, confirmed by waiting on it.
	Exited Status = "exited"
)

// ExitReason says why an exited process ended.
type ExitReason string

const (
	ExitOrdered  ExitReason = "ordered"   // not in the assigned list any more
	ExitLease    ExitReason = "lease"     // the agent's lease ran out
	ExitDied     ExitReason = "died"      // it ended on its own
	ExitShutdown ExitReason = "shutdown"  // the agent is shutting down
	ExitNoAnswer ExitReason = "no_answer" // it never answered a probe
)

// InstanceReport is one entry of a heartbeat.
type InstanceReport struct {
	InstanceID string     `json:"instance_id"`
	Status     Status     `json:"status"`
	Missed     int        `json:"missed"` // probes in a row without an answer
	PID        int        `json:"pid,omitempty"`
	Progress   uint64     `json:"progress"`
	ExitReason ExitReason `json:"exit_reason,omitempty"`
}

// RegisterRequest is sent until the agent has an incarnation. It is
// idempotent by (AgentID, BootID).
type RegisterRequest struct {
	AgentID string   `json:"agent_id"`
	BootID  uint64   `json:"boot_id"`
	CPU     float64  `json:"cpu"`
	Labels  []string `json:"labels"`
	LeaseMs int64    `json:"lease_ms"`
}

// RegisterResponse gives the agent its incarnation.
type RegisterResponse struct {
	Term        uint64 `json:"term"`
	BootID      uint64 `json:"boot_id"`
	Incarnation uint64 `json:"incarnation"`
}

// HeartbeatRequest carries the state of every instance the agent knows.
type HeartbeatRequest struct {
	AgentID     string           `json:"agent_id"`
	Incarnation uint64           `json:"incarnation"`
	Seq         uint64           `json:"seq"`
	Instances   []InstanceReport `json:"instances"`
}

// Assignment is an attempt the agent must run.
type Assignment struct {
	InstanceID string  `json:"instance_id"`
	IntervalMs int64   `json:"interval_ms"`
	CPU        float64 `json:"cpu"`
}

// HeartbeatResponse renews the lease from the moment heartbeat RenewedSeq was
// sent, lists every attempt the agent must run, and every attempt whose end
// the leader still waits for. An attempt in Stop that the agent never started
// is reported as exited, so the leader does not wait for it forever.
type HeartbeatResponse struct {
	Term        uint64       `json:"term"`
	Incarnation uint64       `json:"incarnation"`
	RenewedSeq  uint64       `json:"renewed_seq"`
	Assigned    []Assignment `json:"assigned"`
	Stop        []string     `json:"stop,omitempty"`
}

// Action is something the caller must do for the agent.
type Action interface{ isAction() }

// SendRegister sends a registration to replica To (an index into the list of
// replica addresses, from 1).
type SendRegister struct {
	To  int
	Req RegisterRequest
}

// SendHeartbeat sends a heartbeat to replica To.
type SendHeartbeat struct {
	To  int
	Req HeartbeatRequest
}

// StartProcess starts a workload process that must stop by itself at
// LeaseUntil (CLOCK_MONOTONIC) unless told otherwise.
type StartProcess struct {
	InstanceID string
	IntervalMs int64
	LeaseUntil time.Duration
}

// KillProcess kills a process with SIGKILL. Its end is reported later with
// OnProcessExit, never assumed.
type KillProcess struct{ InstanceID string }

// SetLease tells a running process its new deadline. Deadlines only grow.
type SetLease struct {
	InstanceID string
	Until      time.Duration
}

// Probe asks a process for its state; the answer, if any, comes back with
// OnProbeAnswer and the same ProbeID.
type Probe struct {
	InstanceID string
	ProbeID    uint64
}

func (SendRegister) isAction()  {}
func (SendHeartbeat) isAction() {}
func (StartProcess) isAction()  {}
func (KillProcess) isAction()   {}
func (SetLease) isAction()      {}
func (Probe) isAction()         {}

// Config holds the identity of an agent and its timing parameters.
type Config struct {
	ID       string
	CPU      float64
	Labels   []string
	Replicas int // number of controller replicas, addressed 1..Replicas

	HeartbeatInterval time.Duration
	RequestTimeout    time.Duration // a heartbeat answered later than this is ignored
	MaxInFlight       int           // heartbeats sent and not answered nor timed out
	Lease             time.Duration // L
	LeaseMargin       time.Duration // m: processes are killed at lease end - m
	ProbeInterval     time.Duration
	ProbeTimeout      time.Duration
	MaxMissed         int // K: probes a new process may miss before its first answer
}

// DefaultConfig returns the configured timings: heartbeat every 0.5 s,
// L = 8 s, m = 0.5 s, probes every 0.5 s with a 2 s timeout, K = 3.
func DefaultConfig(id string, cpu float64, labels []string, replicas int) Config {
	return Config{
		ID:                id,
		CPU:               cpu,
		Labels:            labels,
		Replicas:          replicas,
		HeartbeatInterval: 500 * time.Millisecond,
		RequestTimeout:    2500 * time.Millisecond,
		MaxInFlight:       6,
		Lease:             8 * time.Second,
		LeaseMargin:       500 * time.Millisecond,
		ProbeInterval:     500 * time.Millisecond,
		ProbeTimeout:      2 * time.Second,
		MaxMissed:         3,
	}
}
