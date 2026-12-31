package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// ErrorCode is a client-facing error of the contract.
type ErrorCode string

const (
	// InvalidSpec: the submitted job spec is malformed.
	InvalidSpec ErrorCode = "INVALID_SPEC"
	// InvalidArgument: an operation argument other than a spec is invalid.
	InvalidArgument  ErrorCode = "INVALID_ARGUMENT"
	JobNotFound      ErrorCode = "JOB_NOT_FOUND"
	JobAlreadyExists ErrorCode = "JOB_ALREADY_EXISTS"
)

// Error is a domain error shown to the client.
type Error struct {
	Code    ErrorCode
	Message string
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }

// CodeOf returns the contract error code of err, or "" if it is not a domain error.
func CodeOf(err error) ErrorCode {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func invalidSpec(format string, args ...any) error {
	return &Error{Code: InvalidSpec, Message: fmt.Sprintf(format, args...)}
}

// No "/": an attempt ID is "<job_id>/<n>" and must split without ambiguity.
var jobIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Workloads shipped with the project; arbitrary commands are never executed.
var workloads = map[string]func(args any) (TickerArgs, error){"ticker": parseTickerArgs}

// JobSpec is a job as the client submitted it. Changing the replicas later
// does not modify it. Its JSON form is the one the client sends.
type JobSpec struct {
	JobID     string     `json:"job_id"`
	Workload  Workload   `json:"workload"`
	Replicas  int        `json:"replicas"`
	Resources Resources  `json:"resources"`
	Placement *Placement `json:"placement,omitempty"`
}

type Workload struct {
	Entrypoint string     `json:"entrypoint"`
	Args       TickerArgs `json:"args"`
}

type TickerArgs struct {
	IntervalMs int64 `json:"interval_ms"`
}

type Resources struct {
	CPU float64 `json:"cpu"`
}

type Placement struct {
	NodeLabel string `json:"node_label"`
}

// NodeLabel returns the required node label, or "" if any node will do.
func (s JobSpec) NodeLabel() string {
	if s.Placement == nil {
		return ""
	}
	return s.Placement.NodeLabel
}

// Equal reports whether two specs describe the same job.
func (s JobSpec) Equal(o JobSpec) bool {
	return s.JobID == o.JobID && s.Workload == o.Workload && s.Replicas == o.Replicas &&
		s.Resources == o.Resources && s.NodeLabel() == o.NodeLabel() &&
		(s.Placement == nil) == (o.Placement == nil)
}

// ParseSpec validates a spec in its JSON form. Every field is checked for its
// exact type: a boolean is not a number and 1.5 is not an integer.
func ParseSpec(data []byte) (JobSpec, error) {
	v, err := decodeValue(data)
	if err != nil {
		return JobSpec{}, invalidSpec("spec is not valid JSON")
	}
	obj, err := checkObject(v, "spec", []string{"job_id", "workload", "replicas", "resources"}, "placement")
	if err != nil {
		return JobSpec{}, err
	}

	jobID, ok := obj["job_id"].(string)
	if !ok || !jobIDPattern.MatchString(jobID) {
		return JobSpec{}, invalidSpec("job_id must have 1-64 characters from A-Z, a-z, 0-9, '.', '_' and '-'")
	}

	workload, err := checkObject(obj["workload"], "workload", []string{"entrypoint", "args"})
	if err != nil {
		return JobSpec{}, err
	}
	entrypoint, _ := workload["entrypoint"].(string)
	parseArgs, ok := workloads[entrypoint]
	if !ok {
		return JobSpec{}, invalidSpec("unknown workload: %v", workload["entrypoint"])
	}
	args, err := parseArgs(workload["args"])
	if err != nil {
		return JobSpec{}, err
	}

	replicas, ok := integer(obj["replicas"])
	if !ok || replicas < 0 {
		return JobSpec{}, invalidSpec("replicas must be a non-negative integer")
	}

	resources, err := checkObject(obj["resources"], "resources", []string{"cpu"})
	if err != nil {
		return JobSpec{}, err
	}
	cpu, ok := positiveNumber(resources["cpu"])
	if !ok {
		return JobSpec{}, invalidSpec("resources.cpu must be a positive number")
	}

	spec := JobSpec{
		JobID:     jobID,
		Workload:  Workload{Entrypoint: entrypoint, Args: args},
		Replicas:  int(replicas),
		Resources: Resources{CPU: cpu},
	}
	if raw, present := obj["placement"]; present {
		placement, err := checkObject(raw, "placement", []string{"node_label"})
		if err != nil {
			return JobSpec{}, err
		}
		label, ok := placement["node_label"].(string)
		if !ok || label == "" {
			return JobSpec{}, invalidSpec("placement.node_label must be a non-empty string")
		}
		spec.Placement = &Placement{NodeLabel: label}
	}
	return spec, nil
}

func parseTickerArgs(v any) (TickerArgs, error) {
	args, err := checkObject(v, "workload.args", []string{"interval_ms"})
	if err != nil {
		return TickerArgs{}, err
	}
	interval, ok := integer(args["interval_ms"])
	if !ok || interval <= 0 {
		return TickerArgs{}, invalidSpec("workload.args.interval_ms must be a positive integer")
	}
	return TickerArgs{IntervalMs: interval}, nil
}

// ParseReplicas validates a replica count in its JSON form.
func ParseReplicas(raw json.RawMessage) (int, error) {
	v, err := decodeValue(raw)
	n, ok := integer(v)
	if err != nil || !ok || n < 0 || n > math.MaxInt32 {
		return 0, &Error{Code: InvalidArgument, Message: "replicas must be a non-negative integer"}
	}
	return int(n), nil
}

// decodeValue decodes exactly one JSON value, keeping numbers as written.
func decodeValue(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("trailing data after the JSON value")
	}
	return v, nil
}

func checkObject(v any, where string, required []string, optional ...string) (map[string]any, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, invalidSpec("%s must be an object", where)
	}
	var missing, unknown []string
	for _, name := range required {
		if _, present := obj[name]; !present {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return nil, invalidSpec("%s: missing fields [%s]", where, strings.Join(missing, ", "))
	}
	for name := range obj {
		if !slices.Contains(required, name) && !slices.Contains(optional, name) {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return nil, invalidSpec("%s: unknown fields [%s]", where, strings.Join(unknown, ", "))
	}
	return obj, nil
}

// integer accepts a JSON number written as an integer: not 1.5, 1e2 or true.
func integer(v any) (int64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := strconv.ParseInt(n.String(), 10, 64)
	return i, err == nil
}

func positiveNumber(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := strconv.ParseFloat(n.String(), 64)
	return f, err == nil && !math.IsInf(f, 0) && !math.IsNaN(f) && f > 0
}
