package domain

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var fixedNow = time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)

const baseSpec = `{
	"job_id": "demo-001",
	"workload": {"entrypoint": "ticker", "args": {"interval_ms": 250}},
	"replicas": 2,
	"resources": {"cpu": 1},
	"placement": {"node_label": "zone-a"}
}`

// specWith returns the base spec with some top-level fields replaced. A value
// of nil removes the field; a json.Number is written as is.
func specWith(t *testing.T, changes map[string]any) []byte {
	t.Helper()
	var spec map[string]any
	if err := json.Unmarshal([]byte(baseSpec), &spec); err != nil {
		t.Fatal(err)
	}
	for k, v := range changes {
		if v == nil {
			delete(spec, k)
		} else {
			spec[k] = v
		}
	}
	data, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func tickerSpec(jobID string, replicas int) []byte {
	return []byte(`{"job_id":"` + jobID + `","workload":{"entrypoint":"ticker","args":{"interval_ms":50}},` +
		`"replicas":` + strconv.Itoa(replicas) + `,"resources":{"cpu":1}}`)
}

// fixture is one leader: a state, the domain with its memory, a manual
// monotonic clock and the events it emitted.
type fixture struct {
	t      *testing.T
	o      *Orchestrator
	st     *State
	now    time.Duration
	events []Event
}

func newFixture(t *testing.T, cfg Config) *fixture {
	t.Helper()
	f := &fixture{t: t, st: NewState()}
	o, err := New(cfg, func(e Event) { f.events = append(f.events, e) })
	if err != nil {
		t.Fatal(err)
	}
	f.o = o
	return f
}

func (f *fixture) at(d time.Duration) { f.now = d }

func (f *fixture) submit(spec []byte) string {
	f.t.Helper()
	id, err := f.o.SubmitJob(f.st, spec)
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *fixture) setReplicas(jobID string, n int) int {
	f.t.Helper()
	got, err := f.o.SetReplicas(f.st, jobID, json.RawMessage(strconv.Itoa(n)))
	if err != nil {
		f.t.Fatal(err)
	}
	return got
}

func (f *fixture) reconcile(jobID string) Actions {
	f.t.Helper()
	act, err := f.o.Reconcile(f.st, jobID, f.now)
	if err != nil {
		f.t.Fatal(err)
	}
	return act
}

func (f *fixture) healthy(ids ...string) {
	for _, id := range ids {
		f.o.ReportHealthy(f.st, id, f.now)
	}
}

func (f *fixture) death(ids ...string) {
	for _, id := range ids {
		f.o.ReportDeath(f.st, id, f.now)
	}
}

// run is a fake agent: every new attempt is placed, starts and answers, and
// every kill is confirmed.
func (f *fixture) run(act Actions) {
	for _, id := range act.Start {
		f.o.Assign(f.st, id, "node-A", 1)
		f.healthy(id)
	}
	f.death(act.Kill...)
}

func (f *fixture) view(jobID string) JobView {
	f.t.Helper()
	v, err := f.o.GetJob(f.st, jobID, nil, fixedNow)
	if err != nil {
		f.t.Fatal(err)
	}
	return v
}

func (f *fixture) states(jobID string) []InstanceState {
	var out []InstanceState
	for _, in := range f.view(jobID).Instances {
		out = append(out, in.State)
	}
	return out
}

func (f *fixture) named(name string) []Event {
	var out []Event
	for _, e := range f.events {
		if e.Name == name {
			out = append(out, e)
		}
	}
	return out
}

// requested lists (instance, reason, replaces) of every attempt created.
func (f *fixture) requested() [][3]string {
	var out [][3]string
	for _, e := range f.named("instance_requested") {
		replaces, _ := e.Fields["replaces"].(string)
		out = append(out, [3]string{e.Fields["instance_id"].(string), e.Fields["reason"].(string), replaces})
	}
	return out
}

func wantCode(t *testing.T, err error, code ErrorCode) {
	t.Helper()
	if got := CodeOf(err); got != code {
		t.Fatalf("error = %v, want %s", err, code)
	}
}

func wantStates(t *testing.T, got []InstanceState, want ...InstanceState) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("states = %v, want %v", got, want)
	}
}

func wantActions(t *testing.T, got Actions, start, kill []string) {
	t.Helper()
	if !slices.Equal(got.Start, start) || !slices.Equal(got.Kill, kill) {
		t.Fatalf("actions = start %v kill %v, want start %v kill %v", got.Start, got.Kill, start, kill)
	}
}

func ids(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, " ")
}
