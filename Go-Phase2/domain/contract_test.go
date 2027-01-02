package domain

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// --- Submit and query ----------------------------------------------------------

func TestSubmitReturnsJobIDAndQueryShowsGoalWithoutInstances(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	if id := f.submit([]byte(baseSpec)); id != "demo-001" {
		t.Fatalf("job id = %q", id)
	}
	got, err := json.Marshal(f.view("demo-001"))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"job_id":"demo-001","desired_replicas":2,` +
		`"observed":{"running":0,"pending":0,"unknown":0,"stopping":0},` +
		`"instances":[],"observed_at":"2026-10-18T12:00:00.000Z"}`
	if string(got) != want {
		t.Fatalf("get_job = %s\nwant      %s", got, want)
	}
}

func TestPlacementIsOptional(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	if id := f.submit(specWith(t, map[string]any{"placement": nil})); id != "demo-001" {
		t.Fatalf("job id = %q", id)
	}
}

func TestZeroReplicasIsAValidGoal(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit(specWith(t, map[string]any{"replicas": 0}))
	if d := f.view("demo-001").Desired; d != 0 {
		t.Fatalf("desired = %d", d)
	}
}

func TestFractionalCPUIsAccepted(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit(specWith(t, map[string]any{"resources": map[string]any{"cpu": 0.5}}))
}

func TestUnknownJobIsJobNotFound(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	_, err := f.o.GetJob(f.st, "missing", nil, fixedNow)
	wantCode(t, err, JobNotFound)
}

// --- Repeated submit -----------------------------------------------------------

func TestSameIDAndSameSpecReturnsSameJob(t *testing.T) {
	// Lost-response case: the client retries with the same spec.
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	if id := f.submit([]byte(baseSpec)); id != "demo-001" {
		t.Fatalf("job id = %q", id)
	}
	if n := len(f.named("job_submitted")); n != 1 {
		t.Fatalf("job_submitted events = %d", n)
	}
}

func TestSameIDWithDifferentSpecIsRejected(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	_, err := f.o.SubmitJob(f.st, specWith(t, map[string]any{"replicas": 3}))
	wantCode(t, err, JobAlreadyExists)
	if d := f.view("demo-001").Desired; d != 2 {
		t.Fatalf("desired = %d", d)
	}
}

func TestADifferentWorkloadArgumentIsADifferentSpec(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	changed := specWith(t, map[string]any{"workload": map[string]any{
		"entrypoint": "ticker", "args": map[string]any{"interval_ms": 999}}})
	_, err := f.o.SubmitJob(f.st, changed)
	wantCode(t, err, JobAlreadyExists)
}

// --- Invalid spec --------------------------------------------------------------

func TestEachInvalidSpecIsRejectedAndRegistersNothing(t *testing.T) {
	ticker := func(args map[string]any) map[string]any {
		return map[string]any{"entrypoint": "ticker", "args": args}
	}
	cases := map[string][]byte{
		"not JSON":            []byte(`{"job_id":`),
		"trailing data":       []byte(baseSpec + ` {}`),
		"not an object":       []byte(`["demo-001"]`),
		"missing job_id":      specWith(t, map[string]any{"job_id": nil}),
		"empty job_id":        specWith(t, map[string]any{"job_id": ""}),
		"job_id with slash":   specWith(t, map[string]any{"job_id": "a/b"}),
		"unknown field":       specWith(t, map[string]any{"priority": 1}),
		"unknown workload":    specWith(t, map[string]any{"workload": map[string]any{"entrypoint": "rm -rf", "args": map[string]any{}}}),
		"zero interval":       specWith(t, map[string]any{"workload": ticker(map[string]any{"interval_ms": 0})}),
		"boolean interval":    specWith(t, map[string]any{"workload": ticker(map[string]any{"interval_ms": true})}),
		"negative replicas":   specWith(t, map[string]any{"replicas": -1}),
		"fractional replicas": specWith(t, map[string]any{"replicas": json.Number("1.5")}),
		"exponent replicas":   specWith(t, map[string]any{"replicas": json.Number("1e2")}),
		"boolean replicas":    specWith(t, map[string]any{"replicas": true}),
		"zero cpu":            specWith(t, map[string]any{"resources": map[string]any{"cpu": 0}}),
		"infinite cpu":        specWith(t, map[string]any{"resources": map[string]any{"cpu": json.Number("1e400")}}),
		"unsupported memory":  specWith(t, map[string]any{"resources": map[string]any{"cpu": 1, "memory_mb": 128}}),
		"empty label":         specWith(t, map[string]any{"placement": map[string]any{"node_label": ""}}),
	}
	for name, spec := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, DefaultConfig())
			_, err := f.o.SubmitJob(f.st, spec)
			wantCode(t, err, InvalidSpec)
			if len(f.events) != 0 || len(f.st.Jobs) != 0 {
				t.Fatalf("registered something: %d events, %d jobs", len(f.events), len(f.st.Jobs))
			}
		})
	}
}

// --- Instance correlation ------------------------------------------------------

func correlationFixture(t *testing.T) *fixture {
	f := newFixture(t, DefaultConfig())
	f.at(5)
	f.submit([]byte(baseSpec))
	return f
}

func TestAttemptsGetDistinctIDsAndStartPending(t *testing.T) {
	f := correlationFixture(t)
	wantActions(t, f.reconcile("demo-001"), ids("demo-001/1 demo-001/2"), nil)
	if p := f.view("demo-001").Observed.Pending; p != 2 {
		t.Fatalf("pending = %d", p)
	}
	wantStates(t, f.states("demo-001"), Pending, Pending)
}

func TestHealthReportLinksAttemptToProcessAndNode(t *testing.T) {
	f := correlationFixture(t)
	id := f.reconcile("demo-001").Start[0]
	f.o.Assign(f.st, id, "node-A", 1)
	f.healthy(id)
	live := func(string) (int, uint64, bool) { return 1234, 7, true }

	v, err := f.o.GetJob(f.st, "demo-001", live, fixedNow)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(v.Instances[0])
	want := `{"instance_id":"demo-001/1","state":"RUNNING","pid":1234,"node_id":"node-A","progress":7}`
	if string(got) != want {
		t.Fatalf("instance = %s\nwant       %s", got, want)
	}
	observed := f.named("instance_observed")
	wantEvent := Event{Name: "instance_observed", Fields: map[string]any{
		"job_id": "demo-001", "instance_id": "demo-001/1", "from_state": "PENDING", "state": "RUNNING"}}
	if len(observed) != 1 || !reflect.DeepEqual(observed[0], wantEvent) {
		t.Fatalf("observed events = %v", observed)
	}
}

func TestRepeatingTheSameReportAddsNoEvent(t *testing.T) {
	f := correlationFixture(t)
	id := f.reconcile("demo-001").Start[0]
	f.healthy(id)
	before := len(f.events)
	f.healthy(id)
	if len(f.events) != before {
		t.Fatalf("events grew from %d to %d", before, len(f.events))
	}
}

func TestFinishedAttemptsStayListedButAreNotCounted(t *testing.T) {
	f := correlationFixture(t)
	act := f.reconcile("demo-001")
	failed, replacement := act.Start[0], act.Start[1]
	f.death(failed)
	v := f.view("demo-001")
	if len(v.Instances) != 2 || v.Instances[0].InstanceID != failed || v.Instances[1].InstanceID != replacement {
		t.Fatalf("instances = %v", v.Instances)
	}
	if v.Observed != (Observed{Pending: 1}) {
		t.Fatalf("observed = %+v", v.Observed)
	}
	if got := ActiveInstances(f.st, "demo-001"); !reflect.DeepEqual(got, []string{replacement}) {
		t.Fatalf("active = %v", got)
	}
}

func TestAttemptNumbersArePerJob(t *testing.T) {
	f := correlationFixture(t)
	f.submit(specWith(t, map[string]any{"job_id": "demo-002", "replicas": 1}))
	f.reconcile("demo-001")
	wantActions(t, f.reconcile("demo-002"), ids("demo-002/1"), nil)
}

func TestReconcilingUnknownJobIsJobNotFound(t *testing.T) {
	f := correlationFixture(t)
	_, err := f.o.Reconcile(f.st, "missing", f.now)
	wantCode(t, err, JobNotFound)
}

func TestEventsComeInOrderAndEncodeAsJSON(t *testing.T) {
	f := correlationFixture(t)
	f.setReplicas("demo-001", 1)
	f.reconcile("demo-001")
	var names []string
	for _, e := range f.events {
		if _, err := json.Marshal(e.Fields); err != nil {
			t.Fatalf("event %s does not encode: %v", e.Name, err)
		}
		names = append(names, e.Name)
	}
	if want := "job_submitted replicas_set instance_requested"; strings.Join(names, " ") != want {
		t.Fatalf("events = %v", names)
	}
}

// --- Set replicas --------------------------------------------------------------

func TestSetsTheAbsoluteGoalAndReturnsIt(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	if n := f.setReplicas("demo-001", 3); n != 3 {
		t.Fatalf("returned %d", n)
	}
	if d := f.view("demo-001").Desired; d != 3 {
		t.Fatalf("desired = %d", d)
	}
}

func TestRepeatingTheSameValueChangesNothing(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	f.setReplicas("demo-001", 3)
	f.setReplicas("demo-001", 3)
	changes := f.named("replicas_set")
	if len(changes) != 1 || changes[0].Fields["from_replicas"] != 2 || changes[0].Fields["replicas"] != 3 {
		t.Fatalf("replicas_set events = %v", changes)
	}
}

func TestOnlyTheGoalChangesUntilTheNextReconcile(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	f.setReplicas("demo-001", 3)
	if n := len(f.view("demo-001").Instances); n != 0 {
		t.Fatalf("instances = %d", n)
	}
}

func TestResubmittingTheOriginalSpecKeepsTheNewGoal(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	f.setReplicas("demo-001", 5)
	if id := f.submit([]byte(baseSpec)); id != "demo-001" {
		t.Fatalf("job id = %q", id)
	}
	if d := f.view("demo-001").Desired; d != 5 {
		t.Fatalf("desired = %d", d)
	}
}

func TestStopJobSetsZeroAndTheJobCanBeScaledAgain(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	for range 2 {
		if n, err := f.o.StopJob(f.st, "demo-001"); err != nil || n != 0 {
			t.Fatalf("stop_job = %d, %v", n, err)
		}
	}
	if n := f.setReplicas("demo-001", 1); n != 1 {
		t.Fatalf("returned %d", n)
	}
}

func TestInvalidReplicaValuesAreRejected(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	f.submit([]byte(baseSpec))
	for _, value := range []string{`-1`, `1.5`, `true`, `"3"`, `null`, ``} {
		t.Run(value, func(t *testing.T) {
			_, err := f.o.SetReplicas(f.st, "demo-001", json.RawMessage(value))
			wantCode(t, err, InvalidArgument)
		})
	}
	if d := f.view("demo-001").Desired; d != 2 {
		t.Fatalf("desired = %d", d)
	}
}

func TestSetReplicasOnUnknownJobIsJobNotFound(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	_, err := f.o.SetReplicas(f.st, "missing", json.RawMessage("1"))
	wantCode(t, err, JobNotFound)
	_, err = f.o.StopJob(f.st, "missing")
	wantCode(t, err, JobNotFound)
}

// --- Reconcile -----------------------------------------------------------------

func reconcileFixture(t *testing.T) *fixture {
	cfg := DefaultConfig()
	cfg.MaxMissed = 3
	f := newFixture(t, cfg)
	f.submit(specWith(t, map[string]any{"replicas": 1}))
	return f
}

func TestSequence1310ConvergesWithoutLeftovers(t *testing.T) {
	f := reconcileFixture(t)
	running := func() int { return f.view("demo-001").Observed.Running }

	f.run(f.reconcile("demo-001"))
	if running() != 1 {
		t.Fatalf("running = %d, want 1", running())
	}
	f.setReplicas("demo-001", 3)
	f.run(f.reconcile("demo-001"))
	if running() != 3 {
		t.Fatalf("running = %d, want 3", running())
	}
	f.setReplicas("demo-001", 1)
	f.run(f.reconcile("demo-001"))
	if running() != 1 {
		t.Fatalf("running = %d, want 1", running())
	}
	f.o.StopJob(f.st, "demo-001")
	f.run(f.reconcile("demo-001"))
	if active := ActiveInstances(f.st, "demo-001"); len(active) != 0 {
		t.Fatalf("active = %v", active)
	}
	wantStates(t, f.states("demo-001"), Stopped, Stopped, Stopped)
	wantActions(t, f.reconcile("demo-001"), nil, nil)
}

func TestPendingAttemptsAreNotDuplicated(t *testing.T) {
	// Not enough capacity: the attempt stays PENDING across many passes.
	f := reconcileFixture(t)
	id := f.reconcile("demo-001").Start[0]
	for range 5 {
		f.o.ReportUnresponsive(f.st, id, 1)
		wantActions(t, f.reconcile("demo-001"), nil, nil)
	}
	wantStates(t, f.states("demo-001"), Pending)
}

func TestScaleDownStopsPendingBeforeRunningAndNewestFirst(t *testing.T) {
	f := reconcileFixture(t)
	f.setReplicas("demo-001", 3)
	act := f.reconcile("demo-001")
	old, middle, newest := act.Start[0], act.Start[1], act.Start[2]
	f.healthy(old, middle) // newest is still PENDING
	f.setReplicas("demo-001", 1)
	wantActions(t, f.reconcile("demo-001"), nil, []string{newest, middle})
	wantStates(t, f.states("demo-001"), Running, Stopping, Stopping)
}

func TestDeathAfterRequestedStopIsStoppedNotFailed(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	f.o.StopJob(f.st, "demo-001")
	kill := f.reconcile("demo-001").Kill
	f.death(kill...)
	wantStates(t, f.states("demo-001"), Stopped)
	wantActions(t, f.reconcile("demo-001"), nil, nil)
}

func TestUnexpectedDeathIsReplacedWithANewAttempt(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	f.death("demo-001/1")
	wantActions(t, f.reconcile("demo-001"), ids("demo-001/2"), nil)
	wantStates(t, f.states("demo-001"), Failed, Pending)
}

func TestWithZeroGoalALostAttemptIsNotReplaced(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	f.setReplicas("demo-001", 0)
	f.death("demo-001/1")
	wantActions(t, f.reconcile("demo-001"), nil, nil)
}

// After K missed probes the attempt is given up and killed. Killing is not
// reliable when the process is on another node, so its replacement waits
// until the death of its process is confirmed.
func TestUnknownCountsUntilKMissedProbesThenIsKilledAndReplacedAfterItsDeath(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	for missed := 1; missed <= 2; missed++ {
		f.o.ReportUnresponsive(f.st, "demo-001/1", missed)
		wantActions(t, f.reconcile("demo-001"), nil, nil)
	}
	wantStates(t, f.states("demo-001"), Unknown)

	f.o.ReportUnresponsive(f.st, "demo-001/1", 3) // third missed probe
	wantActions(t, f.reconcile("demo-001"), nil, ids("demo-001/1"))
	wantStates(t, f.states("demo-001"), Failed)

	f.death("demo-001/1")
	wantActions(t, f.reconcile("demo-001"), ids("demo-001/2"), nil)
	wantStates(t, f.states("demo-001"), Failed, Pending)
}

func TestAnsweringAgainClearsUncertainty(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	f.o.ReportUnresponsive(f.st, "demo-001/1", 1)
	f.o.ReportUnresponsive(f.st, "demo-001/1", 2)
	f.healthy("demo-001/1")
	f.o.ReportUnresponsive(f.st, "demo-001/1", 1)
	f.o.ReportUnresponsive(f.st, "demo-001/1", 2)
	wantActions(t, f.reconcile("demo-001"), nil, nil)
	wantStates(t, f.states("demo-001"), Unknown)
}

func TestLateAnswerDoesNotReviveAGivenUpAttempt(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	f.o.ReportUnresponsive(f.st, "demo-001/1", 3)
	f.reconcile("demo-001")
	f.healthy("demo-001/1")
	wantStates(t, f.states("demo-001"), Failed)
	if len(f.named("stale_report_ignored")) != 1 {
		t.Fatal("no stale_report_ignored event")
	}
}

func TestIllegalTransitionIsADomainBug(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	f.death("demo-001/1")
	defer func() {
		if recover() == nil {
			t.Fatal("FAILED -> RUNNING did not panic")
		}
	}()
	f.st.Instance("demo-001/1").move(Running)
}

// --- Attempt identity ----------------------------------------------------------

func identityFixture(t *testing.T) *fixture {
	cfg := DefaultConfig()
	cfg.MaxMissed = 2
	f := newFixture(t, cfg)
	f.submit(tickerSpec("job", 2))
	return f
}

func TestFirstAttemptsAreInitialAndLaterOnesScaleUp(t *testing.T) {
	f := identityFixture(t)
	f.healthy(f.reconcile("job").Start...)
	f.setReplicas("job", 3)
	f.reconcile("job")
	want := [][3]string{{"job/1", "initial", ""}, {"job/2", "initial", ""}, {"job/3", "scale_up", ""}}
	if got := f.requested(); !reflect.DeepEqual(got, want) {
		t.Fatalf("requested = %v", got)
	}
}

func TestAFailedAttemptIsReplacedByName(t *testing.T) {
	f := identityFixture(t)
	f.healthy(f.reconcile("job").Start...)
	f.death("job/1")
	f.reconcile("job")
	if got := f.requested(); got[len(got)-1] != [3]string{"job/3", "replacement", "job/1"} {
		t.Fatalf("requested = %v", got)
	}
}

func TestAnAttemptGivenUpAfterMissedProbesIsReplacedByName(t *testing.T) {
	f := identityFixture(t)
	f.healthy(f.reconcile("job").Start...)
	f.o.ReportUnresponsive(f.st, "job/2", 2)
	f.reconcile("job")
	f.death("job/2")
	f.reconcile("job")
	if got := f.requested(); got[len(got)-1] != [3]string{"job/3", "replacement", "job/2"} {
		t.Fatalf("requested = %v", got)
	}
}

func TestAFailureNoLongerNeededIsNotReplacedLater(t *testing.T) {
	f := identityFixture(t)
	f.healthy(f.reconcile("job").Start...)
	f.death("job/1")
	f.setReplicas("job", 1)
	f.reconcile("job") // one attempt still covers the goal
	f.setReplicas("job", 2)
	f.reconcile("job")
	if got := f.requested(); got[len(got)-1] != [3]string{"job/3", "scale_up", ""} {
		t.Fatalf("requested = %v", got)
	}
}

func TestAStoppedAttemptIsNotAFailureToReplace(t *testing.T) {
	f := identityFixture(t)
	f.healthy(f.reconcile("job").Start...)
	f.setReplicas("job", 1)
	f.death(f.reconcile("job").Kill...)
	f.setReplicas("job", 2)
	f.reconcile("job")
	if got := f.requested(); got[len(got)-1] != [3]string{"job/3", "scale_up", ""} {
		t.Fatalf("requested = %v", got)
	}
}
