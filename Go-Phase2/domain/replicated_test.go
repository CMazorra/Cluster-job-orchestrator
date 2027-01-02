package domain

import (
	"bytes"
	"reflect"
	"testing"
	"time"
)

// Rules for a domain whose state is replicated and whose attempts run on
// agents in other nodes.

func TestApplyingTheSameUnansweredReportAgainCountsNoMoreProbes(t *testing.T) {
	// The leader translates the latest report of each agent on every cycle,
	// so the same report arrives many times.
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	for range 10 {
		f.o.ReportUnresponsive(f.st, "demo-001/1", 1)
		wantActions(t, f.reconcile("demo-001"), nil, nil)
	}
	wantStates(t, f.states("demo-001"), Unknown)
	if m := f.st.Instance("demo-001/1").MissedProbes; m != 1 {
		t.Fatalf("missed probes = %d", m)
	}
}

func TestAGivenUpAttemptHoldsItsSlotUntilItsDeathIsConfirmed(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	f.o.ReportUnresponsive(f.st, "demo-001/1", 3)
	wantActions(t, f.reconcile("demo-001"), nil, ids("demo-001/1"))
	for range 3 {
		wantActions(t, f.reconcile("demo-001"), nil, nil)
	}
	if in := f.st.Instance("demo-001/1"); in.State != Failed || in.Released || !in.HoldsProcess() {
		t.Fatalf("given-up attempt = %+v", in)
	}
	// Scaling down never stops it: it is no longer a replica, only a slot.
	f.setReplicas("demo-001", 0)
	wantActions(t, f.reconcile("demo-001"), nil, nil)
	f.setReplicas("demo-001", 1)

	f.death("demo-001/1")
	if in := f.st.Instance("demo-001/1"); !in.Released || in.HoldsProcess() {
		t.Fatalf("after its death = %+v", in)
	}
	wantActions(t, f.reconcile("demo-001"), ids("demo-001/2"), nil)
}

func TestASilentAgentMakesItsAttemptsUncertainWithoutCountingProbes(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	for range 5 {
		f.o.ReportSilent(f.st, "demo-001/1")
		wantActions(t, f.reconcile("demo-001"), nil, nil)
	}
	in := f.st.Instance("demo-001/1")
	if in.State != Unknown || in.MissedProbes != 0 {
		t.Fatalf("silent attempt = %+v", in)
	}
	f.healthy("demo-001/1")
	wantStates(t, f.states("demo-001"), Running)
}

func TestALostAgentReleasesEachOfItsAttempts(t *testing.T) {
	f := reconcileFixture(t)
	f.setReplicas("demo-001", 3)
	f.run(f.reconcile("demo-001"))
	f.o.ReportUnresponsive(f.st, "demo-001/1", 3)
	f.reconcile("demo-001")      // demo-001/1 given up, not released
	f.setReplicas("demo-001", 2) // the given-up attempt still holds a slot
	f.reconcile("demo-001")      // demo-001/3 STOPPING
	wantStates(t, f.states("demo-001"), Failed, Running, Stopping)

	for _, id := range []string{"demo-001/1", "demo-001/2", "demo-001/3"} {
		f.o.ReportAgentLost(f.st, id, f.now)
	}
	wantStates(t, f.states("demo-001"), Failed, Failed, Stopped)
	for _, id := range []string{"demo-001/1", "demo-001/2"} {
		if in := f.st.Instance(id); !in.Released {
			t.Fatalf("%s not released", id)
		}
	}
	if d := f.named("instance_decision"); d[len(d)-1].Fields["reason"] != "agent_lost" {
		t.Fatalf("last decision = %v", d[len(d)-1])
	}
	wantActions(t, f.reconcile("demo-001"), ids("demo-001/4 demo-001/5"), nil)
}

func TestReportsForAttemptsTheStateDoesNotHaveAreIgnored(t *testing.T) {
	f := reconcileFixture(t)
	f.run(f.reconcile("demo-001"))
	before := f.st.Encode()
	f.healthy("demo-001/99", "other/1", "no-slash")
	f.o.ReportUnresponsive(f.st, "demo-001/99", 3)
	f.o.ReportSilent(f.st, "demo-001/99")
	f.death("demo-001/99")
	f.o.ReportAgentLost(f.st, "demo-001/99", f.now)
	if !bytes.Equal(before, f.st.Encode()) {
		t.Fatal("a report for an unknown attempt changed the state")
	}
}

func TestOnlyTheNewestEndedAttemptsAreKeptAndIDsAreNeverReused(t *testing.T) {
	cfg := DefaultConfig()
	cfg.BackoffBase, cfg.KeepEnded = 0, 3
	f := newFixture(t, cfg)
	f.submit(tickerSpec("job", 1))
	for range 10 {
		f.run(f.reconcile("job"))
		f.death(ActiveInstances(f.st, "job")...)
	}
	f.reconcile("job")
	var got []string
	for _, in := range f.st.Jobs["job"].Instances {
		got = append(got, in.ID)
	}
	// job/10 failed and was just replaced by job/11; three ended ones remain.
	if want := ids("job/8 job/9 job/10 job/11"); !reflect.DeepEqual(got, want) {
		t.Fatalf("kept = %v, want %v", got, want)
	}
}

func TestAFailureWaitingForItsReplacementIsNotTrimmed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.KeepEnded = 0
	f := newFixture(t, cfg)
	f.submit(tickerSpec("job", 1))
	first := f.reconcile("job").Start[0]
	f.death(first)
	second := f.reconcile("job").Start[0]
	f.death(second) // second failure in a row: its replacement waits 1 s
	f.reconcile("job")
	if f.st.Instance(second) == nil {
		t.Fatal("the waiting failure was trimmed")
	}
	f.at(time.Second)
	started := f.reconcile("job").Start
	if len(started) != 1 || f.st.Instance(started[0]).FailuresInRow != 2 {
		t.Fatalf("replacement did not inherit the chain: %v", started)
	}
}

func TestTheStateSurvivesItsJSONFormUnchanged(t *testing.T) {
	f := reconcileFixture(t)
	f.setReplicas("demo-001", 3)
	f.run(f.reconcile("demo-001"))
	f.o.ReportUnresponsive(f.st, "demo-001/2", 3)
	f.reconcile("demo-001")
	f.death("demo-001/1")

	data := f.st.Encode()
	decoded, err := DecodeState(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, f.st) || !bytes.Equal(decoded.Encode(), data) {
		t.Fatalf("round trip changed the state:\n%s\n%s", data, decoded.Encode())
	}
	if !bytes.Equal(f.st.Clone().Encode(), data) {
		t.Fatal("clone differs")
	}
	if st, err := DecodeState(nil); err != nil || len(st.Jobs) != 0 {
		t.Fatalf("empty data = %v, %v", st, err)
	}
}

// A new leader does not know when the previous one saw a failure or a start.
// It starts both measures from its own first sight, which can only make a
// wait longer.
func TestANewLeaderRestartsWaitsAndNeverShortensThem(t *testing.T) {
	old := backoffFixture(t)
	first := old.startHealthy(1)[0]
	old.at(30 * time.Second)
	old.death(first)
	second := old.reconcile("job").Start[0]
	old.death(second) // replacement waits 1 s on the old leader, until 31 s

	leader := backoffFixture(t)
	leader.st = old.st.Clone()
	leader.at(5 * time.Second) // its own monotonic clock
	if n := len(leader.reconcile("job").Start); n != 0 {
		t.Fatalf("new leader replaced at once: %d", n)
	}
	leader.at(5900 * time.Millisecond)
	if n := len(leader.reconcile("job").Start); n != 0 {
		t.Fatalf("new leader shortened the wait: %d", n)
	}
	leader.at(6 * time.Second)
	if n := len(leader.reconcile("job").Start); n != 1 {
		t.Fatalf("new leader never replaced: %d", n)
	}
}

func TestANewLeaderDoesNotCountARunItDidNotSeeAsStable(t *testing.T) {
	old := backoffFixture(t)
	old.startHealthy(1)
	old.at(30 * time.Second)
	old.death("job/1")
	second := old.reconcile("job").Start[0]
	old.healthy(second)

	leader := backoffFixture(t)
	leader.st = old.st.Clone()
	leader.at(100 * time.Second)
	leader.death(second) // ran 70 s by the old clock, but this leader never saw it
	if in := leader.st.Instance(second); in.FailuresInRow != 2 {
		t.Fatalf("failures in row = %d, want 2", in.FailuresInRow)
	}
}

func TestAnAttemptIsPlacedOnlyOnceAndOnlyWhilePending(t *testing.T) {
	f := reconcileFixture(t)
	id := f.reconcile("demo-001").Start[0]
	if !f.o.Assign(f.st, id, "agent-1", 4) {
		t.Fatal("first placement refused")
	}
	if f.o.Assign(f.st, id, "agent-2", 5) {
		t.Fatal("placed twice")
	}
	f.healthy(id)
	if in := f.st.Instance(id); in.AgentID != "agent-1" || in.Incarnation != 4 {
		t.Fatalf("placement = %+v", in)
	}
	if f.o.Assign(f.st, "demo-001/99", "agent-1", 4) {
		t.Fatal("placed an unknown attempt")
	}
	// Without a live report, pid and progress are unknown, but the node is not.
	v := f.view("demo-001")
	if v.Instances[0].PID != nil || v.Instances[0].Progress != nil || *v.Instances[0].NodeID != "agent-1" {
		t.Fatalf("view = %+v", v.Instances[0])
	}
}

func TestInvalidConfigIsRejected(t *testing.T) {
	bad := []func(*Config){
		func(c *Config) { c.MaxMissed = 0 },
		func(c *Config) { c.BackoffBase = -1 },
		func(c *Config) { c.BackoffMax = c.BackoffBase - 1 },
		func(c *Config) { c.StableAfter = -1 },
		func(c *Config) { c.KeepEnded = -1 },
	}
	for i, change := range bad {
		cfg := DefaultConfig()
		change(&cfg)
		if _, err := New(cfg, nil); err == nil {
			t.Fatalf("case %d accepted", i)
		}
	}
}
