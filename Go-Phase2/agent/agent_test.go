package agent

import (
	"testing"
	"time"
)

const ms = time.Millisecond

func newTestAgent(t *testing.T) *Agent {
	t.Helper()
	a, err := New(DefaultConfig("agent-1", 2, []string{"zone-a"}, 5), 7, 0)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// registered returns an agent with incarnation 1 seen in term 1.
func registered(t *testing.T) *Agent {
	t.Helper()
	a := newTestAgent(t)
	acts := a.Tick(0)
	if len(acts) != 1 {
		t.Fatalf("expected one registration, got %v", acts)
	}
	if _, ok := acts[0].(SendRegister); !ok {
		t.Fatalf("expected SendRegister, got %T", acts[0])
	}
	a.OnRegisterResponse(10*ms, RegisterResponse{Term: 1, BootID: 7, Incarnation: 1})
	if a.Incarnation() != 1 {
		t.Fatal("not registered")
	}
	return a
}

// beat makes the agent send a heartbeat at now and returns its seq.
func beat(t *testing.T, a *Agent, now time.Duration) uint64 {
	t.Helper()
	return beatReq(t, a, now).Seq
}

func beatReq(t *testing.T, a *Agent, now time.Duration) HeartbeatRequest {
	t.Helper()
	for _, act := range a.Tick(now) {
		if hb, ok := act.(SendHeartbeat); ok {
			return hb.Req
		}
	}
	t.Fatalf("no heartbeat at %v", now)
	return HeartbeatRequest{}
}

func firstReport(t *testing.T, req HeartbeatRequest) InstanceReport {
	t.Helper()
	if len(req.Instances) == 0 {
		t.Fatalf("heartbeat %d has no instances", req.Seq)
	}
	return req.Instances[0]
}

func starts(acts []Action) []string {
	var ids []string
	for _, act := range acts {
		if s, ok := act.(StartProcess); ok {
			ids = append(ids, s.InstanceID)
		}
	}
	return ids
}

func kills(acts []Action) []string {
	var ids []string
	for _, act := range acts {
		if k, ok := act.(KillProcess); ok {
			ids = append(ids, k.InstanceID)
		}
	}
	return ids
}

func list(ids ...string) []Assignment {
	var out []Assignment
	for _, id := range ids {
		out = append(out, Assignment{InstanceID: id, IntervalMs: 250, CPU: 1})
	}
	return out
}

func TestLeaseCountsFromSending(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 100*ms)
	// The answer arrives 2 s later: the lease still ends 8 s after sending.
	a.OnHeartbeatResponse(2100*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq})
	if got, want := a.LeaseUntil(), 100*ms+8*time.Second; got != want {
		t.Fatalf("lease until %v, want %v", got, want)
	}
}

func TestStartsOnlyWithLeaseAndOnce(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 100*ms)
	acts := a.OnHeartbeatResponse(150*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1")})
	if got := starts(acts); len(got) != 1 || got[0] != "job/1" {
		t.Fatalf("starts %v", got)
	}
	a.OnProcessExit(200*ms, "job/1")
	seq = beat(t, a, 600*ms)
	acts = a.OnHeartbeatResponse(650*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1")})
	if got := starts(acts); len(got) != 0 {
		t.Fatalf("an attempt that ended was started again: %v", got)
	}
}

func TestKillsWhatIsNotListed(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 100*ms)
	a.OnHeartbeatResponse(150*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1", "job/2")})
	seq = beat(t, a, 600*ms)
	acts := a.OnHeartbeatResponse(650*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/2")})
	if got := kills(acts); len(got) != 1 || got[0] != "job/1" {
		t.Fatalf("kills %v", got)
	}
	// Asking is not confirming: job/1 is still running until it exits.
	if got := a.Running(); len(got) != 2 {
		t.Fatalf("running %v", got)
	}
}

func TestIgnoresOlderTermAndOlderList(t *testing.T) {
	a := registered(t)
	s1 := beat(t, a, 100*ms)
	s2 := beat(t, a, 600*ms)
	a.OnHeartbeatResponse(700*ms, HeartbeatResponse{Term: 2, Incarnation: 1, RenewedSeq: s1, Assigned: list("job/1")})
	// An answer from the replaced leader of term 1 renews nothing, even when
	// it answers a newer heartbeat, which would otherwise extend the lease.
	before := a.LeaseUntil()
	acts := a.OnHeartbeatResponse(750*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: s2})
	if len(acts) != 0 || a.LeaseUntil() != before {
		t.Fatal("an answer from an older term was applied")
	}
	// An older list of the same term renews but does not undo the newer one.
	s3 := beat(t, a, 1100*ms)
	s4 := beat(t, a, 1600*ms)
	a.OnHeartbeatResponse(1700*ms, HeartbeatResponse{Term: 2, Incarnation: 1, RenewedSeq: s4, Assigned: list("job/1")})
	acts = a.OnHeartbeatResponse(1750*ms, HeartbeatResponse{Term: 2, Incarnation: 1, RenewedSeq: s3})
	if got := kills(acts); len(got) != 0 {
		t.Fatalf("an older list killed %v", got)
	}
}

func TestKillsEverythingBeforeTheLeaseEnds(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 10*ms)
	a.OnHeartbeatResponse(50*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1")})
	// No more renewals. At L - m every process is killed, healthy or not.
	var killed []string
	for now := 100 * ms; now <= 8*time.Second; now += 50 * ms {
		acts := a.Tick(now)
		for _, act := range acts {
			if p, ok := act.(Probe); ok {
				a.OnProbeAnswer(now, p.InstanceID, p.ProbeID, 42, 1)
			}
		}
		killed = append(killed, kills(acts)...)
		if len(killed) > 0 {
			if now < 10*ms+7500*ms {
				t.Fatalf("killed at %v, before L - m", now)
			}
			break
		}
	}
	if len(killed) != 1 || killed[0] != "job/1" {
		t.Fatalf("killed %v", killed)
	}
	a.OnProcessExit(7600*ms, "job/1")
	hb := firstReport(t, beatReq(t, a, 7600*ms))
	if hb.Status != Exited || hb.ExitReason != ExitLease {
		t.Fatalf("report %+v", hb)
	}
}

func TestNeverStartedButStoppedIsReportedOver(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 100*ms)
	acts := a.OnHeartbeatResponse(150*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Stop: []string{"job/3"}})
	if len(starts(acts)) != 0 {
		t.Fatal("a stopped attempt was started")
	}
	req := beatReq(t, a, 600*ms)
	seq = req.Seq
	if r := firstReport(t, req); r.InstanceID != "job/3" || r.Status != Exited {
		t.Fatalf("report %+v", r)
	}
	// Assigned later by a stale list: it must not start.
	acts = a.OnHeartbeatResponse(650*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/3")})
	if len(starts(acts)) != 0 {
		t.Fatal("an attempt reported over was started")
	}
}

func TestReregisterKillsAndForgets(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 100*ms)
	a.OnHeartbeatResponse(150*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1")})
	acts := a.OnReregister(200*ms, 1, 1)
	if got := kills(acts); len(got) != 1 {
		t.Fatalf("kills %v", got)
	}
	if a.Incarnation() != 0 || a.LeaseUntil() != 0 {
		t.Fatal("still registered or leased")
	}
	// An answer for the old incarnation is ignored.
	if acts := a.OnHeartbeatResponse(250*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1")}); len(acts) != 0 {
		t.Fatalf("answer for a retired incarnation applied: %v", acts)
	}
}

func TestProbesCountMissedAnswers(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 10*ms)
	a.OnHeartbeatResponse(20*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1")})
	var probe Probe
	for now := 30 * ms; ; now += 10 * ms {
		for _, act := range a.Tick(now) {
			if p, ok := act.(Probe); ok {
				probe = p
			}
		}
		if probe.ProbeID != 0 {
			a.OnProbeAnswer(now, "job/1", probe.ProbeID, 42, 3)
			break
		}
	}
	// The process stops answering: probes time out after 2 s each.
	var last HeartbeatRequest
	for now := 600 * ms; now <= 5100*ms; now += 100 * ms {
		for _, act := range a.Tick(now) {
			if hb, ok := act.(SendHeartbeat); ok {
				last = hb.Req
			}
		}
	}
	if r := firstReport(t, last); r.Status != Unanswered || r.Missed != 2 {
		t.Fatalf("report %+v", r)
	}
}

// runUnanswered renews the lease and lets every probe of job/1 time out until
// the agent kills it, and returns that moment, or 0 if it never does. The
// probe numbered answer (from 1), if any, is answered.
func runUnanswered(t *testing.T, a *Agent, until time.Duration, answer int) time.Duration {
	t.Helper()
	seen := 0
	for now := 10 * ms; now <= until; now += 10 * ms {
		for _, act := range a.Tick(now) {
			switch x := act.(type) {
			case SendHeartbeat:
				a.OnHeartbeatResponse(now, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: x.Req.Seq, Assigned: list("job/1")})
			case Probe:
				if seen++; seen == answer {
					a.OnProbeAnswer(now, "job/1", x.ProbeID, 42, 1)
				}
			case KillProcess:
				return now
			}
		}
	}
	return 0
}

// A process that hangs before its first answer would stay PENDING forever,
// since a missed probe does not count there: the agent kills it after K
// missed probes and reports its confirmed end.
func TestKillsProcessThatNeverAnswers(t *testing.T) {
	a := registered(t)
	at := runUnanswered(t, a, 20*time.Second, 0)
	// Started at 10 ms, first probe 0.5 s later, then K = 3 probes of 2 s.
	if at < 6500*ms || at > 6600*ms {
		t.Fatalf("killed at %v", at)
	}
	// Asking is not confirming: it is not over until its exit is seen.
	if r := firstReport(t, beatReq(t, a, at+500*ms)); r.Status != Starting {
		t.Fatalf("report before the exit: %+v", r)
	}
	a.OnProcessExit(at+600*ms, "job/1")
	if r := firstReport(t, beatReq(t, a, at+600*ms)); r.Status != Exited || r.ExitReason != ExitNoAnswer {
		t.Fatalf("report after the exit: %+v", r)
	}
}

// Once a process has answered, giving it up is the leader's decision.
func TestProcessThatAnsweredIsNotKilledByTheAgent(t *testing.T) {
	for _, answer := range []int{1, 3} {
		if at := runUnanswered(t, registered(t), 30*time.Second, answer); at != 0 {
			t.Fatalf("answered probe %d, killed at %v", answer, at)
		}
	}
}

// A process ordered to die keeps its own deadline: renewals extend only the
// processes the agent still wants. Here the kill of job/1, from the retired
// incarnation, has not taken effect when the new incarnation gets its lease.
func TestRenewalSkipsProcessesBeingKilled(t *testing.T) {
	a := registered(t)
	seq := beat(t, a, 100*ms)
	a.OnHeartbeatResponse(150*ms, HeartbeatResponse{Term: 1, Incarnation: 1, RenewedSeq: seq, Assigned: list("job/1")})
	if got := kills(a.OnReregister(200*ms, 1, 1)); len(got) != 1 || got[0] != "job/1" {
		t.Fatalf("kills %v", got)
	}
	a.Tick(250 * ms)
	a.OnRegisterResponse(300*ms, RegisterResponse{Term: 1, BootID: 7, Incarnation: 2})
	seq = beat(t, a, 300*ms)
	acts := a.OnHeartbeatResponse(350*ms, HeartbeatResponse{Term: 1, Incarnation: 2, RenewedSeq: seq, Assigned: list("job/2")})
	if a.LeaseUntil() == 0 {
		t.Fatal("not renewed")
	}
	for _, act := range acts {
		if sl, ok := act.(SetLease); ok && sl.InstanceID == "job/1" {
			t.Fatalf("the deadline of a process being killed was extended: %+v", sl)
		}
	}
	// The same holds inside one incarnation: job/2 is ordered to stop and
	// a later renewal leaves its deadline alone.
	seq = beat(t, a, 800*ms)
	if got := kills(a.OnHeartbeatResponse(850*ms, HeartbeatResponse{Term: 1, Incarnation: 2, RenewedSeq: seq})); len(got) != 1 || got[0] != "job/2" {
		t.Fatalf("kills %v", got)
	}
	seq = beat(t, a, 1300*ms)
	for _, act := range a.OnHeartbeatResponse(1350*ms, HeartbeatResponse{Term: 1, Incarnation: 2, RenewedSeq: seq}) {
		if _, ok := act.(SetLease); ok {
			t.Fatalf("a renewal extended a process being killed: %+v", act)
		}
	}
}

// A 410 for an earlier incarnation can arrive after the agent registered
// again: it answers a heartbeat that was still in flight. It must not retire
// the new incarnation.
func TestLate410ForEarlierIncarnationIsIgnored(t *testing.T) {
	a := registered(t)
	beat(t, a, 100*ms)
	a.OnReregister(150*ms, 1, 1)
	a.Tick(200 * ms)
	a.OnRegisterResponse(250*ms, RegisterResponse{Term: 1, BootID: 7, Incarnation: 2})
	seq := beat(t, a, 250*ms)
	a.OnHeartbeatResponse(300*ms, HeartbeatResponse{Term: 1, Incarnation: 2, RenewedSeq: seq, Assigned: list("job/1")})
	if acts := a.OnReregister(350*ms, 1, 1); len(acts) != 0 {
		t.Fatalf("a late 410 for incarnation 1 acted: %v", acts)
	}
	if a.Incarnation() != 2 || a.LeaseUntil() == 0 {
		t.Fatalf("incarnation %d, lease %v after a late 410", a.Incarnation(), a.LeaseUntil())
	}
	if got := a.Running(); len(got) != 1 || got[0] != "job/1" {
		t.Fatalf("running %v", got)
	}
	// job/1 was started by incarnation 2 and must still not start twice.
	seq = beat(t, a, 800*ms)
	if got := starts(a.OnHeartbeatResponse(850*ms, HeartbeatResponse{Term: 1, Incarnation: 2, RenewedSeq: seq, Assigned: list("job/1")})); len(got) != 0 {
		t.Fatalf("started again: %v", got)
	}
}
