package sim

import (
	"flag"
	"strings"
	"testing"
	"time"
)

var seeds = flag.Int("seeds", 200, "number of seeds for the randomized runs")

func TestDeterministic(t *testing.T) {
	a, b := Run(DefaultOptions(42)), Run(DefaultOptions(42))
	if a.Stats != b.Stats || strings.Join(a.Violations, "\n") != strings.Join(b.Violations, "\n") {
		t.Fatalf("same seed gave different runs:\n%+v\n%+v", a.Stats, b.Stats)
	}
}

func TestInvariantsHoldUnderFaults(t *testing.T) {
	runSeeds(t, DefaultOptions)
}

// Fast restarts make a replica come back within the same election, which is
// when a vote or a term that was not saved would be forgotten.
func TestInvariantsHoldUnderFastRestarts(t *testing.T) {
	runSeeds(t, FastRestartOptions)
}

func runSeeds(t *testing.T, options func(uint64) Options) {
	t.Helper()
	var total Stats
	for seed := uint64(1); seed <= uint64(*seeds); seed++ {
		res := Run(options(seed))
		if len(res.Violations) > 0 {
			t.Fatalf("seed %d:\n%s", seed, strings.Join(res.Violations, "\n"))
		}
		st := res.Stats
		total.Messages += st.Messages
		total.Dropped += st.Dropped
		total.Duplicated += st.Duplicated
		total.Crashes += st.Crashes
		total.Partitions += st.Partitions
		total.Terms += st.Terms
		total.CommittedLast += st.CommittedLast
		total.Acked += st.Acked
		total.Reads += st.Reads
		total.Superseded += st.Superseded
		total.Unavailable += st.Unavailable
		total.SessionsOpened += st.SessionsOpened
	}
	t.Logf("%d seeds: %+v", *seeds, total)
	if total.Acked == 0 || total.Reads == 0 || total.Crashes == 0 || total.Partitions == 0 {
		t.Fatal("runs did not exercise writes, reads, crashes and partitions")
	}
}

// A checker that never fails proves nothing. Reinitializing disks after a
// crash breaks the disk assumption, which must lose accepted changes.
func TestCheckerCatchesReinitializedDisks(t *testing.T) {
	for seed := uint64(1); seed <= 50; seed++ {
		opt := DefaultOptions(seed)
		opt.ReinitDisks = true
		opt.CrashRate = 0.2
		if res := Run(opt); len(res.Violations) > 0 {
			t.Logf("seed %d caught: %s", seed, res.Violations[0])
			return
		}
	}
	t.Fatal("reinitialized disks went unnoticed in 50 seeds")
}

func TestAgentsDeterministic(t *testing.T) {
	a, b := Run(AgentOptions(42)), Run(AgentOptions(42))
	if a.Stats != b.Stats || strings.Join(a.Violations, "\n") != strings.Join(b.Violations, "\n") {
		t.Fatalf("same seed gave different runs:\n%+v\n%+v", a.Stats, b.Stats)
	}
}

func TestAgentInvariantsHoldUnderFaults(t *testing.T) {
	runAgentSeeds(t, AgentOptions)
}

// Kills that take seconds to take effect leave the processes' own deadlines
// as the only defense: an agent must never extend the deadline of a process
// it has ordered to die.
func TestAgentInvariantsHoldWithSlowKills(t *testing.T) {
	runAgentSeeds(t, func(seed uint64) Options {
		o := AgentOptions(seed)
		o.SlowKills = true
		return o
	})
}

func runAgentSeeds(t *testing.T, options func(uint64) Options) {
	t.Helper()
	var total Stats
	for seed := uint64(1); seed <= uint64(*seeds); seed++ {
		res := Run(options(seed))
		if len(res.Violations) > 0 {
			t.Fatalf("seed %d:\n%s", seed, strings.Join(res.Violations, "\n"))
		}
		st := res.Stats
		total.ProcsStarted += st.ProcsStarted
		total.Renewals += st.Renewals
		total.AgentsLost += st.AgentsLost
		total.SelfStops += st.SelfStops
		total.AgentCrashes += st.AgentCrashes
		total.AgentPauses += st.AgentPauses
		total.AgentIsolations += st.AgentIsolations
		total.Hangs += st.Hangs
		total.Crashes += st.Crashes
		total.Partitions += st.Partitions
		total.Acked += st.Acked
	}
	t.Logf("%d seeds: %+v", *seeds, total)
	if total.AgentsLost == 0 || total.AgentPauses == 0 || total.Hangs == 0 || total.AgentCrashes == 0 {
		t.Fatal("runs did not exercise lost agents, pauses, hangs and agent crashes")
	}
}

// Giving agents up right after an election, without waiting L + delta,
// starts replacements while the originals still run.
func TestCheckerCatchesNoElectionWait(t *testing.T) {
	for seed := uint64(1); seed <= 100; seed++ {
		opt := AgentOptions(seed)
		opt.MutantNoElectionWait = true
		if res := Run(opt); len(res.Violations) > 0 {
			t.Logf("seed %d caught: %s", seed, res.Violations[0])
			return
		}
	}
	t.Fatal("giving agents up without waiting after an election went unnoticed in 100 seeds")
}

// A hung process abandoned after K missed probes, and slow to die, holds its
// slot until its end is confirmed, so its replacement never counts next to it.
func TestAbandonedAttemptsKeepTheirSlot(t *testing.T) {
	for seed := uint64(1); seed <= uint64(*seeds); seed++ {
		if res := Run(HangOptions(seed)); len(res.Violations) > 0 {
			t.Fatalf("seed %d:\n%s", seed, strings.Join(res.Violations, "\n"))
		}
	}
}

// A process that hangs before its first answer is killed and replaced, so the
// target is still reached.
func TestStuckStartsAreReplaced(t *testing.T) {
	stuck := 0
	for seed := uint64(1); seed <= uint64(*seeds); seed++ {
		res := Run(StuckStartOptions(seed))
		if len(res.Violations) > 0 {
			t.Fatalf("seed %d:\n%s", seed, strings.Join(res.Violations, "\n"))
		}
		stuck += res.Stats.StuckStarts
	}
	if stuck == 0 {
		t.Fatal("no process hung at the start")
	}
}

// Without that rule, a stuck process keeps its slot and never counts.
func TestCheckerCatchesStuckStartsLeftAlone(t *testing.T) {
	expectViolation(t, "invariant 13", func(seed uint64) Options {
		opt := StuckStartOptions(seed)
		opt.AgentConfig.MaxMissed = 1 << 30
		return opt
	})
}

// A leader that ignores the silence of an agent goes on calling its attempts
// RUNNING, and placing new ones on it, until it gives the agent up.
func TestCheckerCatchesIgnoredSilence(t *testing.T) {
	ignored := func(seed uint64) Options {
		opt := AgentOptions(seed)
		opt.AgentSilence = time.Hour
		return opt
	}
	expectViolation(t, "invariant 15", ignored)
	expectViolation(t, "invariant 16", ignored)
}

// expectViolation runs up to 100 seeds until one breaks the given invariant.
func expectViolation(t *testing.T, invariant string, options func(seed uint64) Options) {
	t.Helper()
	for seed := uint64(1); seed <= 100; seed++ {
		for _, v := range Run(options(seed)).Violations {
			if strings.Contains(v, invariant+":") {
				t.Logf("seed %d caught: %s", seed, v)
				return
			}
		}
	}
	t.Fatalf("no violation of %s in 100 seeds", invariant)
}

// Releasing an abandoned attempt at once starts its replacement while the
// hung process may still wake and count (design, section 7.3).
func TestCheckerCatchesReleasingAbandoned(t *testing.T) {
	for seed := uint64(1); seed <= 100; seed++ {
		opt := HangOptions(seed)
		opt.MutantReleaseAbandoned = true
		if res := Run(opt); len(res.Violations) > 0 {
			t.Logf("seed %d caught: %s", seed, res.Violations[0])
			return
		}
	}
	t.Fatal("releasing abandoned attempts at once went unnoticed in 100 seeds")
}
