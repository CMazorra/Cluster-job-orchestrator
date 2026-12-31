package domain

import (
	"slices"
	"testing"
	"time"
)

// An attempt that keeps failing is replaced at a growing interval.

func backoffFixture(t *testing.T) *fixture {
	cfg := DefaultConfig()
	cfg.BackoffBase, cfg.BackoffMax, cfg.StableAfter = time.Second, 8*time.Second, 10*time.Second
	return newFixture(t, cfg)
}

func (f *fixture) startHealthy(replicas int) []string {
	f.submit(tickerSpec("job", replicas))
	started := f.reconcile("job").Start
	f.healthy(started...)
	return started
}

func TestTheFirstFailureIsReplacedAtOnce(t *testing.T) {
	f := backoffFixture(t)
	first := f.startHealthy(1)[0]
	f.at(30 * time.Second)
	f.death(first)
	if n := len(f.reconcile("job").Start); n != 1 {
		t.Fatalf("started %d", n)
	}
}

func TestAReplacementThatFailsWithoutRunningWaitsBeforeTheNext(t *testing.T) {
	f := backoffFixture(t)
	first := f.startHealthy(1)[0]
	f.at(30 * time.Second)
	f.death(first)
	second := f.reconcile("job").Start[0]
	f.death(second) // crashes on start: second failure in a row

	f.at(30900 * time.Millisecond)
	if n := len(f.reconcile("job").Start); n != 0 {
		t.Fatalf("started %d before the wait ended", n)
	}
	f.at(31 * time.Second)
	if n := len(f.reconcile("job").Start); n != 1 {
		t.Fatalf("started %d after the wait", n)
	}
}

func TestTheWaitDoublesWithEachFailureUpToTheMaximum(t *testing.T) {
	f := backoffFixture(t)
	attempt := f.startHealthy(1)[0]
	f.at(30 * time.Second)
	var delays []time.Duration
	for range 7 {
		f.death(attempt)
		failedAt := f.now
		var started []string
		for started = f.reconcile("job").Start; len(started) == 0; started = f.reconcile("job").Start {
			f.at(f.now + 250*time.Millisecond)
		}
		delays = append(delays, f.now-failedAt)
		attempt = started[0]
	}
	want := []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second, 8 * time.Second}
	if !slices.Equal(delays, want) {
		t.Fatalf("delays = %v, want %v", delays, want)
	}
}

func TestAStableRunResetsTheChain(t *testing.T) {
	f := backoffFixture(t)
	first := f.startHealthy(1)[0]
	f.at(30 * time.Second)
	f.death(first)
	second := f.reconcile("job").Start[0]
	f.healthy(second)
	f.at(41 * time.Second) // RUNNING for 11 s: stable
	f.death(second)
	if n := len(f.reconcile("job").Start); n != 1 {
		t.Fatalf("started %d", n)
	}
}

func TestIndependentFailuresAreEachReplacedAtOnce(t *testing.T) {
	f := backoffFixture(t)
	started := f.startHealthy(2)
	f.at(30 * time.Second)
	f.death(started...) // same moment, e.g. their node was lost
	if n := len(f.reconcile("job").Start); n != 2 {
		t.Fatalf("started %d", n)
	}
}

func TestAWaitingFailureDoesNotBlockAScaleUp(t *testing.T) {
	f := backoffFixture(t)
	first := f.startHealthy(1)[0]
	f.at(30 * time.Second)
	f.death(first)
	second := f.reconcile("job").Start[0]
	f.death(second)
	f.setReplicas("job", 2)
	if n := len(f.reconcile("job").Start); n != 1 { // only the new replica
		t.Fatalf("started %d", n)
	}
	if got := f.requested(); got[len(got)-1][1] != "scale_up" {
		t.Fatalf("requested = %v", got)
	}
}

func TestLoweringTheGoalDropsAWaitingFailure(t *testing.T) {
	f := backoffFixture(t)
	first := f.startHealthy(1)[0]
	f.at(30 * time.Second)
	f.death(first)
	second := f.reconcile("job").Start[0]
	f.death(second)
	f.o.StopJob(f.st, "job")
	f.reconcile("job")
	f.setReplicas("job", 1)
	f.at(30100 * time.Millisecond) // before the 1 s wait would have ended
	if n := len(f.reconcile("job").Start); n != 1 {
		t.Fatalf("started %d", n)
	}
}

func TestEachWaitIsRecorded(t *testing.T) {
	f := backoffFixture(t)
	first := f.startHealthy(1)[0]
	f.at(30 * time.Second)
	f.death(first)
	second := f.reconcile("job").Start[0]
	f.death(second)
	waits := f.named("replacement_backoff")
	if len(waits) != 1 || waits[0].Fields["instance_id"] != second ||
		waits[0].Fields["failures_in_row"] != 2 || waits[0].Fields["delay_s"] != 1.0 {
		t.Fatalf("replacement_backoff events = %v", waits)
	}
}

func TestAZeroBaseDisablesTheBackoff(t *testing.T) {
	cfg := DefaultConfig()
	cfg.BackoffBase = 0
	f := newFixture(t, cfg)
	f.submit(tickerSpec("job", 1))
	attempt := f.reconcile("job").Start[0]
	for range 5 {
		f.death(attempt)
		started := f.reconcile("job").Start
		if len(started) != 1 {
			t.Fatalf("started %d", len(started))
		}
		attempt = started[0]
	}
}
