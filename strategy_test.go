package fuse_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/event"
	"go.laravel.com/queue"

	fuse "github.com/harris21/laravel-fuse-go"
)

var oldestJobProbe = withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: fuse.OldestJobProbe{}}})

// holdJobs attempts n jobs while the circuit is open, a few milliseconds apart
// so their IDs carry different dispatch times, and returns the candidate.
func (app *testApp) holdJobs(t testing.TB, n int) *fuse.HeldJob {
	t.Helper()

	for range n {
		app.Attempt(chargeJob{}).AssertReleased()
		time.Sleep(3 * time.Millisecond)
	}

	return app.stats(t, "stripe").ProbeCandidate
}

func TestOldestJobProbeElectsTheFirstHeldJobAndKeepsIt(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))

	first := app.holdJobs(t, 1)
	after := app.holdJobs(t, 3)

	if first == nil || after == nil || after.ID != first.ID {
		t.Errorf("the candidate moved from %v to %v, want the oldest job kept", first, after)
	}
	if first != nil && first.Name != "github.com/harris21/laravel-fuse-go_test.chargeJob" {
		t.Errorf("the candidate's name is %s", first.Name)
	}
}

func TestOldestJobProbeReplacesTheCandidateWithAnOlderJob(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	breaker := app.breaker("stripe")
	must(breaker.ForceOpen(app.Context()))
	newer := fuse.HeldJob{ID: "newer", DispatchedAt: app.Now().Add(time.Hour), Name: "jobs.Charge"}
	app.put(t, breaker.Key("probe-candidate"), newer)

	candidate := app.holdJobs(t, 1)

	if candidate == nil || candidate.ID == "newer" {
		t.Errorf("the candidate is %v, want the older held job", candidate)
	}
	if service, ok, _ := cache.Get[string](app.Context(), "fuse:probe-candidate:newer"); ok {
		t.Errorf("the replaced candidate's lookup still names %s", service)
	}
}

func TestOldestJobProbeAdmitsOnlyTheCandidateWhileHalfOpen(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	breaker := app.breaker("stripe")
	must(breaker.ForceOpen(app.Context()))
	app.put(t, breaker.Key("probe-candidate"), fuse.HeldJob{ID: "elected", DispatchedAt: app.Now().Add(-time.Hour), Name: "jobs.Charge"})
	app.forceHalfOpen(t, "stripe")
	before := runs.Load()

	app.Attempt(chargeJob{}).AssertReleased()

	if runs.Load() != before {
		t.Error("a job that isn't the candidate probed the circuit")
	}
	if locked := must(cache.Lock(breaker.Key("probe"), time.Second).IsLocked(app.Context())); locked {
		t.Error("a job that isn't the candidate took the probe lock")
	}
}

func TestOldestJobProbeElectsTheFirstJobSeenWhileHalfOpen(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{}).AssertSucceeded()

	if state := app.state(t, "stripe"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
}

func TestASucceedingCandidateClosesTheCircuitAndIsForgotten(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{}).AssertSucceeded()

	if candidate, ok, _ := cache.Get[any](app.Context(), "fuse:stripe:probe-candidate"); ok {
		t.Errorf("the candidate %v is still stored", candidate)
	}
}

func TestAFailedProbeKeepsTheSameCandidate(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{Err: "still down"}).AssertFailed()
	candidate := app.stats(t, "stripe").ProbeCandidate

	if app.state(t, "stripe") != fuse.Open || candidate == nil {
		t.Fatalf("the circuit is %s with candidate %v, want open with the failed job kept", app.state(t, "stripe"), candidate)
	}
	if later := app.holdJobs(t, 2); later == nil || later.ID != candidate.ID {
		t.Errorf("the candidate moved to %v after the failed probe, want %s", later, candidate.ID)
	}
}

func TestForceClosingClearsTheCandidate(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	app.holdJobs(t, 1)

	must(app.breaker("stripe").ForceClose(app.Context()))

	if candidate, ok, _ := cache.Get[any](app.Context(), "fuse:stripe:probe-candidate"); ok {
		t.Errorf("the candidate %v survived closing the circuit", candidate)
	}
}

func TestForceClosingAClosedCircuitClearsAStaleCandidate(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	app.put(t, "fuse:stripe:probe-candidate", fuse.HeldJob{ID: "stale", DispatchedAt: app.Now(), Name: "jobs.Charge"})

	changed := must(app.breaker("stripe").ForceClose(app.Context()))

	if changed {
		t.Error("closing a closed circuit reported a change")
	}
	if candidate, ok, _ := cache.Get[any](app.Context(), "fuse:stripe:probe-candidate"); ok {
		t.Errorf("the stale candidate %v survived", candidate)
	}
}

func TestAClosedCircuitElectsNoCandidate(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	breaker := app.breaker("stripe")

	if err := (fuse.OldestJobProbe{}).ObserveHeldJob(app.Context(), breaker, fuse.HeldJob{ID: "late", DispatchedAt: app.Now()}); err != nil {
		t.Fatal(err)
	}

	if candidate := must((fuse.OldestJobProbe{}).Candidate(app.Context(), breaker)); candidate != nil {
		t.Errorf("a closed circuit elected %v", candidate)
	}
}

func TestAJobThatFailsForGoodStopsBeingTheCandidate(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	candidate := app.holdJobs(t, 1)

	failJob(t, app, candidate.ID)

	if after := app.stats(t, "stripe").ProbeCandidate; after != nil {
		t.Errorf("the candidate %v survived failing for good", after)
	}
	if _, ok, _ := cache.Get[string](app.Context(), "fuse:probe-candidate:"+candidate.ID); ok {
		t.Error("the failed job's lookup survived")
	}
}

func TestAStaleFailureLeavesAReplacementCandidateAlone(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	breaker := app.breaker("stripe")
	must(breaker.ForceOpen(app.Context()))
	app.put(t, breaker.Key("probe-candidate"), fuse.HeldJob{ID: "replacement", DispatchedAt: app.Now(), Name: "jobs.Charge"})
	app.put(t, "fuse:probe-candidate:old", "stripe")

	failJob(t, app, "old")

	if candidate := app.stats(t, "stripe").ProbeCandidate; candidate == nil || candidate.ID != "replacement" {
		t.Errorf("the candidate is %v, want the replacement kept", candidate)
	}
}

func TestTheFailedJobListenerLeavesTheCacheAloneWithoutOldestJobProbe(t *testing.T) {
	app := newApp(t, nil, onQueue)
	app.store.down.Store(true)

	failJob(t, app, "any")

	if reported := app.reported.all(); len(reported) != 0 {
		t.Errorf("the listener touched the cache and reported %v", reported)
	}
}

func TestTheFailedJobListenerReportsCacheFailures(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	app.store.down.Store(true)

	failJob(t, app, "any")

	app.assertReported(t, errCacheDown.Error())
}

func TestTheElectionLockHeldElsewhereLeavesTheCandidate(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	breaker := app.breaker("stripe")
	must(breaker.ForceOpen(app.Context()))
	must(cache.Lock(breaker.Key("probe-candidate-lock"), time.Minute).Acquire(app.Context()))

	app.Attempt(chargeJob{}).AssertReleased()

	if candidate := app.stats(t, "stripe").ProbeCandidate; candidate != nil {
		t.Errorf("a job was elected without the election lock: %v", candidate)
	}
}

func TestTheProbeLockOutlastsALongJobTimeout(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: probeTTLRecorder{}}}), onQueue)
	app.forceHalfOpen(t, "stripe")

	result := app.Attempt(slowChargeJob{})

	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if ttl := lastProbeLockTTL.Load(); ttl < int64(125*time.Second) {
		t.Errorf("the probe lock lasts %s, want at least the 120s job timeout plus 5s", time.Duration(ttl))
	}
}

func TestTheCandidateExpiresAfterTheTimeoutAndThreeReleases(t *testing.T) {
	app := newApp(t, oldestJobProbe, onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	app.holdJobs(t, 1)

	app.Travel(60*time.Second + 3*10*time.Second - time.Second)
	if _, ok, _ := cache.Get[any](app.Context(), "fuse:stripe:probe-candidate"); !ok {
		t.Fatal("the candidate expired too early")
	}
	app.Travel(time.Second)
	if _, ok, _ := cache.Get[any](app.Context(), "fuse:stripe:probe-candidate"); ok {
		t.Error("the candidate outlived its timeout plus three releases")
	}
}

func TestStatsReportNoCandidateUnderSingleProbeOrWhileClosed(t *testing.T) {
	app := newApp(t, nil, onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	app.Attempt(chargeJob{}).AssertReleased()
	if candidate := app.stats(t, "stripe").ProbeCandidate; candidate != nil {
		t.Errorf("SingleProbe reported candidate %v", candidate)
	}

	closed := newApp(t, oldestJobProbe, onQueue)
	closed.put(t, "fuse:stripe:probe-candidate", fuse.HeldJob{ID: "x", DispatchedAt: closed.Now(), Name: "jobs.Charge"})
	if candidate := closed.stats(t, "stripe").ProbeCandidate; candidate != nil {
		t.Errorf("a closed circuit reported candidate %v", candidate)
	}
}

func TestACustomStrategyMayKeepTheCircuitHalfOpen(t *testing.T) {
	strategy := &rampingStrategy{successesNeeded: 2}
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: strategy}}), onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{}).AssertSucceeded()
	if state := app.state(t, "stripe"); state != fuse.HalfOpen {
		t.Fatalf("after one success the circuit is %s, want half_open", state)
	}
	app.Attempt(chargeJob{}).AssertSucceeded()
	if state := app.state(t, "stripe"); state != fuse.Closed {
		t.Errorf("after two successes the circuit is %s, want closed", state)
	}
}

func TestACustomStrategyThatDeniesTheAttemptReleasesTheJob(t *testing.T) {
	strategy := &rampingStrategy{deny: true}
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: strategy}}), onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{}).AssertReleased()
}

func TestACustomStrategyHearsAboutAFailedProbe(t *testing.T) {
	strategy := &rampingStrategy{successesNeeded: 1}
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: strategy}}), onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{Err: "down"}).AssertFailed()

	if strategy.failures != 1 || app.state(t, "stripe") != fuse.Open {
		t.Errorf("the strategy heard %d failures and the circuit is %s, want 1 and open", strategy.failures, app.state(t, "stripe"))
	}
}

func TestAStrategyErrorReleasesTheJob(t *testing.T) {
	strategy := &rampingStrategy{err: errors.New("the strategy failed")}
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: strategy}}), onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{}).AssertReleased()

	app.assertReported(t, "the strategy failed")
}

func TestASuccessWhileClosedDoesNotAskTheStrategy(t *testing.T) {
	strategy := &rampingStrategy{successesNeeded: 1}
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: strategy}}), onQueue)

	app.Attempt(chargeJob{}).AssertSucceeded()

	if strategy.successes != 0 {
		t.Errorf("the strategy heard %d successes while closed", strategy.successes)
	}
}

// failJob dispatches the event a worker dispatches when the job with id fails
// for good.
func failJob(t testing.TB, app *testApp, id string) {
	t.Helper()

	if err := event.Dispatch(app.Context(), queue.JobFailed{Job: queue.JobInfo{ID: queue.JobID(id)}, Err: errors.New("failed")}); err != nil {
		t.Errorf("the JobFailed listeners failed: %v", err)
	}
}

// rampingStrategy closes the circuit after successesNeeded successes, or
// denies every attempt.
type rampingStrategy struct {
	successesNeeded     int
	successes, failures int
	deny                bool
	err                 error
}

func (s *rampingStrategy) AllowsAttempt(context.Context, *fuse.CircuitBreaker) (bool, error) {
	return !s.deny, s.err
}

func (s *rampingStrategy) RecordSuccess(context.Context, *fuse.CircuitBreaker) (bool, error) {
	s.successes++

	return s.successes >= s.successesNeeded, nil
}

func (s *rampingStrategy) RecordFailure(context.Context, *fuse.CircuitBreaker) error {
	s.failures++

	return nil
}

// slowChargeJob is a chargeJob with a 120 second timeout.
type slowChargeJob struct{ chargeJob }

func (slowChargeJob) JobOptions() queue.Options { return queue.Options{Timeout: 120 * time.Second} }

var lastProbeLockTTL atomic.Int64

// probeTTLRecorder is SingleProbe, recording the probe lock TTL it was given.
type probeTTLRecorder struct{ fuse.SingleProbe }

func (p probeTTLRecorder) AllowsAttempt(ctx context.Context, breaker *fuse.CircuitBreaker) (bool, error) {
	lastProbeLockTTL.Store(int64(breaker.ProbeLockTTL()))

	return p.SingleProbe.AllowsAttempt(ctx, breaker)
}
