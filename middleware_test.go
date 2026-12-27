package fuse_test

import (
	"testing"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/queue"

	fuse "github.com/harris21/laravel-fuse-go"
)

func TestAClosedCircuitRunsTheJobAndCountsTheSuccess(t *testing.T) {
	app := newApp(t, nil, onQueue)
	before := runs.Load()

	app.Attempt(chargeJob{}).AssertSucceeded()

	if runs.Load() != before+1 {
		t.Error("the job didn't run")
	}
	if stats := app.stats(t, "stripe"); stats.Attempts != 1 || stats.Failures != 0 {
		t.Errorf("stats are %d attempts and %d failures, want 1 and 0", stats.Attempts, stats.Failures)
	}
}

func TestAFailingJobCountsTheFailureAndReturnsItsError(t *testing.T) {
	app := newApp(t, nil, onQueue)

	result := app.Attempt(chargeJob{Err: "stripe is down"})

	if result.Err == nil || result.Err.Error() != "stripe is down" {
		t.Errorf("the attempt failed with %v, want the job's error", result.Err)
	}
	if stats := app.stats(t, "stripe"); stats.Attempts != 1 || stats.Failures != 1 {
		t.Errorf("stats are %d attempts and %d failures, want 1 and 1", stats.Attempts, stats.Failures)
	}
}

func TestAPanickingJobCountsAsAFailure(t *testing.T) {
	app := newApp(t, nil, onQueue)

	app.Attempt(chargeJob{Err: "panic"}).AssertFailed()

	if stats := app.stats(t, "stripe"); stats.Failures != 1 {
		t.Errorf("stats have %d failures, want 1", stats.Failures)
	}
}

func TestAJobThatReleasesItselfIsNotAFailure(t *testing.T) {
	app := newApp(t, nil, onQueue)

	app.Attempt(chargeJob{Err: "release"}).AssertReleasedAfter(time.Minute)

	if stats := app.stats(t, "stripe"); stats.Attempts != 1 || stats.Failures != 0 {
		t.Errorf("stats are %d attempts and %d failures, want 1 and 0", stats.Attempts, stats.Failures)
	}
}

func TestAnOpenCircuitReleasesTheJobWithoutRunningIt(t *testing.T) {
	app := newApp(t, nil, onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	before := runs.Load()

	app.Attempt(chargeJob{}).AssertReleasedAfter(10 * time.Second)

	if runs.Load() != before {
		t.Error("the job ran while the circuit was open")
	}
}

func TestTheReleaseDelayPrefersTheMiddlewareThenTheServiceThenTheDefault(t *testing.T) {
	cases := []struct {
		name    string
		cfg     func(cfg *fuse.Config)
		release time.Duration
		want    time.Duration
	}{
		{"middleware", withServices(map[string]fuse.Service{"stripe": {Release: 30 * time.Second}}), 45 * time.Second, 45 * time.Second},
		{"service", withServices(map[string]fuse.Service{"stripe": {Release: 30 * time.Second}}), 0, 30 * time.Second},
		{"default", func(cfg *fuse.Config) { cfg.DefaultRelease = 20 * time.Second }, 0, 20 * time.Second},
		{"fallback", func(cfg *fuse.Config) { cfg.DefaultRelease = 0 }, 0, 10 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			app := newApp(t, c.cfg, onQueue)
			must(app.breaker("stripe").ForceOpen(app.Context()))

			app.Attempt(chargeJob{ReleaseSeconds: int(c.release / time.Second)}).AssertReleasedAfter(c.want)
		})
	}
}

func TestADisabledFuseRunsTheJobThroughAnOpenCircuit(t *testing.T) {
	app := newApp(t, func(cfg *fuse.Config) { cfg.Enabled = false }, onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))

	app.Attempt(chargeJob{}).AssertSucceeded()
}

func TestFUSE_ENABLEDTurnsFuseOff(t *testing.T) {
	app := newApp(t, nil, onQueue, withEnv("FUSE_ENABLED", "false"))
	must(app.breaker("stripe").ForceOpen(app.Context()))

	app.Attempt(chargeJob{}).AssertSucceeded()
}

func TestTheCacheKillSwitchOverridesTheConfig(t *testing.T) {
	off := newApp(t, nil, onQueue)
	must(off.breaker("stripe").ForceOpen(off.Context()))
	off.put(t, "fuse:enabled", false)
	off.Attempt(chargeJob{}).AssertSucceeded()

	on := newApp(t, func(cfg *fuse.Config) { cfg.Enabled = false }, onQueue)
	must(on.breaker("stripe").ForceOpen(on.Context()))
	on.put(t, "fuse:enabled", true)
	on.Attempt(chargeJob{}).AssertReleased()
}

func TestASuccessfulProbeClosesTheCircuit(t *testing.T) {
	app := newApp(t, nil, onQueue)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{}).AssertSucceeded()

	if state := app.state(t, "stripe"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
}

func TestAFailedProbeReopensTheCircuitAndFreesTheProbe(t *testing.T) {
	app := newApp(t, nil, onQueue)
	breaker := app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{Err: "still down"}).AssertFailed()

	if state := app.state(t, "stripe"); state != fuse.Open {
		t.Errorf("the circuit is %s, want open", state)
	}
	if locked := must(cache.Lock(breaker.Key("probe"), time.Second).IsLocked(app.Context())); locked {
		t.Error("the probe lock is still held")
	}
}

func TestOnlyOneJobProbesAHalfOpenCircuit(t *testing.T) {
	app := newApp(t, nil, onQueue)
	breaker := app.forceHalfOpen(t, "stripe")
	if !must(cache.Lock(breaker.Key("probe"), time.Minute).Acquire(app.Context())) {
		t.Fatal("couldn't take the probe lock")
	}
	before := runs.Load()

	app.Attempt(chargeJob{}).AssertReleasedAfter(10 * time.Second)

	if runs.Load() != before {
		t.Error("a second job probed while the first one held the lock")
	}
}

func TestAJobDoesNotRunWhenAFailedProbeReopensTheCircuitWhileItIsAdmitted(t *testing.T) {
	app := newApp(t, nil, onQueue)
	breaker := app.forceHalfOpen(t, "stripe")
	app.store.afterGet.Store(&afterGet{suffix: ":state", run: func() {
		must(breaker.ForceOpen(app.Context()))
	}})
	before := runs.Load()

	app.Attempt(chargeJob{}).AssertReleasedAfter(10 * time.Second)

	if runs.Load() != before {
		t.Error("the job ran against a circuit that a failed probe had just reopened")
	}
}

func TestAJobThatTakesTheProbeLockAfterTheCircuitReopenedDoesNotProbe(t *testing.T) {
	for name, strategy := range map[string]fuse.RecoveryStrategy{"SingleProbe": fuse.SingleProbe{}, "OldestJobProbe": fuse.OldestJobProbe{}} {
		t.Run(name, func(t *testing.T) {
			app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: strategy}}), onQueue)
			breaker := app.forceHalfOpen(t, "stripe")
			job := fuse.HeldJob{ID: "01a27fc5-0287-7259-a5f9-99feaca36f52", DispatchedAt: time.UnixMilli(1)}
			must(breaker.ForceOpen(app.Context()))

			var allowed bool
			if aware, ok := strategy.(fuse.JobAwareRecoveryStrategy); ok {
				allowed = must(aware.AllowsAttemptFor(app.Context(), breaker, job))
			} else {
				allowed = must(strategy.AllowsAttempt(app.Context(), breaker))
			}

			if allowed {
				t.Error("the job was allowed to probe an open circuit")
			}
			if locked := must(cache.Lock(breaker.Key("probe"), time.Second).IsLocked(app.Context())); locked {
				t.Error("the probe lock is still held")
			}
		})
	}
}

func TestAProbeFailureTheClassifierIgnoresKeepsTheCircuitHalfOpenAndFreesTheProbe(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {FailureClassifier: ignoreAll{}}}), onQueue)
	breaker := app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{Err: "rate limited"}).AssertFailed()

	if state := app.state(t, "stripe"); state != fuse.HalfOpen {
		t.Errorf("the circuit is %s, want half_open", state)
	}
	if locked := must(cache.Lock(breaker.Key("probe"), time.Second).IsLocked(app.Context())); locked {
		t.Error("the probe lock is still held")
	}
}

func TestTheCircuitOpensThroughTheMiddleware(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {MinRequests: 3}}), onQueue)

	for range 3 {
		app.Attempt(chargeJob{Err: "down"}).AssertFailed()
	}
	app.Attempt(chargeJob{}).AssertReleased()
}

func TestAJobKeepsSucceedingWhenTheCacheCannotCountIt(t *testing.T) {
	app := newApp(t, nil, onQueue)
	app.store.incrementsFail.Store(true)

	app.Attempt(chargeJob{}).AssertSucceeded()

	app.assertReported(t, "cache increment failed")
}

func TestAJobKeepsItsErrorWhenTheCacheCannotCountTheFailure(t *testing.T) {
	app := newApp(t, nil, onQueue)
	app.store.incrementsFail.Store(true)

	result := app.Attempt(chargeJob{Err: "stripe is down"})

	if result.Err == nil || result.Err.Error() != "stripe is down" {
		t.Errorf("the attempt failed with %v, want the job's error", result.Err)
	}
	app.assertReported(t, "cache increment failed")
}

func TestASuccessfulProbeClosesTheCircuitWhenTheCacheCannotCountIt(t *testing.T) {
	app := newApp(t, nil, onQueue)
	app.forceHalfOpen(t, "stripe")
	app.store.incrementsFail.Store(true)

	app.Attempt(chargeJob{}).AssertSucceeded()

	app.store.incrementsFail.Store(false)
	if state := app.state(t, "stripe"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
}

func TestTheJobIsReleasedWhenTheCacheIsDown(t *testing.T) {
	app := newApp(t, nil, onQueue)
	app.store.down.Store(true)
	before := runs.Load()

	app.Attempt(chargeJob{}).AssertReleasedAfter(10 * time.Second)

	if runs.Load() != before {
		t.Error("the job ran without the circuit being checked")
	}
	app.assertReported(t, errCacheDown.Error())
}

func TestTheConfigDecidesWhenTheCacheIsDown(t *testing.T) {
	app := newApp(t, func(cfg *fuse.Config) { cfg.Enabled = false }, onQueue)
	app.store.down.Store(true)

	app.Attempt(chargeJob{}).AssertSucceeded()
}

func TestTheSyncDriverReturnsTheCacheError(t *testing.T) {
	app := newApp(t, nil)
	app.store.down.Store(true)

	result := app.Attempt(chargeJob{})

	if result.Outcome == queue.Released || result.Err == nil {
		t.Errorf("on the sync driver the attempt ended %s with %v, want the cache error", result.Outcome, result.Err)
	}
}

func TestEventListenersThatFailDoNotChangeTheJobsOutcome(t *testing.T) {
	app := newApp(t, nil, onQueue, withFailingListeners)
	app.forceHalfOpen(t, "stripe")

	app.Attempt(chargeJob{}).AssertSucceeded()

	if state := app.state(t, "stripe"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
	app.assertReported(t, "the closed listener failed")
}

func TestAFailingOpenedListenerStillFreesTheProbe(t *testing.T) {
	app := newApp(t, nil, onQueue, withFailingListeners)
	breaker := app.forceHalfOpen(t, "stripe")

	result := app.Attempt(chargeJob{Err: "still down"})

	if result.Err == nil || result.Err.Error() != "still down" {
		t.Errorf("the attempt failed with %v, want the job's error", result.Err)
	}
	if locked := must(cache.Lock(breaker.Key("probe"), time.Second).IsLocked(app.Context())); locked {
		t.Error("the probe lock is still held")
	}
	app.assertReported(t, "the opened listener failed")
}
