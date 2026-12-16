package fuse_test

import (
	"testing"
	"time"

	"go.laravel.com/cache"

	fuse "github.com/harris21/laravel-fuse-go"
)

func TestTheCircuitStartsClosed(t *testing.T) {
	app := newApp(t, nil)

	if state := app.state(t, "test-service"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
}

func TestTheCircuitOpensOnceTheFailureRateReachesTheThreshold(t *testing.T) {
	app := newApp(t, nil)

	app.succeed(t, "test-service", 5)
	app.fail(t, "test-service", 4)
	if state := app.state(t, "test-service"); state != fuse.Closed {
		t.Fatalf("after 4 of 9 failed the circuit is %s, want closed", state)
	}

	app.fail(t, "test-service", 1)
	if state := app.state(t, "test-service"); state != fuse.Open {
		t.Errorf("after 5 of 10 failed the circuit is %s, want open", state)
	}
}

func TestTheCircuitStaysClosedBelowTheMinimumRequests(t *testing.T) {
	app := newApp(t, nil)

	app.fail(t, "test-service", 9)

	if state := app.state(t, "test-service"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
}

func TestTheCircuitStaysClosedBelowTheThreshold(t *testing.T) {
	app := newApp(t, nil)

	app.succeed(t, "test-service", 6)
	app.fail(t, "test-service", 4)

	if state := app.state(t, "test-service"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
}

func TestTheCircuitGoesHalfOpenAfterItsTimeout(t *testing.T) {
	app := newApp(t, nil)
	breaker := app.breaker("test-service")
	must(breaker.ForceOpen(app.Context()))

	app.Travel(59 * time.Second)
	if open, _ := breaker.IsOpen(app.Context()); !open {
		t.Fatal("the circuit closed before its timeout")
	}

	app.Travel(time.Second)
	if open, _ := breaker.IsOpen(app.Context()); open {
		t.Fatal("the circuit is still open after its timeout")
	}
	if state := app.state(t, "test-service"); state != fuse.HalfOpen {
		t.Errorf("the circuit is %s, want half_open", state)
	}
}

func TestASuccessWhileHalfOpenClosesTheCircuit(t *testing.T) {
	app := newApp(t, nil)
	app.forceHalfOpen(t, "test-service")

	app.succeed(t, "test-service", 1)

	if state := app.state(t, "test-service"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
	if stats := app.stats(t, "test-service"); stats.OpenedAt != nil {
		t.Errorf("opened_at is %d after closing, want none", *stats.OpenedAt)
	}
}

func TestAFailureWhileHalfOpenReopensTheCircuit(t *testing.T) {
	app := newApp(t, nil)
	app.forceHalfOpen(t, "test-service")

	app.fail(t, "test-service", 1)

	if state := app.state(t, "test-service"); state != fuse.Open {
		t.Errorf("the circuit is %s, want open", state)
	}
}

func TestStatsReportTheWindowsCounts(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"api": {Threshold: 40, Timeout: 30 * time.Second, MinRequests: 5}}))

	app.succeed(t, "api", 2)
	app.fail(t, "api", 1)
	stats := app.stats(t, "api")

	if stats.Attempts != 3 || stats.Failures != 1 || stats.FailureRate != 33.3 {
		t.Errorf("stats are %d attempts, %d failures, %.1f%%, want 3, 1, 33.3%%", stats.Attempts, stats.Failures, stats.FailureRate)
	}
	if stats.Threshold != 40 || stats.Timeout != 30 || stats.MinRequests != 5 || stats.Window != 60 {
		t.Errorf("settings are %+v, want threshold 40, timeout 30, min requests 5, window 60", stats)
	}
}

func TestStatsReportWhenTheCircuitRecovers(t *testing.T) {
	app := newApp(t, nil)
	app.Freeze()
	must(app.breaker("test-service").ForceOpen(app.Context()))

	stats := app.stats(t, "test-service")

	opened := app.Now().Unix()
	if stats.OpenedAt == nil || *stats.OpenedAt != opened || stats.RecoveryAt == nil || *stats.RecoveryAt != opened+60 {
		t.Errorf("opened_at %v and recovery_at %v, want %d and %d", stats.OpenedAt, stats.RecoveryAt, opened, opened+60)
	}
}

func TestResetClosesTheCircuitAndClearsItsCounts(t *testing.T) {
	app := newApp(t, nil)
	app.fail(t, "test-service", 10)

	if err := app.breaker("test-service").Reset(app.Context()); err != nil {
		t.Fatal(err)
	}

	stats := app.stats(t, "test-service")
	if stats.State != fuse.Closed || stats.Attempts != 0 || stats.Failures != 0 || stats.OpenedAt != nil {
		t.Errorf("stats after reset are %+v, want a closed circuit with no counts", stats)
	}
}

func TestServicesKeepSeparateCircuits(t *testing.T) {
	app := newApp(t, nil)

	app.fail(t, "service-a", 10)

	if state := app.state(t, "service-b"); state != fuse.Closed {
		t.Errorf("service-b is %s, want closed", state)
	}
}

func TestTheCachePrefixStartsEveryKey(t *testing.T) {
	app := newApp(t, func(cfg *fuse.Config) { cfg.CachePrefix = "custom" })

	if key := app.breaker("api").Key("state"); key != "custom:api:state" {
		t.Errorf("the key is %s, want custom:api:state", key)
	}
}

func TestPeakHoursChangeTheThreshold(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"api": {Threshold: 40, PeakHoursThreshold: 60}}))
	day := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)

	for hour, want := range map[int]int{8: 40, 9: 60, 17: 60, 18: 40} {
		app.TravelTo(day.Add(time.Duration(hour) * time.Hour))
		if got := app.stats(t, "api").Threshold; got != want {
			t.Errorf("at %d:00 the threshold is %d, want %d", hour, got, want)
		}
	}
}

func TestAPeakWindowMayCrossMidnight(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"api": {Threshold: 40, PeakHoursThreshold: 60, PeakHours: &fuse.Hours{Start: 22, End: 2}}}))
	day := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)

	for hour, want := range map[int]int{21: 40, 22: 60, 0: 60, 2: 60, 3: 40, 12: 40} {
		app.TravelTo(day.Add(time.Duration(hour) * time.Hour))
		if got := app.stats(t, "api").Threshold; got != want {
			t.Errorf("at %d:00 the threshold is %d, want %d", hour, got, want)
		}
	}
}

func TestPeakHoursAreReadInTheConfiguredTimezone(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"api": {Threshold: 40, PeakHoursThreshold: 60}}),
		withEnv("FUSE_TIMEZONE", "Europe/Athens"))

	app.TravelTo(time.Date(2026, 12, 7, 7, 30, 0, 0, time.UTC))

	if got := app.stats(t, "api").Threshold; got != 60 {
		t.Errorf("at 9:30 in Athens the threshold is %d, want the peak 60", got)
	}
}

func TestTheCircuitTripsAtDifferentThresholdsByTimeOfDay(t *testing.T) {
	services := map[string]fuse.Service{"api": {Threshold: 40, PeakHoursThreshold: 60, MinRequests: 10}}

	offPeak := newApp(t, withServices(services))
	offPeak.TravelTo(time.Date(2026, 12, 7, 20, 0, 0, 0, time.UTC))
	offPeak.succeed(t, "api", 5)
	offPeak.fail(t, "api", 5)
	if state := offPeak.state(t, "api"); state != fuse.Open {
		t.Errorf("off-peak at 50%% the circuit is %s, want open", state)
	}

	peak := newApp(t, withServices(services))
	peak.TravelTo(time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC))
	peak.succeed(t, "api", 5)
	peak.fail(t, "api", 5)
	if state := peak.state(t, "api"); state != fuse.Closed {
		t.Errorf("at peak at 50%% the circuit is %s, want closed", state)
	}
}

func TestFailuresAccumulateAcrossALongWindow(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"low": {Window: 5 * time.Minute, MinRequests: 3}}))
	app.TravelTo(time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC))

	app.fail(t, "low", 1)
	app.Travel(90 * time.Second)
	app.fail(t, "low", 1)
	app.Travel(90 * time.Second)
	app.fail(t, "low", 1)

	if state := app.state(t, "low"); state != fuse.Open {
		t.Errorf("after 3 failures inside 5 minutes the circuit is %s, want open", state)
	}
}

func TestALowThroughputQueueDoesNotTripWithTheDefaultWindow(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"low": {MinRequests: 3}}))
	app.TravelTo(time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC))

	for range 3 {
		app.fail(t, "low", 1)
		app.Travel(90 * time.Second)
	}

	if state := app.state(t, "low"); state != fuse.Closed {
		t.Errorf("the circuit is %s, want closed", state)
	}
}

func TestAWindowStartsFreshOnceItElapses(t *testing.T) {
	app := newApp(t, nil)
	app.TravelTo(time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC))
	app.fail(t, "test-service", 5)

	app.Travel(time.Minute)

	if stats := app.stats(t, "test-service"); stats.Attempts != 0 || stats.Failures != 0 {
		t.Errorf("the new window has %d attempts and %d failures, want none", stats.Attempts, stats.Failures)
	}
}

func TestReleaseAndProbeLockFollowServiceSettings(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"api": {Release: 25 * time.Second, ProbeLockTTL: 30 * time.Second}}))
	breaker := app.breaker("api")

	if breaker.ReleaseDelay() != 25*time.Second || breaker.ProbeLockTTL() != 30*time.Second {
		t.Errorf("release %s and probe lock %s, want 25s and 30s", breaker.ReleaseDelay(), breaker.ProbeLockTTL())
	}
	if defaults := app.breaker("other"); defaults.ReleaseDelay() != 10*time.Second || defaults.ProbeLockTTL() != 65*time.Second {
		t.Errorf("default release %s and probe lock %s, want 10s and 65s", defaults.ReleaseDelay(), defaults.ProbeLockTTL())
	}
}

func TestZeroDefaultsFallBackToThePackagesDefaults(t *testing.T) {
	app := newApp(t, func(cfg *fuse.Config) {
		cfg.DefaultThreshold, cfg.DefaultRelease, cfg.DefaultProbeLockTTL, cfg.DefaultWindow = 0, 0, 0, 0
	})
	breaker := app.breaker("api")
	stats := app.stats(t, "api")

	if stats.Threshold != 50 || stats.Window != 60 || breaker.ReleaseDelay() != 10*time.Second || breaker.ProbeLockTTL() != 65*time.Second {
		t.Errorf("threshold %d, window %d, release %s, probe lock %s, want 50, 60, 10s, 65s", stats.Threshold, stats.Window, breaker.ReleaseDelay(), breaker.ProbeLockTTL())
	}
}

func TestAWorkerThatLosesTheTransitionLockLeavesTheCircuitOpen(t *testing.T) {
	app := newApp(t, nil)
	breaker := app.breaker("test-service")
	must(breaker.ForceOpen(app.Context()))
	app.Travel(61 * time.Second)

	held, err := cache.Lock(breaker.Key("transition"), 5*time.Second).Acquire(app.Context())
	if err != nil || !held {
		t.Fatalf("couldn't hold the transition lock: %v", err)
	}

	open, err := breaker.IsOpen(app.Context())
	if err != nil || !open {
		t.Errorf("IsOpen is %v (%v), want true while another worker transitions", open, err)
	}
}

func TestACircuitReopenedAfterItsTimeoutWasReadStaysOpen(t *testing.T) {
	app := newApp(t, nil)
	breaker := app.breaker("stripe")
	must(breaker.ForceOpen(app.Context()))
	app.Travel(breaker.Timeout() + time.Second)
	app.store.afterGet.Store(&afterGet{suffix: ":opened_at", run: func() {
		app.put(t, breaker.Key("opened_at"), app.Now().Unix())
	}})

	if open := must(breaker.IsOpen(app.Context())); !open {
		t.Error("IsOpen reported false for a circuit that a failed probe just reopened")
	}
	if state := app.state(t, "stripe"); state != fuse.Open {
		t.Errorf("the circuit is %s, want open", state)
	}
}
