package fuse

import (
	"context"
	"math"
	"strconv"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/date"
	"go.laravel.com/event"
)

// stateTTL is how long entries without a natural expiry, such as a circuit's
// state, stay in the cache, since every cached value needs a lifetime.
const stateTTL = 365 * 24 * time.Hour

// CircuitState is the state of a circuit.
type CircuitState string

const (
	// Closed is normal operation. Every job runs, and failures are counted.
	Closed CircuitState = "closed"
	// Open holds jobs back without running them.
	Open CircuitState = "open"
	// HalfOpen tests whether the service has recovered. The recovery strategy
	// decides which jobs may run.
	HalfOpen CircuitState = "half_open"
)

// CircuitBreaker is the circuit breaker of one service, with its state kept in
// the application's default cache store. Create one wherever you hold the
// application's context, such as in a handler, a command, or a job:
//
//	breaker := fuse.NewCircuitBreaker(ctx, "stripe")
//
//	open, err := breaker.IsOpen(ctx)
//	if err != nil || open {
//		return fallback(ctx)
//	}
//
//	if err := charge(ctx); err != nil {
//		return errors.Join(err, breaker.RecordFailure(ctx, err))
//	}
//
//	return breaker.RecordSuccess(ctx)
type CircuitBreaker struct {
	service      string
	threshold    int
	timeout      time.Duration
	minRequests  int
	window       int64
	release      time.Duration
	probeLockTTL time.Duration
	cachePrefix  string
	classifier   FailureClassifier
	strategy     RecoveryStrategy
}

// Stats is a circuit's state and the current window's counts.
type Stats struct {
	// State is the circuit's state.
	State CircuitState `json:"state"`
	// Attempts counts the attempts in the current window.
	Attempts int64 `json:"attempts"`
	// Failures counts the failures in the current window.
	Failures int64 `json:"failures"`
	// FailureRate is the current window's failure percentage, rounded to one
	// decimal place.
	FailureRate float64 `json:"failure_rate"`
	// OpenedAt is when the circuit opened, in seconds since the Unix epoch.
	OpenedAt *int64 `json:"opened_at"`
	// RecoveryAt is when the circuit lets a probe through, in seconds since
	// the Unix epoch.
	RecoveryAt *int64 `json:"recovery_at"`
	// Timeout is the circuit's timeout, in seconds.
	Timeout int64 `json:"timeout"`
	// Threshold is the failure threshold that applies now, as a percentage.
	Threshold int `json:"threshold"`
	// MinRequests is how many attempts a window needs before its failure rate
	// is evaluated.
	MinRequests int `json:"min_requests"`
	// Window is the failure-tracking window, in seconds.
	Window int64 `json:"window"`
	// ProbeCandidate is the job elected to probe, when the circuit isn't
	// closed and its recovery strategy elects one.
	ProbeCandidate *HeldJob `json:"probe_candidate"`
}

// NewCircuitBreaker returns the circuit breaker of service, with the settings
// in [Config]. A service that isn't configured uses the defaults.
// NewCircuitBreaker panics when ctx's application doesn't install Fuse.
func NewCircuitBreaker(ctx context.Context, service string) *CircuitBreaker {
	return From(ctx).breaker(ctx, service, 0, 0, 0)
}

// breaker returns the circuit breaker of service. A window or release that
// isn't zero overrides the service's, and a jobTimeout that isn't zero holds the
// probe lock for at least the timeout plus 5 seconds.
func (f *Fuse) breaker(ctx context.Context, service string, window, release, jobTimeout time.Duration) *CircuitBreaker {
	cfg := f.cfg
	settings := cfg.Services[service]

	probeLockTTL := wholeSeconds(cmpDuration(settings.ProbeLockTTL, cfg.DefaultProbeLockTTL, 65*time.Second))
	if jobTimeout > 0 {
		probeLockTTL = max(probeLockTTL, wholeSeconds(jobTimeout)+5*time.Second)
	}

	classifier := settings.FailureClassifier
	if classifier == nil {
		classifier = DefaultFailureClassifier{}
	}
	strategy := settings.RecoveryStrategy
	if strategy == nil {
		strategy = SingleProbe{}
	}

	return &CircuitBreaker{
		service:      service,
		threshold:    cfg.threshold(ctx, settings),
		timeout:      cmpDuration(settings.Timeout, cfg.DefaultTimeout, 60*time.Second),
		minRequests:  cmpInt(settings.MinRequests, cfg.DefaultMinRequests, 10),
		window:       int64(wholeSeconds(cmpDuration(window, settings.Window, cfg.DefaultWindow, 60*time.Second)) / time.Second),
		release:      cmpDuration(release, settings.Release, cfg.DefaultRelease, 10*time.Second),
		probeLockTTL: probeLockTTL,
		cachePrefix:  cfg.CachePrefix,
		classifier:   classifier,
		strategy:     strategy,
	}
}

// ServiceName returns the name of the breaker's service.
func (b *CircuitBreaker) ServiceName() string { return b.service }

// Timeout returns how long the circuit stays open before it lets a probe
// through.
func (b *CircuitBreaker) Timeout() time.Duration { return b.timeout }

// ReleaseDelay returns how long a job waits before it runs again while the
// circuit is open.
func (b *CircuitBreaker) ReleaseDelay() time.Duration { return b.release }

// ProbeLockTTL returns how long the half-open probe lock is held.
func (b *CircuitBreaker) ProbeLockTTL() time.Duration { return b.probeLockTTL }

// CachePrefix returns the prefix of every cache key Fuse writes.
func (b *CircuitBreaker) CachePrefix() string { return b.cachePrefix }

// RecoveryStrategy returns the service's recovery strategy.
func (b *CircuitBreaker) RecoveryStrategy() RecoveryStrategy { return b.strategy }

// Key returns the breaker's cache key for suffix. Recovery strategies use it to
// keep their own keys apart from other services'.
func (b *CircuitBreaker) Key(suffix string) string {
	return b.cachePrefix + ":" + b.service + ":" + suffix
}

// IsOpen reports whether the circuit is open. Once the timeout has passed, it
// moves an open circuit to half-open and reports false.
func (b *CircuitBreaker) IsOpen(ctx context.Context) (bool, error) {
	state, err := b.State(ctx)
	if err != nil || state != Open {
		return false, err
	}

	expired, err := b.timedOut(ctx, state)
	if err != nil {
		return false, err
	}

	if expired {
		if _, err := b.transitionTo(ctx, HalfOpen, trip{}); err != nil {
			return false, err
		}

		halfOpen, err := b.IsHalfOpen(ctx)

		return !halfOpen, err
	}

	return true, nil
}

// timedOut reports whether a circuit in state is open and has been for its
// timeout.
func (b *CircuitBreaker) timedOut(ctx context.Context, state CircuitState) (bool, error) {
	if state != Open {
		return false, nil
	}

	openedAt, ok, err := cache.Get[int64](ctx, b.Key("opened_at"))

	return ok && now(ctx)-openedAt >= int64(b.timeout/time.Second), err
}

// IsHalfOpen reports whether the circuit is half-open.
func (b *CircuitBreaker) IsHalfOpen(ctx context.Context) (bool, error) {
	state, err := b.State(ctx)

	return state == HalfOpen, err
}

// IsClosed reports whether the circuit is closed.
func (b *CircuitBreaker) IsClosed(ctx context.Context) (bool, error) {
	state, err := b.State(ctx)

	return state == Closed, err
}

// State returns the circuit's state.
func (b *CircuitBreaker) State(ctx context.Context) (CircuitState, error) {
	state, ok, err := cache.Get[CircuitState](ctx, b.Key("state"))
	if err != nil || !ok {
		return Closed, err
	}

	return state, nil
}

// RecordSuccess records a successful attempt. A success while half-open asks the
// recovery strategy whether to close the circuit. A failure to count the
// attempt doesn't stop a half-open circuit from closing, and RecordSuccess
// returns it afterwards.
func (b *CircuitBreaker) RecordSuccess(ctx context.Context) error {
	countingErr := b.incrementAttempts(ctx)

	state, err := b.State(ctx)
	if err != nil {
		return err
	}

	if state == HalfOpen {
		closes, err := b.strategy.RecordSuccess(ctx, b)
		if err != nil {
			return err
		}
		if closes {
			if _, err := b.transitionTo(ctx, Closed, trip{}); err != nil {
				return err
			}
		}
	}

	return countingErr
}

// RecordFailure records a failed attempt, and trips the circuit once the
// window's failure rate reaches the threshold. An error that the service's
// failure classifier doesn't count only counts as an attempt. Pass a nil err
// to count a failure without classifying it.
func (b *CircuitBreaker) RecordFailure(ctx context.Context, err error) error {
	if err != nil && !b.classifier.ShouldCount(err) {
		return b.incrementAttempts(ctx)
	}

	state, err := b.State(ctx)
	if err != nil {
		return err
	}

	if state == HalfOpen {
		if _, err := b.transitionTo(ctx, Open, trip{rate: 100, attempts: 1, failures: 1}); err != nil {
			return err
		}

		return b.strategy.RecordFailure(ctx, b)
	}

	window := b.currentWindow(ctx)
	attempts, err := b.increment(ctx, "attempts:"+window)
	if err != nil {
		return err
	}
	failures, err := b.increment(ctx, "failures:"+window)
	if err != nil {
		return err
	}

	rate := failureRate(attempts, failures)
	if attempts >= int64(b.minRequests) && rate >= float64(b.threshold) {
		_, err := b.transitionTo(ctx, Open, trip{rate: rate, attempts: attempts, failures: failures})

		return err
	}

	return nil
}

// Stats returns the circuit's state and the current window's counts.
func (b *CircuitBreaker) Stats(ctx context.Context) (Stats, error) {
	window := b.currentWindow(ctx)
	attempts, _, err := cache.Get[int64](ctx, b.Key("attempts:"+window))
	if err != nil {
		return Stats{}, err
	}
	failures, _, err := cache.Get[int64](ctx, b.Key("failures:"+window))
	if err != nil {
		return Stats{}, err
	}
	openedAt, opened, err := cache.Get[int64](ctx, b.Key("opened_at"))
	if err != nil {
		return Stats{}, err
	}
	state, err := b.State(ctx)
	if err != nil {
		return Stats{}, err
	}

	stats := Stats{
		State:       state,
		Attempts:    attempts,
		Failures:    failures,
		FailureRate: math.Round(failureRate(attempts, failures)*10) / 10,
		Timeout:     int64(b.timeout / time.Second),
		Threshold:   b.threshold,
		MinRequests: b.minRequests,
		Window:      b.window,
	}
	if opened {
		recoveryAt := openedAt + stats.Timeout
		stats.OpenedAt, stats.RecoveryAt = &openedAt, &recoveryAt
	}
	if strategy, ok := b.strategy.(JobAwareRecoveryStrategy); ok && state != Closed {
		if stats.ProbeCandidate, err = strategy.Candidate(ctx, b); err != nil {
			return Stats{}, err
		}
	}

	return stats, nil
}

// Reset closes the circuit and clears the current window's counts, the probe
// lock, and the elected probe.
func (b *CircuitBreaker) Reset(ctx context.Context) error {
	window := b.currentWindow(ctx)
	for _, suffix := range []string{"state", "opened_at", "attempts:" + window, "failures:" + window} {
		if err := cache.Forget(ctx, b.Key(suffix)); err != nil {
			return err
		}
	}
	for _, lock := range []string{"probe", "transition"} {
		if err := cache.ForceReleaseLock(ctx, b.Key(lock)); err != nil {
			return err
		}
	}

	if strategy, ok := b.strategy.(JobAwareRecoveryStrategy); ok {
		return strategy.ForgetCandidate(ctx, b)
	}

	return nil
}

// ForceOpen opens the circuit now, and reports whether its state changed.
func (b *CircuitBreaker) ForceOpen(ctx context.Context) (bool, error) {
	return b.transitionTo(ctx, Open, trip{})
}

// ForceClose closes the circuit now, and reports whether its state changed.
// Closing a circuit that is already closed still clears a leftover elected
// probe.
func (b *CircuitBreaker) ForceClose(ctx context.Context) (bool, error) {
	changed, err := b.transitionTo(ctx, Closed, trip{})
	if err != nil || changed {
		return changed, err
	}

	closed, err := b.IsClosed(ctx)
	if err == nil && closed {
		b.forgetCandidate(ctx)
	}

	return false, err
}

// trip is what the CircuitBreakerOpened event reports.
type trip struct {
	rate               float64
	attempts, failures int64
}

// transitionTo moves the circuit to state under the transition lock, and
// reports whether it changed. A worker that loses the lock to another changes
// nothing. The state's event goes out after the change, and a listener's error
// is reported rather than returned, because the transition already happened.
func (b *CircuitBreaker) transitionTo(ctx context.Context, state CircuitState, t trip) (bool, error) {
	changed := false
	_, err := cache.Lock(b.Key("transition"), 5*time.Second).Run(ctx, func(ctx context.Context) error {
		current, err := b.State(ctx)
		if err != nil || current == state {
			return err
		}

		// A failed probe may have reopened the circuit since the caller saw
		// its timeout pass, so check the timeout again under the lock.
		if state == HalfOpen {
			expired, err := b.timedOut(ctx, current)
			if err != nil || !expired {
				return err
			}
		}

		if current == Closed && state == Open {
			b.forgetCandidate(ctx)
		}

		if err := cache.Put(ctx, b.Key("state"), state, stateTTL); err != nil {
			return err
		}

		switch state {
		case Open:
			if err := cache.Put(ctx, b.Key("opened_at"), now(ctx), stateTTL); err != nil {
				return err
			}
		case Closed:
			if err := cache.Forget(ctx, b.Key("opened_at")); err != nil {
				return err
			}
			b.forgetCandidate(ctx)
		}

		changed = true

		return nil
	})
	if err != nil {
		return false, err
	}

	if changed {
		if err := event.Dispatch(ctx, b.event(state, t)); err != nil {
			laravel.Report(ctx, err)
		}
	}

	return changed, nil
}

func (b *CircuitBreaker) event(state CircuitState, t trip) any {
	switch state {
	case Open:
		return CircuitBreakerOpened{Service: b.service, FailureRate: t.rate, Attempts: t.attempts, Failures: t.failures}
	case HalfOpen:
		return CircuitBreakerHalfOpen{Service: b.service}
	default:
		return CircuitBreakerClosed{Service: b.service}
	}
}

// forgetCandidate drops the elected probe, reporting a failure rather than
// letting it stop the transition.
func (b *CircuitBreaker) forgetCandidate(ctx context.Context) {
	strategy, ok := b.strategy.(JobAwareRecoveryStrategy)
	if !ok {
		return
	}

	if err := strategy.ForgetCandidate(ctx, b); err != nil {
		laravel.Report(ctx, err)
	}
}

func (b *CircuitBreaker) incrementAttempts(ctx context.Context) error {
	_, err := b.increment(ctx, "attempts:"+b.currentWindow(ctx))

	return err
}

// increment adds one to a window counter and gives it a fresh lifetime of two
// windows.
func (b *CircuitBreaker) increment(ctx context.Context, suffix string) (int64, error) {
	key := b.Key(suffix)
	ttl := time.Duration(b.window*2) * time.Second

	count, err := cache.IncrementOrAdd(ctx, key, 1, ttl)
	if err != nil {
		return 0, err
	}
	if _, err := cache.Touch(ctx, key, ttl); err != nil {
		return 0, err
	}

	return count, nil
}

func (b *CircuitBreaker) currentWindow(ctx context.Context) string {
	return strconv.FormatInt(now(ctx)/b.window, 10)
}

// threshold returns the failure threshold of a service at the current time,
// which depends on its peak hours.
func (cfg Config) threshold(ctx context.Context, service Service) int {
	threshold := cmpInt(service.Threshold, cfg.DefaultThreshold, 50)
	if service.PeakHoursThreshold == 0 || !cfg.isPeakHours(ctx, service) {
		return threshold
	}

	return service.PeakHoursThreshold
}

func (cfg Config) isPeakHours(ctx context.Context, service Service) bool {
	hours := Hours{Start: 9, End: 17}
	if service.PeakHours != nil {
		hours = *service.PeakHours
	}

	current := date.Now(ctx)
	if cfg.Timezone != nil {
		current = current.In(cfg.Timezone)
	}
	hour := current.Hour()

	if hours.Start <= hours.End {
		return hour >= hours.Start && hour <= hours.End
	}

	return hour >= hours.Start || hour <= hours.End
}

func failureRate(attempts, failures int64) float64 {
	if attempts == 0 {
		return 0
	}

	return float64(failures) / float64(attempts) * 100
}

func now(ctx context.Context) int64 {
	return date.Now(ctx).Unix()
}

// wholeSeconds truncates d to whole seconds, and to at least one second.
func wholeSeconds(d time.Duration) time.Duration {
	return max(d.Truncate(time.Second), time.Second)
}

// cmpDuration returns the first positive value, as a zero setting means the
// next one's.
func cmpDuration(values ...time.Duration) time.Duration {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}

	return 0
}

// cmpInt returns the first positive value, as a zero setting means the next
// one's.
func cmpInt(values ...int) int {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}

	return 0
}
