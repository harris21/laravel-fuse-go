package fuse

import (
	"context"
	"errors"
	"reflect"
	"runtime/debug"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/queue"
)

// CircuitBreakerMiddleware protects a job with a service's circuit breaker.
// While the circuit is closed, the job runs and its outcome is recorded. While
// it is open, the job is released without running. While it is half-open, the
// service's recovery strategy decides whether this job is the probe. Pass its
// Handle method to the job's middleware:
//
//	func (j ChargeCustomer) JobOptions() queue.Options {
//		return queue.Options{RetryFor: time.Hour, MaxErrors: 3}
//	}
//
//	func (j ChargeCustomer) Middleware() []queue.Middleware {
//		return []queue.Middleware{fuse.CircuitBreakerMiddleware{Service: "stripe"}.Handle}
//	}
//
// When the cache fails while the middleware decides whether the job may run,
// it reports the error and releases the job, so the error doesn't count toward
// the job's MaxErrors. On a sync connection, which doesn't run released jobs
// again, it returns the error instead.
type CircuitBreakerMiddleware struct {
	// Service is the name of the service whose circuit protects the job.
	Service string
	// Release overrides how long the job waits before it runs again while
	// the circuit is open.
	Release time.Duration
	// Window overrides the service's failure-tracking window.
	Window time.Duration
}

type admission int

const (
	hold admission = iota
	probe
	run
)

// Handle runs the job through the circuit breaker. It is a [queue.Middleware].
func (m CircuitBreakerMiddleware) Handle(ctx context.Context, next func(ctx context.Context) error) error {
	f := From(ctx)

	enabled, err := f.isEnabled(ctx)
	if err != nil {
		laravel.Report(ctx, err)
	}
	if !enabled {
		return next(ctx)
	}

	attempt := queue.AttemptOf(ctx)
	breaker := f.breaker(ctx, m.Service, m.Window, m.Release, jobTimeout(ctx))

	admitted, err := admit(ctx, breaker, heldJob(ctx, attempt))
	if err != nil {
		if !queue.From(ctx).Delays(attempt.Connection()) {
			return err
		}

		laravel.Report(ctx, err)
		admitted = hold
	}

	switch admitted {
	case probe:
		return runJob(ctx, next, breaker, func(err error) error { return recordProbeFailure(ctx, breaker, err) })
	case run:
		return runJob(ctx, next, breaker, func(err error) error { return breaker.RecordFailure(ctx, err) })
	default:
		return queue.Release(breaker.ReleaseDelay())
	}
}

// jobTimeout returns how long the attempt may still run, which the worker sets
// as the context's deadline, so a probe holds its lock for longer than the job
// can take.
func jobTimeout(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0
	}

	return max(time.Until(deadline).Round(time.Second), 0)
}

func admit(ctx context.Context, breaker *CircuitBreaker, job HeldJob) (admission, error) {
	strategy := breaker.RecoveryStrategy()
	aware, isAware := strategy.(JobAwareRecoveryStrategy)

	open, err := breaker.IsOpen(ctx)
	if err != nil {
		return hold, err
	}

	// A failed probe on another worker can reopen the circuit after IsOpen
	// returns, so only a circuit that still reads closed lets the job run.
	state := Open
	if !open {
		if state, err = breaker.State(ctx); err != nil {
			return hold, err
		}
	}

	switch state {
	case Closed:
		return run, nil
	case Open:
		if isAware {
			return hold, aware.ObserveHeldJob(ctx, breaker, job)
		}

		return hold, nil
	}

	allowed := false
	if isAware {
		allowed, err = aware.AllowsAttemptFor(ctx, breaker, job)
	} else {
		allowed, err = strategy.AllowsAttempt(ctx, breaker)
	}
	if err != nil || !allowed {
		return hold, err
	}

	return probe, nil
}

// runJob runs the job and records its outcome. A bookkeeping error is reported,
// so it never changes what happens to the job. A panic counts as a failure
// before it carries on to the worker.
func runJob(ctx context.Context, next func(ctx context.Context) error, breaker *CircuitBreaker, recordFailure func(err error) error) error {
	defer func() {
		if recovered := recover(); recovered != nil {
			if err := recordFailure(&queue.PanicError{Value: recovered, Stack: debug.Stack()}); err != nil {
				laravel.Report(ctx, err)
			}
			panic(recovered)
		}
	}()

	err := next(ctx)
	if err != nil && !releasesOrDeletes(err) {
		if recordErr := recordFailure(err); recordErr != nil {
			laravel.Report(ctx, recordErr)
		}

		return err
	}

	if recordErr := breaker.RecordSuccess(ctx); recordErr != nil {
		laravel.Report(ctx, recordErr)
	}

	return err
}

var releasedType = reflect.TypeOf(queue.Release(0))

// releasesOrDeletes reports whether err is the job releasing or deleting
// itself, which ends its run without failing, as $this->release() does in PHP.
func releasesOrDeletes(err error) bool {
	if errors.Is(err, queue.Delete()) {
		return true
	}

	for ; err != nil; err = errors.Unwrap(err) {
		if reflect.TypeOf(err) == releasedType {
			return true
		}
	}

	return false
}

// recordProbeFailure records a failed probe. A failure the classifier doesn't
// count leaves the circuit half-open, so the recovery strategy still hears
// about it and frees the probe.
func recordProbeFailure(ctx context.Context, breaker *CircuitBreaker, err error) error {
	before, stateErr := breaker.State(ctx)
	if stateErr != nil {
		return stateErr
	}

	if err := breaker.RecordFailure(ctx, err); err != nil {
		return err
	}

	after, stateErr := breaker.State(ctx)
	if stateErr != nil || after != before {
		return stateErr
	}

	return breaker.RecoveryStrategy().RecordFailure(ctx, breaker)
}
