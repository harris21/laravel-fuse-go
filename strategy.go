package fuse

import (
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/date"
	"go.laravel.com/queue"
)

// RecoveryStrategy decides how a half-open circuit tests whether its service
// has recovered. Fuse uses [SingleProbe] unless [Service].RecoveryStrategy sets
// another. Use [CircuitBreaker.Key] to keep a strategy's cache keys apart from
// other services'.
type RecoveryStrategy interface {
	// AllowsAttempt reports whether a job may run now, while the circuit is
	// half-open.
	AllowsAttempt(ctx context.Context, breaker *CircuitBreaker) (bool, error)
	// RecordSuccess is called after a half-open job succeeds. It returns true
	// to close the circuit, or false to stay half-open and keep testing.
	RecordSuccess(ctx context.Context, breaker *CircuitBreaker) (bool, error)
	// RecordFailure is called after a half-open job fails with an error that
	// counts.
	RecordFailure(ctx context.Context, breaker *CircuitBreaker) error
}

// JobAwareRecoveryStrategy is a recovery strategy that tells jobs apart. The
// middleware calls these methods in place of AllowsAttempt.
type JobAwareRecoveryStrategy interface {
	RecoveryStrategy
	// ObserveHeldJob is called for every job the middleware holds back while
	// the circuit is open, so the strategy learns what is waiting.
	ObserveHeldJob(ctx context.Context, breaker *CircuitBreaker, job HeldJob) error
	// AllowsAttemptFor reports whether job may run now, while the circuit is
	// half-open.
	AllowsAttemptFor(ctx context.Context, breaker *CircuitBreaker, job HeldJob) (bool, error)
	// Candidate returns the job elected to probe, or nil when there is none.
	Candidate(ctx context.Context, breaker *CircuitBreaker) (*HeldJob, error)
	// ForgetCandidate drops the elected job, so the next held job can be
	// elected.
	ForgetCandidate(ctx context.Context, breaker *CircuitBreaker) error
}

// HeldJob is a queued job as the circuit breaker middleware sees it. Its ID and
// dispatch time are set once at dispatch and survive every release, which lets
// a recovery strategy recognize the same job across cycles.
//
// It encodes as {"id", "dispatched_at", "name"}, with dispatched_at in
// milliseconds since the Unix epoch, in the cache, in fuse:status --json, and on
// the status page.
type HeldJob struct {
	// ID is the job's ID.
	ID string
	// DispatchedAt is when the job was dispatched, to the millisecond.
	DispatchedAt time.Time
	// Name is the job's registered name, such as app/jobs.ChargeCustomer.
	Name string
}

// MarshalJSON encodes the job with its dispatch time in milliseconds.
func (j HeldJob) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"id": j.ID, "dispatched_at": j.DispatchedAt.UnixMilli(), "name": j.Name}, json.Deterministic(true))
}

// heldJob returns the job an attempt belongs to. Job IDs are version 7 UUIDs,
// which start with their dispatch time in milliseconds. An ID without one is
// dated now.
func heldJob(ctx context.Context, attempt *queue.Attempt) HeldJob {
	id := string(attempt.ID())
	dispatchedAt := date.Now(ctx)

	digits := strings.ReplaceAll(id, "-", "")
	if raw, err := hex.DecodeString(digits); err == nil && len(raw) == 16 && raw[6]>>4 == 7 {
		var millis int64
		for _, b := range raw[:6] {
			millis = millis<<8 | int64(b)
		}
		dispatchedAt = time.UnixMilli(millis)
	}

	return HeldJob{ID: id, DispatchedAt: dispatchedAt, Name: attempt.Name()}
}

// SingleProbe lets one probe through at a time while the circuit is half-open,
// and closes the circuit on its first success. The probe holds a cache lock for
// the breaker's probe lock TTL, so use a shared store such as database or redis
// when several workers run.
type SingleProbe struct{}

// AllowsAttempt takes the probe lock, and reports whether it got it while the
// circuit is still half-open. A failed probe reopens the circuit before it
// frees the lock, so a job that checked the state earlier and takes the lock
// afterwards gives it back instead of calling a service that is down.
func (SingleProbe) AllowsAttempt(ctx context.Context, breaker *CircuitBreaker) (bool, error) {
	acquired, err := cache.Lock(breaker.Key("probe"), breaker.ProbeLockTTL()).Acquire(ctx)
	if err != nil || !acquired {
		return false, err
	}

	halfOpen, err := breaker.IsHalfOpen(ctx)
	if err == nil && halfOpen {
		return true, nil
	}

	return false, errors.Join(err, cache.ForceReleaseLock(ctx, breaker.Key("probe")))
}

// RecordSuccess frees the probe lock and closes the circuit.
func (SingleProbe) RecordSuccess(ctx context.Context, breaker *CircuitBreaker) (bool, error) {
	return true, cache.ForceReleaseLock(ctx, breaker.Key("probe"))
}

// RecordFailure frees the probe lock.
func (SingleProbe) RecordFailure(ctx context.Context, breaker *CircuitBreaker) error {
	return cache.ForceReleaseLock(ctx, breaker.Key("probe"))
}

// OldestJobProbe elects the oldest held job as the probe, and sticks with it
// until it succeeds or fails for good.
//
// While the circuit is open, every held job passes through the middleware once
// per release interval, so over one interval the strategy sees the whole
// backlog and keeps the job with the oldest dispatch time. While half-open,
// only that job may run, and every other job is released. A failed probe stays
// the candidate across reopen cycles, however many workers run.
type OldestJobProbe struct{}

const candidateSuffix = "probe-candidate"

// AllowsAttempt lets one probe through, as [SingleProbe] does.
func (OldestJobProbe) AllowsAttempt(ctx context.Context, breaker *CircuitBreaker) (bool, error) {
	return SingleProbe{}.AllowsAttempt(ctx, breaker)
}

// AllowsAttemptFor elects job if it is older than the candidate, and lets it
// through only when it is the candidate and gets the probe lock.
func (p OldestJobProbe) AllowsAttemptFor(ctx context.Context, breaker *CircuitBreaker, job HeldJob) (bool, error) {
	candidate, err := p.elect(ctx, breaker, job)
	if err != nil || candidate == nil || candidate.ID != job.ID {
		return false, err
	}

	return SingleProbe{}.AllowsAttempt(ctx, breaker)
}

// ObserveHeldJob elects job if it is older than the candidate.
func (p OldestJobProbe) ObserveHeldJob(ctx context.Context, breaker *CircuitBreaker, job HeldJob) error {
	_, err := p.elect(ctx, breaker, job)

	return err
}

// RecordSuccess frees the probe lock and closes the circuit.
func (OldestJobProbe) RecordSuccess(ctx context.Context, breaker *CircuitBreaker) (bool, error) {
	return SingleProbe{}.RecordSuccess(ctx, breaker)
}

// RecordFailure frees the probe lock, and keeps the candidate.
func (OldestJobProbe) RecordFailure(ctx context.Context, breaker *CircuitBreaker) error {
	return SingleProbe{}.RecordFailure(ctx, breaker)
}

// Candidate returns the elected job, or nil when there is none.
func (OldestJobProbe) Candidate(ctx context.Context, breaker *CircuitBreaker) (*HeldJob, error) {
	return readCandidate(ctx, breaker.Key(candidateSuffix))
}

// ForgetCandidate drops the elected job, so the next held job can be elected.
func (p OldestJobProbe) ForgetCandidate(ctx context.Context, breaker *CircuitBreaker) error {
	candidate, err := p.Candidate(ctx, breaker)
	if err != nil || candidate == nil {
		return err
	}

	return forgetCandidate(ctx, breaker.CachePrefix(), breaker.ServiceName(), candidate.ID)
}

// elect compares job with the current candidate and keeps the older of the two.
// It returns the candidate after the comparison. When another worker holds the
// election lock, it returns the candidate as it stands.
func (OldestJobProbe) elect(ctx context.Context, breaker *CircuitBreaker, job HeldJob) (*HeldJob, error) {
	key := breaker.Key(candidateSuffix)
	ttl := breaker.Timeout() + 3*breaker.ReleaseDelay()
	prefix, service := breaker.CachePrefix(), breaker.ServiceName()

	var elected *HeldJob
	acquired, err := cache.Lock(breaker.Key("probe-candidate-lock"), 2*time.Second).Run(ctx, func(ctx context.Context) error {
		closed, err := breaker.IsClosed(ctx)
		if err != nil || closed {
			return err
		}

		current, err := readCandidate(ctx, key)
		if err != nil {
			return err
		}

		if current != nil {
			if current.ID == job.ID {
				elected = current

				return remember(ctx, key, prefix, service, *current, ttl)
			}

			if !current.DispatchedAt.After(job.DispatchedAt) {
				elected = current

				return nil
			}

			if err := cache.Forget(ctx, reverseKey(prefix, current.ID)); err != nil {
				return err
			}
		}

		elected = &job

		return remember(ctx, key, prefix, service, job, ttl)
	})
	if err != nil {
		return nil, err
	}
	if !acquired {
		return readCandidate(ctx, key)
	}

	return elected, nil
}

// remember stores job as the candidate, with the reverse lookup that finds its
// service when it fails for good.
func remember(ctx context.Context, key, prefix, service string, job HeldJob, ttl time.Duration) error {
	if err := cache.Put(ctx, key, job, ttl); err != nil {
		return err
	}

	return cache.Put(ctx, reverseKey(prefix, job.ID), service, ttl)
}

// forgetCandidate drops a service's candidate if it is the job with id, along
// with the job's reverse lookup.
func forgetCandidate(ctx context.Context, prefix, service, id string) error {
	key := prefix + ":" + service + ":" + candidateSuffix

	_, err := cache.Lock(prefix+":"+service+":probe-candidate-lock", 2*time.Second).Run(ctx, func(ctx context.Context) error {
		candidate, err := readCandidate(ctx, key)
		if err != nil {
			return err
		}

		if candidate != nil && candidate.ID == id {
			if err := cache.Forget(ctx, key); err != nil {
				return err
			}
		}

		return cache.Forget(ctx, reverseKey(prefix, id))
	})

	return err
}

// readCandidate returns the candidate stored at key. A value that isn't a
// candidate reads as none.
func readCandidate(ctx context.Context, key string) (*HeldJob, error) {
	value, ok, err := cache.Get[any](ctx, key)
	if err != nil || !ok {
		return nil, err
	}

	fields, _ := value.(map[string]any)
	id, _ := fields["id"].(string)
	if id == "" {
		return nil, nil
	}

	millis, _ := fields["dispatched_at"].(float64)
	name, _ := fields["name"].(string)
	if name == "" {
		name = "unknown"
	}

	return &HeldJob{ID: id, DispatchedAt: time.UnixMilli(int64(millis)), Name: name}, nil
}

func reverseKey(prefix, id string) string {
	return prefix + ":" + candidateSuffix + ":" + id
}

// clearFailedProbeCandidate listens for jobs that fail for good. Such a job
// never comes back through the middleware, so when it was the elected probe,
// Fuse drops it and the next held job takes over instead of waiting for the
// candidate to expire. Nothing here may fail the event, so errors are reported.
func (f *Fuse) clearFailedProbeCandidate(ctx context.Context, e queue.JobFailed) error {
	if !f.usesOldestJobProbe() {
		return nil
	}

	prefix := f.cfg.CachePrefix
	id := string(e.Job.ID)

	service, ok, err := cache.Get[string](ctx, reverseKey(prefix, id))
	if err == nil && ok {
		err = forgetCandidate(ctx, prefix, service, id)
	}
	if err != nil {
		laravel.Report(ctx, err)
	}

	return nil
}

func (f *Fuse) usesOldestJobProbe() bool {
	for _, service := range f.cfg.Services {
		switch service.RecoveryStrategy.(type) {
		case OldestJobProbe, *OldestJobProbe:
			return true
		}
	}

	return false
}
