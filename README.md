# Fuse for Laravel Go

A circuit breaker for [Laravel Go](https://github.com/laravel/go-framework) queue jobs, ported from [harris21/laravel-fuse](https://github.com/harris21/laravel-fuse).

When Stripe goes down, your workers keep calling it and each job waits for a timeout. Fuse counts failures per service. Once the failure rate crosses a threshold, it opens the circuit and releases jobs without making the call. After a timeout it lets one probe through, and it closes the circuit again when the probe succeeds.

- Three states: **closed**, **open**, and **half-open**
- 429s and HTTP client 401s and 403s don't trip the circuit
- Different thresholds for peak hours, including periods that cross midnight
- Tumbling failure windows in the cache, which expire on their own
- One probe at a time, enforced with a cache lock
- Jobs are released, not failed
- Optional `OldestJobProbe` keeps the oldest held job as the probe
- `CircuitBreakerOpened`, `CircuitBreakerHalfOpen`, and `CircuitBreakerClosed` events
- `fuse:status`, `fuse:reset`, `fuse:open`, and `fuse:close` commands
- A real-time status page

## How it works

**Closed**: every job runs, and its outcome is counted in the current window.

**Open**: once a window has at least `MinRequests` attempts and its failure rate reaches the threshold, the circuit trips. Jobs are released with the `Release` delay without running, so no call is made.

**Half-open**: after `Timeout`, one probe job runs. Success closes the circuit; failure reopens it right away.

If the cache fails while Fuse decides whether a job may run, the middleware reports the error and releases the job, so the error doesn't count toward the job's `MaxErrors`. If the kill switch can't be read, Fuse reports that too and goes by `Config.Enabled`. On the `sync` connection, where a released job never runs again, the error is returned instead.

## Installation

```shell
go get github.com/harris21/laravel-fuse-go
```

List the package in `bootstrap/app.go` and configure your services:

```go
package bootstrap

import (
	"time"

	fuse "github.com/harris21/laravel-fuse-go"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			fuse.New(func(cfg *fuse.Config) {
				cfg.Services = map[string]fuse.Service{
					"stripe": {
						Threshold:          40,
						PeakHoursThreshold: 60,
						PeakHours:          &fuse.Hours{Start: 9, End: 17},
						Timeout:            30 * time.Second,
						MinRequests:        5,
						Release:            15 * time.Second,
					},
					"mailgun": {Window: 5 * time.Minute},
					"orders":  {RecoveryStrategy: fuse.OldestJobProbe{}},
				}
			}),
		},
		// ...
	}
}
```

| Setting | Default | Environment |
| --- | --- | --- |
| `Enabled` | `true` | `FUSE_ENABLED` |
| `DefaultThreshold` | 50% | |
| `DefaultTimeout` | 60s | |
| `DefaultMinRequests` | 10 | |
| `DefaultRelease` | 10s | |
| `DefaultProbeLockTTL` | 65s | |
| `DefaultWindow` | 60s | |
| `CachePrefix` | `fuse` | `FUSE_CACHE_PREFIX` |
| `Timezone` | the clock's location, usually UTC | `FUSE_TIMEZONE` |
| `StatusPage.Enabled` | `false` | `FUSE_STATUS_PAGE_ENABLED` |
| `StatusPage.Prefix` | `fuse` | `FUSE_STATUS_PAGE_PREFIX` |
| `StatusPage.PollingInterval` | 2s | |

A zero `Service` field uses the default. The application refuses to start when a threshold is outside 0 to 100 or a peak hour is outside 0 to 23.

Circuit state lives in the default cache store, so use `database` or `redis` when you run more than one worker. Redis is recommended in production.

You can also switch Fuse off at runtime, without a deploy, by writing a falsy value to the `fuse:enabled` cache key (with your prefix).

## Protecting a job

Return the middleware's `Handle` method from the job's `Middleware`:

```go
package jobs

import (
	"context"
	"time"

	fuse "github.com/harris21/laravel-fuse-go"
	"go.laravel.com/queue"
)

type ChargeCustomer struct {
	OrderID int64
}

func (ChargeCustomer) JobOptions() queue.Options {
	return queue.Options{
		RetryFor:  24 * time.Hour, // keep releasing while the circuit is open
		MaxErrors: 3,              // errors before the job fails
		Timeout:   30 * time.Second,
	}
}

func (ChargeCustomer) Middleware() []queue.Middleware {
	return []queue.Middleware{
		fuse.CircuitBreakerMiddleware{Service: "stripe", Release: 20 * time.Second}.Handle,
	}
}

func (j ChargeCustomer) Handle(ctx context.Context) error {
	// Your payment logic, unchanged.
	return stripe.Charge(ctx, j.OrderID)
}
```

A job that talks to several services lists one middleware per service. `Release` and `Window` override the service's settings for this job:

```go
func (ChargeAndNotify) Middleware() []queue.Middleware {
	return []queue.Middleware{
		fuse.CircuitBreakerMiddleware{Service: "stripe"}.Handle,
		fuse.CircuitBreakerMiddleware{Service: "mailgun", Release: 30 * time.Second}.Handle,
		fuse.CircuitBreakerMiddleware{Service: "reports", Window: 10 * time.Minute}.Handle,
	}
}
```

Circuits are keyed by the name you pass, so `Service: "webhook:" + strconv.FormatInt(j.EndpointID, 10)` gives each customer endpoint its own circuit with the default settings. The commands and status page only show services listed in `Config.Services`.

## Peak hours

With `PeakHoursThreshold` set, that threshold applies during `PeakHours` (9:00 to 17:59 when `PeakHours` is nil), and `Threshold` applies the rest of the day. Both hours are inclusive, and `&fuse.Hours{Start: 22, End: 6}` covers 22:00 to 06:59. Peak hours are read in `Config.Timezone`, which `FUSE_TIMEZONE` sets, such as `Europe/Athens`.

## Tracking window

Failures are counted in tumbling windows of `Window` length, and the circuit only evaluates a window once it has `MinRequests` attempts. A quiet service that never gathers `MinRequests` attempts in one window can't trip, so give it a wider window. Counters expire after twice the window. A failure burst that straddles a window boundary is split across two windows, so detection can lag by up to one window.

## Failure classification

`DefaultFailureClassifier` counts every error except:

| Error | Counted? | Why |
| --- | --- | --- |
| An error with `StatusCode() == 429`, such as `*rate.TooManyAttemptsError` | No | The service is up, just rate limiting |
| `*httpclient.StatusError` with 429, 401 or 403 (`fuse.ExcludedStatusCodes`) | No | Rate limit or credentials, not an outage |
| Other `*httpclient.StatusError`s, such as 500, 502, 503, 400, 404 | Yes | |
| Connection errors and timeouts | Yes | The service is unreachable |

An uncounted error is still an attempt, so it lowers the failure rate. To change this for a service, implement `FailureClassifier` and fall back to the default for the rest:

```go
type StripeFailureClassifier struct{}

func (StripeFailureClassifier) ShouldCount(err error) bool {
	if status, ok := errors.AsType[*httpclient.StatusError](err); ok &&
		bytes.Contains(status.Response.Body, []byte("idempotency")) {
		return false // Stripe answers 500 to idempotency errors
	}

	return fuse.DefaultFailureClassifier{}.ShouldCount(err)
}
```

```go
"stripe": {FailureClassifier: StripeFailureClassifier{}},
```

### Rate-limited jobs and Retry-After

The classifier keeps 429s from tripping the circuit, but the error still reaches the worker, so it counts toward the job's `MaxErrors`. If a rate-limited job should wait for the API's `Retry-After` instead, add a job middleware before Fuse's that turns the 429 into a release. Placed after it, a swallowed 429 looks like a success to the breaker, and a half-open circuit would close on a rate-limited probe.

## Recovery strategies

By default (`SingleProbe`) a half-open circuit lets a single probe through. To test recovery differently, implement `RecoveryStrategy`:

```go
type RecoveryStrategy interface {
	// AllowsAttempt reports whether this half-open job may run.
	AllowsAttempt(ctx context.Context, breaker *fuse.CircuitBreaker) (bool, error)
	// RecordSuccess reports whether the circuit may close.
	RecordSuccess(ctx context.Context, breaker *fuse.CircuitBreaker) (bool, error)
	// RecordFailure is called when a half-open job fails. The circuit reopens around it.
	RecordFailure(ctx context.Context, breaker *fuse.CircuitBreaker) error
}
```

Use `breaker.Key("your-suffix")` for any cache keys your strategy needs. A strategy that also implements `JobAwareRecoveryStrategy` sees every held job and picks the probe by job.

### Where does the probe job go?

Released jobs go to the back of the queue, and the probe is whichever held job comes due first after the timeout, which is rarely the oldest. To keep the oldest held job as the probe, use `OldestJobProbe`:

```go
"orders": {RecoveryStrategy: fuse.OldestJobProbe{}},
```

While the circuit is open, every held job passes through the middleware once per `Release` interval, and Fuse keeps the one with the oldest dispatch time. Once half-open, only that job may run. It stays the probe until it succeeds or the job fails for good, and then the next oldest job takes over. Jobs dispatched during the outage can still overtake held jobs once the circuit closes, and if the elected job is in its release delay when the timeout expires, recovery waits up to `Release` for it. `fuse:status` and the status page show the candidate.

Every admitted probe holds a cache lock for `ProbeLockTTL`, or the job's timeout plus 5 seconds when that is longer.

## Events

Fuse dispatches `fuse.CircuitBreakerOpened` (with `Service`, `FailureRate`, `Attempts` and `Failures`), `fuse.CircuitBreakerHalfOpen` and `fuse.CircuitBreakerClosed` (with `Service`). It doesn't log or alert on its own, so listen for them:

```go
func AlertOnCircuitOpen(ctx context.Context, e fuse.CircuitBreakerOpened) error {
	slog.ErrorContext(ctx, "circuit breaker opened",
		"service", e.Service, "failure_rate", e.FailureRate,
		"attempts", e.Attempts, "failures", e.Failures)

	return nil
}
```

```go
// listeners/listeners.go
var All = []laravel.Listener{
	laravel.Listen(AlertOnCircuitOpen),
}
```

A listener's error is reported and doesn't stop the transition.

## Status page

Set `FUSE_STATUS_PAGE_ENABLED=true` to serve a real-time dashboard at `/fuse` (`FUSE_STATUS_PAGE_PREFIX` moves it). It shows each configured service's state, the last 20 transitions, the current window's counts, when the circuit opened and when it tests recovery, the probe candidate, and it refreshes every `PollingInterval`.

By default only the `local` environment may open it. Set `StatusPage.Authorize` to decide yourself, for example with an ability such as `func ViewFuse(ctx context.Context, user *models.User) error`:

```go
cfg.StatusPage.Authorize = func(r *web.Request) error {
	return auth.Authorize(r, policies.ViewFuse)
}
```

Or set `StatusPage.Middleware`, which runs in place of `Authorize`, so include your own authorization there.

## Commands

```shell
laravel fuse:status                # every configured service
laravel fuse:status stripe --json  # one service, as JSON
laravel fuse:reset [stripe]        # close and clear the current window
laravel fuse:open stripe           # open by hand; recovers after Timeout
laravel fuse:close stripe          # close by hand
```

In production, run them on your binary, such as `./app fuse:status`.

## Using the breaker directly

```go
breaker := fuse.NewCircuitBreaker(ctx, "stripe")

open, err := breaker.IsOpen(ctx)
if err != nil || open {
	return fallback(ctx)
}

if err := charge(ctx); err != nil {
	return errors.Join(err, breaker.RecordFailure(ctx, err))
}

return breaker.RecordSuccess(ctx)
```

`IsClosed`, `IsHalfOpen`, `State`, `Stats`, `Reset`, `ForceOpen` and `ForceClose` are there too.

## Differences from the PHP package

The circuit behaves the same: the same states, windows, thresholds, events, cache keys and values, commands and status page. The differences come from Go and Laravel Go:

- **Configuration** is set in code with `fuse.New(func(*fuse.Config))`, as Laravel Go packages do, not in `config/fuse.php`. Durations are `time.Duration`, and classifiers and strategies are values, not class names.
- **`#[UseCircuitBreaker]`** becomes the job's `Middleware()` slice, because Go has no attributes.
- **The job timeout** for the probe lock comes from the job context's deadline, which Laravel Go sets from `queue.Options.Timeout`.
- **The `viewFuse` gate and `status_page.middleware`** become `StatusPage.Authorize` and `StatusPage.Middleware`.
- **`OldestJobProbe`** dates jobs to the millisecond from their UUIDv7 ID, so jobs dispatched in the same second are ordered too. Its candidate is `{id, dispatched_at, name}` in `fuse:status --json`, where PHP has `{uuid, created_at, name}`.
- **Peak hours** read the clock in UTC unless `FUSE_TIMEZONE` is set, because Laravel Go has no application timezone setting for Fuse to follow.
- **A job that releases or deletes itself** by returning `queue.Release` or `queue.Delete` isn't counted as a failure. Laravel Go returns these as errors, where PHP's `release()` returns normally.
- **A panicking job** counts as a failure, and the panic continues to the worker.
- **`fuse:status`** lists services sorted by name, since Go maps have no order.

## Testing

```shell
go test -race ./...
```

## Credits

Built by [Harris Raftopoulos](https://x.com/harrisrafto). Based on the circuit breaker pattern from Michael Nygard's *Release It!*.

## License

MIT
