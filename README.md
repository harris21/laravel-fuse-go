<p align="center">
  <img src="art/logo.png" width="400" alt="Fuse for Laravel Go">
</p>

<p align="center">
  <strong>Circuit breaker for Laravel Go queue jobs</strong>
</p>

<p align="center">
  Protect your queue workers from cascading failures when external services go down.
</p>

<p align="center">
  A port of <a href="https://github.com/harris21/laravel-fuse">Fuse for Laravel</a> to <a href="https://github.com/laravel/go-framework">Laravel Go</a>.
</p>

---

## The Problem

When Stripe goes down at 11 PM, your queue workers don't know. They keep trying to charge customers. Each job waits 30 seconds for a timeout. Then retries. Waits again. Your entire queue system freezes.

**Without Fuse:** 10,000 jobs × 30-second timeouts = 25+ hours to clear the queue.

**With Fuse:** Circuit opens after 5 failures. Queue clears in 10 seconds. Automatic recovery when the service returns.

---

## Features

- **Three-State Circuit Breaker:** CLOSED (normal), OPEN (protected), HALF-OPEN (testing recovery)
- **Intelligent Failure Classification:** 429 rate limits and auth errors don't trip the circuit
- **Peak Hours Support:** Different thresholds for business hours and off-peak hours
- **Configurable Window Tracking:** Tumbling time buckets (default 60s, tunable per service) that expire on their own, so there is nothing to clean up
- **Thundering Herd Prevention:** A cache lock makes sure only one worker probes during recovery
- **Zero Data Loss:** Jobs are released back onto the queue, not failed
- **Automatic Recovery:** The circuit tests and heals itself when services return
- **Optional Recovery Strategies:** Single-probe works out of the box; plug in your own strategy if a service needs to warm back up differently
- **Per-Service Circuits:** Separate breakers for Stripe, Mailgun, your microservices
- **Events:** Get notified on state transitions for alerting and monitoring
- **Real-Time Status Page:** Built-in monitoring dashboard with live state updates
- **Pure Laravel Go:** Uses the framework's cache and job middleware, nothing else

---

## How It Works

<p align="center">
  <img src="art/circuit-states.png" width="700" alt="Circuit Breaker States">
</p>

**CLOSED:** Normal operations. All jobs run. Failures are tracked in the background.

**OPEN:** Protection mode. After the failure threshold is exceeded, the circuit trips. Jobs are released in under a millisecond instead of waiting 30 seconds for a timeout, and no API calls are made.

**HALF-OPEN:** Testing recovery. After the timeout period, one probe job tests whether the service recovered. Success closes the circuit. Failure reopens it. If you need to, you may [customize the probe](#recovery-strategies).

If a cache call fails while Fuse decides whether a job may run, for example on a timeout, the middleware reports the error and releases the job with its `Release` delay, so that error does not count toward the job's `MaxErrors`. If the kill switch can't be read, Fuse reports that too and goes by `Config.Enabled`. On a connection that uses the `sync` driver, where a release would drop the job, the error is returned instead.

---

## Installation

```shell
go get github.com/harris21/laravel-fuse-go
```

The module is `github.com/harris21/laravel-fuse-go`, and its package is `fuse`. List it in `Packages` in `bootstrap/app.go`:

```go
package bootstrap

import (
	fuse "github.com/harris21/laravel-fuse-go"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{fuse.New()},
		// ...
	}
}
```

The package registers Fuse's settings, its `fuse:*` commands, the status page routes, and a failed-job listener. There is nothing to publish.

---

## Quick Start

Configure the service, then add the middleware to your job:

```go
// bootstrap/app.go
fuse.New(func(cfg *fuse.Config) {
	cfg.Services = map[string]fuse.Service{
		"stripe": {Timeout: 30 * time.Second, MinRequests: 5},
	}
}),
```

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
		RetryFor:  time.Hour, // Keep releasing for up to an hour
		MaxErrors: 3,         // Errors before the job fails
	}
}

func (ChargeCustomer) Middleware() []queue.Middleware {
	return []queue.Middleware{
		fuse.CircuitBreakerMiddleware{Service: "stripe", Release: 20 * time.Second}.Handle,
	}
}

func (j ChargeCustomer) Handle(ctx context.Context) error {
	// Your payment logic, unchanged
	return nil
}
```

That's it. Your job is now protected.

Every release counts toward the job's `Tries`, so don't cap the job with `Tries`. Use `RetryFor` to bound how long it may keep coming back, and `MaxErrors` for how many real errors it may hit before it fails. They play the role of `$tries = 0` and `$maxExceptions` in the PHP package.

---

## Middleware Options

`CircuitBreakerMiddleware` takes the service name and two optional overrides:

```go
fuse.CircuitBreakerMiddleware{
	Service: "stripe",
	Release: 20 * time.Second,  // Delay while the circuit is open, instead of the service's Release
	Window:  10 * time.Minute,  // Failure-tracking window, instead of the service's Window
}.Handle
```

Jobs that talk to multiple services can stack them:

```go
func (ChargeAndNotify) Middleware() []queue.Middleware {
	return []queue.Middleware{
		fuse.CircuitBreakerMiddleware{Service: "stripe"}.Handle,
		fuse.CircuitBreakerMiddleware{Service: "mailgun", Release: 30 * time.Second}.Handle,
	}
}
```

The worker runs middleware in slice order, with the first one outermost. If you have other middleware to include, add it to the same slice:

```go
func (ChargeCustomer) Middleware() []queue.Middleware {
	return []queue.Middleware{
		fuse.CircuitBreakerMiddleware{Service: "stripe"}.Handle,
		PaymentsRateLimit,
	}
}
```

---

## Configuration

Fuse reads its defaults from the environment, and you change them and add your services in the function you pass to `fuse.New`:

```go
fuse.New(func(cfg *fuse.Config) {
	// Defaults for every service. These are the built-in values.
	cfg.DefaultThreshold = 50                     // Failure rate percentage to trip the circuit
	cfg.DefaultTimeout = 60 * time.Second         // Time before testing recovery
	cfg.DefaultMinRequests = 10                   // Minimum attempts before evaluating
	cfg.DefaultRelease = 10 * time.Second         // Delay for a job while the circuit is open
	cfg.DefaultProbeLockTTL = 65 * time.Second    // How long the half-open probe lock is held
	cfg.DefaultWindow = 60 * time.Second          // Length of each failure-tracking window

	cfg.Services = map[string]fuse.Service{
		"stripe": {
			Threshold:   50,
			Timeout:     30 * time.Second,
			MinRequests: 5,
			Release:     15 * time.Second,

			// Peak hours: more tolerant during business hours
			PeakHoursThreshold: 60,
			PeakHours:          &fuse.Hours{Start: 9, End: 17},
		},
		"mailgun": {
			Threshold:   60,
			Timeout:     2 * time.Minute,
			MinRequests: 10,
			Window:      5 * time.Minute, // 5-minute window for this lower-traffic service
		},
	}
}),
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
| `Timezone` | the server's location, usually UTC | `FUSE_TIMEZONE` |
| `StatusPage.Enabled` | `false` | `FUSE_STATUS_PAGE_ENABLED` |
| `StatusPage.Prefix` | `fuse` | `FUSE_STATUS_PAGE_PREFIX` |
| `StatusPage.PollingInterval` | 2s | |

Each `Service` field you leave at zero falls back to its `Default*` value. Change `CachePrefix` when several apps share the same Redis instance. The application refuses to start when a threshold is outside 0 to 100 or a peak hour is outside 0 to 23.

Circuit state lives in the default cache store, so every worker must share it. Use `redis` or `database` in production; the `memory` store only works with a single process.

### Kill switch

Set `FUSE_ENABLED=false` to let every job run without protection. To switch Fuse off at runtime without a deploy, write the `{prefix}:enabled` cache key, which overrides the configuration:

```go
cache.Put(ctx, "fuse:enabled", false, time.Hour)
```

---

## Peak Hours

Configure different thresholds for business hours when every transaction matters:

```go
"stripe": {
	Threshold:          40,                             // Off-peak: more sensitive (40%)
	PeakHoursThreshold: 60,                             // Peak hours: more tolerant (60%)
	PeakHours:          &fuse.Hours{Start: 9, End: 17}, // 9 AM to 5 PM
},
```

During peak hours (9 AM to 5 PM), the circuit uses the higher threshold to maximize successful transactions. Outside peak hours, it uses the lower threshold for earlier protection.

Without `PeakHoursThreshold`, a service uses its `Threshold` (or `DefaultThreshold` when it sets none) at every hour of the day. With a peak threshold but no `PeakHours`, peak hours run from 9 to 17.

A peak window can cross midnight: `&fuse.Hours{Start: 22, End: 6}` covers 22:00 to 06:59. Both hours are inclusive, so an end of 17 lasts until 17:59.

Laravel Go has no application timezone, and its clock reads the server's location, which is usually UTC. Set `FUSE_TIMEZONE`, such as `FUSE_TIMEZONE=Europe/Athens`, to read them in your local time.

---

## Tracking Window

Failures are counted in fixed time windows (tumbling buckets), and the circuit only evaluates the failure rate once a window has gathered `MinRequests` attempts. This matters for low-volume services: if a service doesn't see `MinRequests` attempts within a single window, the failure rate is never checked and the circuit can't trip. The default 60-second window fits busy services. Quieter ones need a wider window so enough attempts accumulate.

Widen the window so enough samples accumulate before the bucket rolls over:

```go
"reports": {
	MinRequests: 10,
	Window:      10 * time.Minute, // long enough to gather 10 samples
},
```

Set it globally with `DefaultWindow`, per service as above, or on the middleware with `Window: 10 * time.Minute`. Counters expire on their own after twice the window, so there's nothing to clean up.

Successes count in the same window as failures. A service that had 3 successes and then fails 3 times reaches 50% at 6 attempts, not at 5 failures.

Trade-offs to keep in mind: a longer window reacts more slowly and keeps the circuit eligible to stay open longer, and because buckets are tumbling, a failure burst that straddles a boundary is split across two windows, so worst-case detection can lag by up to one window.

---

## Intelligent Failure Classification

Not all errors indicate a service is down. Fuse only counts real outages:

| Error Type | Counted as Failure? | Reason |
|------------|---------------------|--------|
| 500, 502, 503 | Yes | Server errors indicate service problems |
| Connection timeout | Yes | Service is unreachable |
| Connection refused | Yes | Service is unreachable |
| 429 Too Many Requests | No | Service is healthy, just rate limiting |
| 401 Unauthorized | No | Your API key is wrong, not a service issue |
| 403 Forbidden | No | Permission issue, not a service outage |
| 400 Bad Request | Yes | Could indicate API issues |
| 404 Not Found | Yes | Could indicate API changes |

The 401 and 403 rules apply to the HTTP client's `*httpclient.StatusError`, which `EnsureSuccessful` returns. A 429 doesn't count whether it comes from the HTTP client or from any error whose `StatusCode()` is 429, such as the rate limiter's `*rate.TooManyAttemptsError`. The excluded HTTP client statuses are in `fuse.ExcludedStatusCodes`.

This prevents false positives. A rate limit doesn't mean Stripe is down. It means you're sending too many requests.

An error that doesn't count still counts as an attempt, so it lowers the failure rate.

---

## Custom Failure Classification

The default behavior works well for most APIs, but some services deviate from HTTP standards. For example, Stripe returns `500` for idempotency errors that are actually client-side issues, not outages.

You can override the failure classification per service by implementing `FailureClassifier` and setting it on the service:

```go
"stripe": {
	Threshold:         50,
	Timeout:           30 * time.Second,
	MinRequests:       5,
	FailureClassifier: StripeFailureClassifier{},
},
```

### Building on the Default Classifier

The easiest approach is to handle your special cases and fall back to `DefaultFailureClassifier` for the rest:

```go
package fusesettings

import (
	"bytes"
	"errors"

	fuse "github.com/harris21/laravel-fuse-go"
	"go.laravel.com/httpclient"
)

type StripeFailureClassifier struct{}

func (StripeFailureClassifier) ShouldCount(err error) bool {
	// Stripe returns 500 for idempotency errors, which aren't a real outage
	if status, ok := errors.AsType[*httpclient.StatusError](err); ok &&
		bytes.Contains(status.Response.Body, []byte("idempotency")) {
		return false
	}

	return fuse.DefaultFailureClassifier{}.ShouldCount(err)
}
```

### Implementing the Interface from Scratch

For full control, implement `FailureClassifier` without the default:

```go
type CustomFailureClassifier struct{}

func (CustomFailureClassifier) ShouldCount(err error) bool {
	// Your classification logic
	return true
}
```

When no classifier is set, Fuse uses `DefaultFailureClassifier`, which follows the table above.

### Rate-limited jobs and Retry-After

The classifier keeps 429s from tripping the circuit, but that is all it does. The error itself still reaches the worker, so a rate-limited job counts one of its `MaxErrors` and retries after its `Backoff` (right away unless you set one). Three 429s in a row will fail a job that did nothing wrong, against an API that was up the whole time.

Laravel Go's worker already releases a job whose error reports 429 with a `StatusCode()` and a `Retry-After` header in seconds, such as `*rate.TooManyAttemptsError`. The HTTP client's `*httpclient.StatusError` doesn't, so a 429 from an API you call still counts as an error.

Fuse leaves this alone on purpose. When to retry a rate-limited job, and how long to wait, is retry logic; the circuit breaker's only stake in a 429 is to not mistake it for an outage. Handle the retry side with a small job middleware that reads the delay the API already gave you:

```go
package jobs

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.laravel.com/httpclient"
	"go.laravel.com/queue"
)

func ReleaseRateLimitedJobs(ctx context.Context, next func(ctx context.Context) error) error {
	err := next(ctx)

	status, ok := errors.AsType[*httpclient.StatusError](err)
	if !ok || status.Response.Status != http.StatusTooManyRequests {
		return err
	}

	delay, ok := status.Response.RetryAfter(ctx)
	if !ok {
		delay = 30 * time.Second
	}

	return queue.Release(delay)
}
```

Because the middleware releases instead of returning the error, the 429 no longer counts toward `MaxErrors` either. `RetryAfter` reads both forms of the header, seconds and an HTTP date, and the middleware falls back to 30 seconds when there is none.

List it before the circuit breaker so Fuse still sees and classifies the error:

```go
func (ChargeCustomer) Middleware() []queue.Middleware {
	return []queue.Middleware{
		ReleaseRateLimitedJobs,
		fuse.CircuitBreakerMiddleware{Service: "stripe"}.Handle,
	}
}
```

The order matters. Placed after `CircuitBreakerMiddleware`, the swallowed 429 looks like a success to the breaker, and a half-open circuit would close on a rate-limited probe.

If you would rather stop the whole service when it is rate limited, a custom classifier that counts 429s does that: enough of them trip the circuit, and every job for that service is released without an HTTP call until the timeout expires. The delay is your `Release` setting rather than the header value, and the circuit reports it as an outage, so reach for this only when sustained throttling should be treated as one.

---

## Recovery Strategies

By default, when a circuit is half-open, Fuse lets a single probe job through to test whether the service has recovered. If it succeeds, the circuit closes and traffic returns to full speed; if it fails, the circuit reopens. You don't need to configure anything for this. It's how Fuse works out of the box (`SingleProbe`).

If you would like more control over how a recovered service is tested, you may provide your own recovery strategy by implementing the `RecoveryStrategy` interface. This is entirely optional.

For example, you might warm a slow service back up gradually instead of returning to full speed on the first success:

```go
package fusesettings

import (
	"context"
	"time"

	fuse "github.com/harris21/laravel-fuse-go"
	"go.laravel.com/cache"
)

type RampUp struct{}

func (RampUp) AllowsAttempt(ctx context.Context, breaker *fuse.CircuitBreaker) (bool, error) {
	// Return true to let this half-open job through, false to release it for a later retry.
	return true, nil
}

func (RampUp) RecordSuccess(ctx context.Context, breaker *fuse.CircuitBreaker) (bool, error) {
	// Return true to fully close the circuit, false to keep testing.
	successes, err := cache.IncrementOrAdd(ctx, breaker.Key("ramp"), 1, time.Minute)

	return successes >= 3, err
}

func (RampUp) RecordFailure(ctx context.Context, breaker *fuse.CircuitBreaker) error {
	// Called when a half-open job fails. The circuit reopens around this call.
	return nil
}
```

Then set it on the service:

```go
"stripe": {RecoveryStrategy: RampUp{}},
```

Use `breaker.Key("your-suffix")` to namespace any cache keys your strategy needs. If your strategy takes a lock in `AllowsAttempt`, check `breaker.IsHalfOpen` after taking it, as `SingleProbe` does: a probe that fails reopens the circuit before it frees its lock. A strategy that also implements `JobAwareRecoveryStrategy` sees which job is asking (`ObserveHeldJob`, `AllowsAttemptFor`, `Candidate`, and `ForgetCandidate`); `OldestJobProbe` uses them.

### Where does the probe job go?

When the circuit goes half-open and the test job runs, where does that job go afterwards? Back to the top of the queue where it was, or to the bottom?

It depends on the queue driver, and the same is true for every job released while the circuit is open:

- **Redis** puts a released job in its delayed set, and moves it onto the end of the queue once the delay is up. It lands at the tail.
- **Database** keeps the same row and only pushes back its `available_at`. Workers take due jobs in row order, so a released job keeps its place among the jobs that are due.
- **SQS** hides the message for the delay, so it keeps its slot there, but SQS standard queues don't promise order to begin with.

This matters most for the probe. Say jobs A, B and C were queued in that order when the circuit opened. After the timeout, A runs as the probe and fails. The worker retries A after the job's `Backoff`, the circuit is open now, and Fuse releases it with the normal delay. B and C were released the moment the probe slot was taken, so on Redis they are already ahead of A. Which job probes next depends on which one comes due first after the timeout, and it is rarely A. Measured with three workers and 12 jobs on Redis, the first probe was job 11.

If you want the oldest held job to remain the recovery probe, switch the service to the `OldestJobProbe` strategy:

```go
"stripe": {RecoveryStrategy: fuse.OldestJobProbe{}},
```

It works like this. While the circuit is open, every held job passes through the middleware once per `Release` interval, so within one interval Fuse has seen the whole backlog. It keeps the job with the oldest dispatch time, which it reads from the job's ID: Laravel Go job IDs are UUIDv7s, created at dispatch, and they survive every release. When the circuit goes half-open, only that job is allowed to run; the rest are released as usual. If the probe fails, the same job is the probe next time. It stays the probe until it succeeds, or until it fails for good (through `MaxErrors` or `RetryFor`), at which point the next oldest job takes over.

Every admitted probe also holds a cache lock. `DefaultProbeLockTTL` is 65 seconds, and `Service.ProbeLockTTL` overrides it per service. Laravel Go gives every job a timeout (`queue.Options.Timeout`, 60 seconds unless you set it), and Fuse holds the lock for at least that timeout plus 5 seconds. Set the value higher than any probe runtime.

What this gives you, precisely:

- The oldest held job is the probe, and it stays the probe across reopen cycles. This holds with any number of workers, because the choice is made by dispatch time, not by which worker popped first.
- Jobs are ordered to the millisecond. Jobs dispatched in the same millisecond tie, and the first one Fuse sees wins.

What it does not give you:

- Jobs dispatched *during* the outage can still overtake held jobs once the circuit closes. A new job is pushed to the tail on arrival; on Redis, a held job lands behind it on its next release cycle. No circuit breaker built on releasing jobs can fully prevent that.
- Ordering among jobs that belong to the same record, such as the steps of one order. That is what job chains are for: the second job isn't dispatched until the first succeeds, so there is only ever one job of the chain in the queue.

While open, `fuse:status` and the status page show the current probe candidate. The candidate can change as Fuse sees older held jobs. Once half-open, the same field shows the elected probe. JSON uses `probe_candidate` (`{id, dispatched_at, name}`); the table uses the `Probe` column.

One cost to be aware of: if the elected job is sitting in its release delay when the timeout expires, recovery waits for it to come round, up to `Release`. That's why the strategy is opt-in.

---

## Events

Fuse dispatches events on every state transition:

```go
fuse.CircuitBreakerOpened{}
fuse.CircuitBreakerHalfOpen{}
fuse.CircuitBreakerClosed{}
```

### Listening to Events

```go
// listeners/fuse.go
package listeners

import (
	"context"
	"log/slog"

	fuse "github.com/harris21/laravel-fuse-go"
)

func AlertOnCircuitOpen(ctx context.Context, e fuse.CircuitBreakerOpened) error {
	slog.ErrorContext(ctx, "Circuit breaker opened",
		"service", e.Service,
		"failure_rate", e.FailureRate,
		"attempts", e.Attempts,
		"failures", e.Failures,
	)

	// Send Slack notification, page on-call, etc.
	return nil
}
```

Register it in `listeners.All`, which `bootstrap.Options` passes to the application:

```go
var All = []laravel.Listener{
	laravel.Listen(AlertOnCircuitOpen),
}
```

A listener that returns an error is reported, and the transition still happens.

### Event Fields

**CircuitBreakerOpened:**
- `Service`: The service name (e.g., "stripe")
- `FailureRate`: Current failure percentage, or 0 when the circuit was opened by hand
- `Attempts`: Total attempts in the window
- `Failures`: Failed attempts in the window

**CircuitBreakerHalfOpen:**
- `Service`: The service name

**CircuitBreakerClosed:**
- `Service`: The service name

### Wiring Events to Monitoring

Fuse only emits events. It deliberately doesn't log, page, or export metrics itself, so nothing about your monitoring stack needs to be known by the package. Point a listener at whichever tool you already use.

**Slack (or any webhook-based alert):**

```go
func NotifySlackOnCircuitOpen(ctx context.Context, e fuse.CircuitBreakerOpened) error {
	_, err := httpclient.RedactURL().JSON(map[string]string{
		"text": fmt.Sprintf(
			":rotating_light: Circuit breaker OPEN for *%s*: %.1f%% failure rate (%d/%d requests)",
			e.Service, e.FailureRate, e.Failures, e.Attempts,
		),
	}).EnsureSuccessful().Post(ctx, os.Getenv("SLACK_WEBHOOK_URL"))

	return err
}
```

A Slack webhook URL carries its secret in the path, so `RedactURL` keeps the path out of traces, logs and error messages.

**Metrics** (Prometheus, StatsD, OpenTelemetry): listen for `CircuitBreakerOpened` and `CircuitBreakerClosed`, and set a `circuit_open` gauge to 1 or 0 for `e.Service` with whichever metrics client your app already uses.

---

## Real-World Scenarios

### Stripe goes down at 11 PM

```go
// bootstrap/app.go
cfg.Services = map[string]fuse.Service{
	"stripe": {
		Threshold:   50,               // trip at 50% failure rate
		Timeout:     30 * time.Second, // wait 30s before probing again
		MinRequests: 5,                // need at least 5 attempts to evaluate
	},
}
```

```go
func (ChargeCustomer) JobOptions() queue.Options {
	return queue.Options{RetryFor: time.Hour, MaxErrors: 3}
}

func (ChargeCustomer) Middleware() []queue.Middleware {
	return []queue.Middleware{
		fuse.CircuitBreakerMiddleware{Service: "stripe", Release: 20 * time.Second}.Handle,
	}
}

func (j ChargeCustomer) Handle(ctx context.Context) error {
	// Charge the customer through Stripe...
	return nil
}
```

What actually happens, second by second:

1. **11:00:00 PM:** Stripe starts returning `503`s. Jobs still run at full speed; each one waits out a real timeout before failing, and every failure is tallied in the current window.
2. **11:00:04 PM:** The 5th failure lands and the failure rate crosses 50%. The circuit trips: `CircuitBreakerOpened` fires with the failure rate, attempts, and failure count for your listeners to log or alert on.
3. **11:00:04 PM onward:** Every new `ChargeCustomer` job is turned away by the middleware in under a millisecond, no HTTP call made, and is released back onto the queue with a 20s delay. Your workers stay free to process jobs for other services instead of blocking on Stripe timeouts.
4. **11:00:34 PM:** 30 seconds after opening, the next job to run is let through as a single probe. The circuit is now half-open; `CircuitBreakerHalfOpen` fires. Every other released job stays parked, because the recovery strategy only ever admits one probe at a time (see [Recovery Strategies](#recovery-strategies)).
5. **Two outcomes:**
   - **Stripe recovered:** the probe succeeds, the circuit closes, `CircuitBreakerClosed` fires, and the backlog of released jobs drains at full speed as their delays expire.
   - **Stripe is still down:** the probe fails, the circuit reopens immediately (no need to re-accumulate 5 failures), and the cycle repeats from step 4 after another 30s.

Without Fuse, all of those queued jobs would each burn a full HTTP timeout retrying Stripe directly. With it, the queue stops hammering a dead endpoint within one failure window and resumes automatically the moment Stripe answers again.

### Isolating one customer's broken webhook endpoint

A common queue pattern is delivering outbound webhooks to URLs your customers configure themselves. You don't control their uptime, and one customer's misconfigured or down endpoint shouldn't slow down deliveries to everyone else.

Fuse's circuits are keyed by the name you pass in, so naming the circuit per recipient gets you per-recipient isolation for free. No extra config is needed, since an unconfigured circuit name falls back to your `Default*` settings:

```go
type DeliverWebhook struct {
	EndpointID int64
	URL        string
	Payload    map[string]any
}

func (DeliverWebhook) JobOptions() queue.Options {
	return queue.Options{RetryFor: 24 * time.Hour, MaxErrors: 3}
}

func (j DeliverWebhook) Middleware() []queue.Middleware {
	return []queue.Middleware{
		fuse.CircuitBreakerMiddleware{
			Service: fmt.Sprintf("webhook:%d", j.EndpointID),
			Release: 30 * time.Second,
		}.Handle,
	}
}

func (j DeliverWebhook) Handle(ctx context.Context) error {
	_, err := httpclient.Timeout(5 * time.Second).
		JSON(j.Payload).
		EnsureSuccessful().
		Post(ctx, j.URL)

	return err
}
```

If endpoint `#42` starts timing out, only the `webhook:42` circuit trips. Deliveries to endpoints `#7`, `#118`, and everyone else keep flowing at full speed through the same queue, same workers, same job. They're each tracked under their own name and never see endpoint 42's failures. Once endpoint 42 recovers, its circuit closes independently, exactly like the Stripe scenario above.

**Caveat:** `fuse:status`, `fuse:open`/`fuse:close`, and the status page only know about services listed in `Config.Services`. They can't discover dynamically named circuits like `webhook:42`. If you need CLI or dashboard visibility into a specific high-traffic endpoint, add it to `Config.Services` explicitly; otherwise, inspect it in code with `fuse.NewCircuitBreaker(ctx, fmt.Sprintf("webhook:%d", id)).Stats(ctx)`.

---

## Status Page

Fuse includes a real-time monitoring dashboard that shows the state of all your circuit breakers.

<p align="center">
  <img src="art/status-page.png" width="900" alt="Fuse Status Page">
</p>

### Enable the Status Page

Add to your `.env`:

```ini
FUSE_STATUS_PAGE_ENABLED=true
```

The status page is available at `/fuse` (configurable via `FUSE_STATUS_PAGE_PREFIX`), with its data at `/fuse/data`.

### Authorization

By default, only the `local` environment may open the page, as with the PHP package's `viewFuse` gate. Set `StatusPage.Authorize` to decide yourself. It returns nil to allow the request, or an error to refuse it, such as the denial `auth.Authorize` returns for an [ability](https://github.com/laravel/go-framework/blob/v0.4.0/docs/authorization.md):

```go
// policies/fuse.go
func ViewFuse(ctx context.Context, user *models.User) error {
	if !user.IsAdmin {
		return auth.Deny("Only admins may view Fuse.")
	}

	return nil
}
```

```go
// bootstrap/app.go
fuse.New(func(cfg *fuse.Config) {
	cfg.StatusPage.Authorize = func(r *web.Request) error {
		return auth.Authorize(r, policies.ViewFuse)
	}
}),
```

If you set `StatusPage.Middleware`, your middleware replaces this check, so include your own authorization in it. `StatusPage.Enabled` applies either way: while the page is disabled, its routes aren't registered.

### Configuration

```go
fuse.New(func(cfg *fuse.Config) {
	cfg.StatusPage.Enabled = true                    // FUSE_STATUS_PAGE_ENABLED
	cfg.StatusPage.Prefix = "ops/fuse"               // FUSE_STATUS_PAGE_PREFIX
	cfg.StatusPage.Middleware = []web.Middleware{}   // Replaces Authorize (see Authorization)
	cfg.StatusPage.PollingInterval = 5 * time.Second // Frontend refresh interval
}),
```

### What It Shows

- **Circuit state** for each configured service (CLOSED, OPEN, HALF-OPEN)
- **State history** with timestamped transitions (the last 20)
- **Live stats:** attempts, failures, failure rate per window
- **Recovery info:** when the circuit opened and when it will test recovery
- **Elected probe job:** which job will test recovery, when a service uses `OldestJobProbe`
- **Auto-refresh:** polls the backend every 2 seconds (configurable)

If Fuse can't read the cache, the page says the data is unavailable and `/fuse/data` answers `503`.

---

## Console Commands

Fuse includes commands for inspecting and manually controlling circuit breakers. Run them through the Laravel CLI, such as `laravel fuse:status`, or on your built binary in production, such as `./app fuse:status`.

### Check circuit status

```shell
laravel fuse:status                # all services
laravel fuse:status stripe         # single service
laravel fuse:status --json         # JSON output
```

Outputs a table with the current state, failure rate, request counts, threshold, timeout, window, and probe for each circuit.

### Reset a circuit

```shell
laravel fuse:reset                 # all services
laravel fuse:reset stripe          # single service
```

Resets the circuit to CLOSED state and clears all stats for the current window.

### Manually open a circuit

```shell
laravel fuse:open stripe
```

Forces the circuit OPEN immediately. Useful when you know a service is down and want to protect your queue before failures accumulate. The circuit will recover automatically after the configured `Timeout`.

### Manually close a circuit

```shell
laravel fuse:close stripe
```

Forces the circuit CLOSED immediately. Useful when a service has recovered but the circuit hasn't timed out yet.

---

## Fallback Strategies

When the circuit opens, your application needs a plan. Here are common strategies:

**Return cached data:** Show last known prices, cached shipping rates, or stale product info. Slightly stale data beats an error page.

**Use a fallback service:** Switch to a backup payment provider, or show "payment pending" and queue it for later.

**Queue for later:** Fuse already does this by releasing jobs. For requests handled inline, dispatch a job to retry when the circuit closes.

**Graceful degradation:** Hide the feature entirely. Can't load recommendations? Don't show that section. The page still works.

---

## Direct Usage

Use the circuit breaker directly outside of jobs, such as in a handler:

```go
breaker := fuse.NewCircuitBreaker(ctx, "stripe")

open, err := breaker.IsOpen(ctx)
if err != nil {
	return err
}
if open {
	// Circuit is open: use fallback
	return fallbackResponse(ctx)
}

if err := charge(ctx); err != nil {
	return errors.Join(err, breaker.RecordFailure(ctx, err))
}

return breaker.RecordSuccess(ctx)
```

### Check Circuit State

Each method takes the context and also returns an error.

```go
breaker := fuse.NewCircuitBreaker(ctx, "stripe")

breaker.IsClosed(ctx)    // Normal operations
breaker.IsOpen(ctx)      // Protected, failing fast
breaker.IsHalfOpen(ctx)  // Testing recovery
breaker.State(ctx)       // fuse.Closed, fuse.Open, or fuse.HalfOpen

breaker.Stats(ctx)       // Get full statistics
breaker.Reset(ctx)       // Manually reset to closed
breaker.ForceOpen(ctx)   // Open now; reports whether the state changed
breaker.ForceClose(ctx)  // Close now; reports whether the state changed
```

---

## Differences from the PHP Package

The circuit behaves the same: the same states, windows, thresholds, events, cache keys and values, commands, and status page. The differences come from Go and Laravel Go:

- **Configuration** is set in code with `fuse.New(func(*fuse.Config))`, as Laravel Go packages do, not in `config/fuse.php`. Durations are `time.Duration`, and classifiers and strategies are values, not class names.
- **`#[UseCircuitBreaker]`** becomes the job's `Middleware()` slice, because Go has no attributes.
- **`$tries = 0` and `$maxExceptions`** become `RetryFor` and `MaxErrors`.
- **The job timeout** for the probe lock comes from the job context's deadline, which Laravel Go sets from `queue.Options.Timeout`.
- **The `viewFuse` gate and `status_page.middleware`** become `StatusPage.Authorize` and `StatusPage.Middleware`.
- **`OldestJobProbe`** dates jobs to the millisecond from their UUIDv7 ID, so jobs dispatched in the same second are ordered too. Its candidate is `{id, dispatched_at, name}` in `fuse:status --json`, where PHP has `{uuid, created_at, name}`.
- **Peak hours** read the clock in the server's location, usually UTC, unless `FUSE_TIMEZONE` is set, because Laravel Go has no application timezone setting.
- **A job that releases or deletes itself** by returning `queue.Release` or `queue.Delete` counts as a success, not a failure. Laravel Go returns these as errors, where PHP's `release()` returns normally.
- **A panicking job** counts as a failure, and the panic continues to the worker.
- **Only one probe runs per half-open period**, even when several workers race. A job that takes the probe lock after a failed probe reopened the circuit gives the lock back, and a circuit only turns half-open if its timeout has still passed under the transition lock. Without these checks, a second job could call the service right after a failed probe reopened the circuit.
- **`fuse:status`** lists services sorted by name, since Go maps have no order.

---

## Requirements

- Go 1.27.4+
- Laravel Go (`go.laravel.com`) v0.4
- Redis or the database cache store in production, so every worker shares the circuit's state and the probe lock

---

## Testing

```shell
go test -race ./...
```

---

## Credits

Built by [Harris Raftopoulos](https://x.com/harrisrafto). Ported from [Fuse for Laravel](https://github.com/harris21/laravel-fuse), built for [Laracon India 2026](https://laracon.in).

YouTube: [@harrisrafto](https://youtube.com/@harrisrafto)

Video walkthrough: [Watch on YouTube](https://www.youtube.com/watch?v=w-QKqTPbcqs)

Based on the circuit breaker pattern from Michael Nygard's *Release It!* and popularized by Martin Fowler.

---

## License

MIT
