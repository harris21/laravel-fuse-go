package fuse_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/web"

	fuse "github.com/harris21/laravel-fuse-go"
)

// testApp is a test application with Fuse installed, its cache store, and the
// errors it reported.
type testApp struct {
	*laraveltest.Client
	store    *flakyStore
	reported *reports
}

type reports struct {
	mu   sync.Mutex
	errs []error
}

func (r *reports) add(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *reports) all() []error {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]error(nil), r.errs...)
}

// newApp builds an application with Fuse installed on a cache store that tests
// can break, matching the PHP test suite's defaults: a 50% threshold, a 60s
// timeout and window, and 10 minimum requests.
func newApp(t testing.TB, configure func(cfg *fuse.Config), with ...laraveltest.Option) *testApp {
	t.Helper()

	app := &testApp{store: &flakyStore{MemoryStore: cache.NewMemoryStore()}, reported: &reports{}}
	if configure == nil {
		configure = func(*fuse.Config) {}
	}

	with = append([]laraveltest.Option{
		laraveltest.Env(map[string]string{"CACHE_STORE": "flaky"}),
	}, with...)

	app.Client = laraveltest.New(t, laravel.Options{
		Packages:         []laravel.Package{fuse.New(configure)},
		CacheStores:      map[string]cache.Store{"flaky": app.store},
		QueueConnections: map[string]queue.Connection{"held": {Driver: heldDriver{}}},
		Jobs:             []any{chargeJob{}, slowChargeJob{}},
		Errors: web.Errors{
			Report: func(_ context.Context, err error) { app.reported.add(err) },
		},
	}, with...)

	return app
}

// withServices configures services by name, each with the settings given.
func withServices(services map[string]fuse.Service) func(cfg *fuse.Config) {
	return func(cfg *fuse.Config) {
		for name, service := range services {
			cfg.Services[name] = service
		}
	}
}

// withEnv sets one environment variable for the test's application.
func withEnv(name, value string) laraveltest.Option {
	return laraveltest.Env(map[string]string{name: value})
}

// onQueue runs jobs on a connection that keeps released jobs, as a worker's
// would, rather than the sync connection tests use by default.
var onQueue = laraveltest.Queue("held")

func (app *testApp) breaker(service string) *fuse.CircuitBreaker {
	return fuse.NewCircuitBreaker(app.Context(), service)
}

// forceHalfOpen opens service's circuit and moves it past its timeout.
func (app *testApp) forceHalfOpen(t testing.TB, service string) *fuse.CircuitBreaker {
	t.Helper()

	breaker := app.breaker(service)
	must(breaker.ForceOpen(app.Context()))
	app.Travel(breaker.Timeout() + time.Second)
	if _, err := breaker.IsOpen(app.Context()); err != nil {
		t.Fatal(err)
	}
	if state := app.state(t, service); state != fuse.HalfOpen {
		t.Fatalf("the circuit is %s, want half_open", state)
	}

	return breaker
}

func (app *testApp) state(t testing.TB, service string) fuse.CircuitState {
	t.Helper()

	state, err := app.breaker(service).State(app.Context())
	if err != nil {
		t.Fatal(err)
	}

	return state
}

func (app *testApp) stats(t testing.TB, service string) fuse.Stats {
	t.Helper()

	stats, err := app.breaker(service).Stats(app.Context())
	if err != nil {
		t.Fatal(err)
	}

	return stats
}

// fail records n failures without an error to classify.
func (app *testApp) fail(t testing.TB, service string, n int) {
	t.Helper()

	for range n {
		if err := app.breaker(service).RecordFailure(app.Context(), nil); err != nil {
			t.Fatal(err)
		}
	}
}

func (app *testApp) succeed(t testing.TB, service string, n int) {
	t.Helper()

	for range n {
		if err := app.breaker(service).RecordSuccess(app.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func (app *testApp) put(t testing.TB, key string, value any) {
	t.Helper()

	if err := cache.Put(app.Context(), key, value, time.Hour); err != nil {
		t.Fatal(err)
	}
}

func (app *testApp) assertReported(t testing.TB, message string) {
	t.Helper()

	for _, err := range app.reported.all() {
		if err.Error() == message || errors.Is(err, errCacheDown) && message == errCacheDown.Error() {
			return
		}
	}
	t.Errorf("reported %v, want %q among them", app.reported.all(), message)
}

// must returns v, and panics when err isn't nil, for setup that can't fail.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}

	return v
}

var errCacheDown = errors.New("the cache is down")

// flakyStore is a memory store that fails every call while down, or only
// increments while incrementsFail. afterGet, when set, runs once after the
// next read of a key with its suffix, to change the cache between two steps.
type flakyStore struct {
	*cache.MemoryStore
	down           atomic.Bool
	incrementsFail atomic.Bool
	afterGet       atomic.Pointer[afterGet]
}

type afterGet struct {
	suffix string
	run    func()
}

func (s *flakyStore) err() error {
	if s.down.Load() {
		return errCacheDown
	}

	return nil
}

func (s *flakyStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.err(); err != nil {
		return nil, err
	}

	value, err := s.MemoryStore.Get(ctx, key)
	if hook := s.afterGet.Load(); hook != nil && strings.HasSuffix(key, hook.suffix) && s.afterGet.CompareAndSwap(hook, nil) {
		hook.run()
	}

	return value, err
}

func (s *flakyStore) Put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := s.err(); err != nil {
		return err
	}

	return s.MemoryStore.Put(ctx, key, value, ttl)
}

func (s *flakyStore) CompareAndSwap(ctx context.Context, key string, old, value []byte, ttl time.Duration) (bool, error) {
	if err := s.err(); err != nil {
		return false, err
	}

	return s.MemoryStore.CompareAndSwap(ctx, key, old, value, ttl)
}

func (s *flakyStore) Increment(ctx context.Context, key string, by int64) (int64, bool, error) {
	if err := s.err(); err != nil {
		return 0, false, err
	}
	if s.incrementsFail.Load() {
		return 0, false, errors.New("cache increment failed")
	}

	return s.MemoryStore.Increment(ctx, key, by)
}

func (s *flakyStore) Forget(ctx context.Context, key string) error {
	if err := s.err(); err != nil {
		return err
	}

	return s.MemoryStore.Forget(ctx, key)
}

func (s *flakyStore) AcquireLock(ctx context.Context, name, owner string, ttl time.Duration) (bool, error) {
	if err := s.err(); err != nil {
		return false, err
	}

	return s.MemoryStore.AcquireLock(ctx, name, owner, ttl)
}

func (s *flakyStore) ReleaseLock(ctx context.Context, name, owner string) (bool, error) {
	if err := s.err(); err != nil {
		return false, err
	}

	return s.MemoryStore.ReleaseLock(ctx, name, owner)
}

func (s *flakyStore) LockOwner(ctx context.Context, name string) (string, error) {
	if err := s.err(); err != nil {
		return "", err
	}

	return s.MemoryStore.LockOwner(ctx, name)
}

// heldDriver is a queue connection that accepts jobs and never runs them.
type heldDriver struct{}

func (heldDriver) Push(context.Context, string, []byte, time.Duration) error { return nil }

func (heldDriver) Reserve(context.Context, []string) (queue.Reserved, error) { return nil, nil }

func (heldDriver) Clear(context.Context, string) (int64, error) { return 0, nil }

// chargeJob calls a service, stripe unless Service names another. Err makes it
// fail with that message, or release itself, or panic.
type chargeJob struct {
	Service        string
	Err            string
	ReleaseSeconds int
}

func (j chargeJob) Middleware() []queue.Middleware {
	return []queue.Middleware{fuse.CircuitBreakerMiddleware{Service: j.service(), Release: time.Duration(j.ReleaseSeconds) * time.Second}.Handle}
}

func (j chargeJob) service() string {
	if j.Service == "" {
		return "stripe"
	}

	return j.Service
}

func (j chargeJob) Handle(context.Context) error {
	runs.Add(1)
	switch j.Err {
	case "":
		return nil
	case "release":
		return queue.Release(time.Minute)
	case "panic":
		panic("the job panicked")
	default:
		return errors.New(j.Err)
	}
}

// runs counts how many times chargeJob's Handle ran, across every test, so
// tests compare it before and after.
var runs atomic.Int32

// ignoreAll is a failure classifier that counts no error.
type ignoreAll struct{}

func (ignoreAll) ShouldCount(error) bool { return false }

// withFailingListeners adds listeners that fail on every state event.
var withFailingListeners = laraveltest.OptionFunc(func(_ testing.TB, options *laravel.Options) {
	options.Listeners = append(options.Listeners,
		laravel.Listen(func(context.Context, fuse.CircuitBreakerOpened) error {
			return errors.New("the opened listener failed")
		}),
		laravel.Listen(func(context.Context, fuse.CircuitBreakerHalfOpen) error {
			return errors.New("the half-open listener failed")
		}),
		laravel.Listen(func(context.Context, fuse.CircuitBreakerClosed) error {
			return errors.New("the closed listener failed")
		}),
	)
})
