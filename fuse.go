// Package fuse is a circuit breaker for Laravel Go queue jobs.
//
// Install it in bootstrap/app.go, configure your services, and add
// [CircuitBreakerMiddleware] to the jobs that call them:
//
//	Packages: []laravel.Package{
//		fuse.New(func(cfg *fuse.Config) {
//			cfg.Services["stripe"] = fuse.Service{Timeout: 30 * time.Second, MinRequests: 5}
//		}),
//	},
package fuse

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

//go:embed views
var views embed.FS

// Fuse is the package. Install it with [New] in laravel.Options.Packages.
type Fuse struct {
	configure []func(cfg *Config)
	cfg       Config
}

// Config is Fuse's configuration. Register reads the settings marked with an
// environment variable from the environment, then applies the functions given
// to [New].
type Config struct {
	// Enabled turns the circuit breaker on. When false, every job runs
	// without protection. FUSE_ENABLED sets it, and it defaults to true.
	Enabled bool
	// DefaultThreshold is the failure rate percentage that trips a circuit.
	// It defaults to 50.
	DefaultThreshold int
	// DefaultTimeout is how long a circuit stays open before it lets a probe
	// through. It defaults to 60 seconds.
	DefaultTimeout time.Duration
	// DefaultMinRequests is how many attempts a window needs before its
	// failure rate is evaluated. It defaults to 10.
	DefaultMinRequests int
	// DefaultRelease is how long a job waits before it runs again while its
	// circuit is open. It defaults to 10 seconds.
	DefaultRelease time.Duration
	// DefaultProbeLockTTL is how long the half-open probe lock is held. It
	// defaults to 65 seconds.
	DefaultProbeLockTTL time.Duration
	// DefaultWindow is the length of each failure-tracking window. It
	// defaults to 60 seconds.
	DefaultWindow time.Duration
	// Services holds each service's settings by name.
	Services map[string]Service
	// CachePrefix starts every cache key Fuse writes. Change it when
	// applications share a cache store. FUSE_CACHE_PREFIX sets it, and it
	// defaults to fuse.
	CachePrefix string
	// Timezone is where peak hours are read. FUSE_TIMEZONE sets it, such as
	// Europe/Athens. When nil, peak hours follow the clock's own location,
	// usually UTC.
	Timezone *time.Location
	// StatusPage configures the status page.
	StatusPage StatusPage
}

// Service is the settings of one service's circuit. A zero field uses
// [Config]'s default.
type Service struct {
	// Threshold is the failure rate percentage that trips the circuit.
	Threshold int
	// Timeout is how long the circuit stays open before it lets a probe
	// through.
	Timeout time.Duration
	// MinRequests is how many attempts a window needs before its failure rate
	// is evaluated.
	MinRequests int
	// Release is how long a job waits before it runs again while the circuit
	// is open.
	Release time.Duration
	// ProbeLockTTL is how long the half-open probe lock is held.
	ProbeLockTTL time.Duration
	// Window is the length of each failure-tracking window. Raise it for
	// low-throughput queues.
	Window time.Duration
	// PeakHoursThreshold replaces Threshold during peak hours when it isn't
	// zero.
	PeakHoursThreshold int
	// PeakHours are the hours PeakHoursThreshold applies. When nil, they run
	// from 9:00 to 17:59.
	PeakHours *Hours
	// FailureClassifier decides which errors count as failures. When nil,
	// Fuse uses [DefaultFailureClassifier].
	FailureClassifier FailureClassifier
	// RecoveryStrategy decides how the half-open circuit tests recovery.
	// When nil, Fuse uses [SingleProbe]. Use [OldestJobProbe] to keep the
	// oldest held job as the probe across recovery attempts.
	RecoveryStrategy RecoveryStrategy
}

// Hours are the first and last hour of a daily period, from 0 to 23, both
// inclusive. A Start after End gives a period that crosses midnight.
type Hours struct {
	Start, End int
}

// StatusPage configures the real-time status page.
type StatusPage struct {
	// Enabled serves the status page. FUSE_STATUS_PAGE_ENABLED sets it, and
	// it defaults to false, since the page shows operational data.
	Enabled bool
	// Prefix is the page's path. FUSE_STATUS_PAGE_PREFIX sets it, and it
	// defaults to fuse, for /fuse.
	Prefix string
	// Authorize decides who may open the page, returning nil to allow the
	// request or an error, such as a denial from auth.Authorize, to refuse
	// it. When nil, only the local environment may open the page.
	Authorize func(r *web.Request) error
	// Middleware runs on the page's routes in place of Authorize, so include
	// your own authorization, such as auth.Authenticate and a middleware that
	// checks an ability.
	Middleware []web.Middleware
	// PollingInterval is how often the page fetches fresh data. It defaults
	// to 2 seconds.
	PollingInterval time.Duration
}

// New returns the package. Each configure function changes the settings that
// the package read from the environment.
func New(configure ...func(cfg *Config)) *Fuse {
	return &Fuse{configure: configure}
}

// From returns the Fuse that ctx's application installed. It panics when the
// application doesn't list the package in laravel.Options.Packages.
func From(ctx context.Context) *Fuse {
	return laravel.ServicesOf[*Fuse](ctx)
}

// Config returns the configuration the package registered with.
func (f *Fuse) Config() Config {
	return f.cfg
}

// Register installs the package in an application.
func (f *Fuse) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := Config{
		Enabled:             env.Bool("FUSE_ENABLED", true),
		DefaultThreshold:    50,
		DefaultTimeout:      60 * time.Second,
		DefaultMinRequests:  10,
		DefaultRelease:      10 * time.Second,
		DefaultProbeLockTTL: 65 * time.Second,
		DefaultWindow:       60 * time.Second,
		Services:            map[string]Service{},
		CachePrefix:         env.String("FUSE_CACHE_PREFIX", "fuse"),
		Timezone:            env.Value[*time.Location]("FUSE_TIMEZONE", nil, time.LoadLocation),
		StatusPage: StatusPage{
			Enabled:         env.Bool("FUSE_STATUS_PAGE_ENABLED", false),
			Prefix:          env.String("FUSE_STATUS_PAGE_PREFIX", "fuse"),
			PollingInterval: 2 * time.Second,
		},
	}
	for _, change := range f.configure {
		change(&cfg)
	}
	if err := cfg.check(); err != nil {
		return err
	}
	f.cfg = cfg

	app.Services(f)
	app.Commands(&statusCommand{fuse: f}, &resetCommand{fuse: f}, &openCommand{fuse: f}, &closeCommand{fuse: f})
	app.Listeners(laravel.Listen(f.clearFailedProbeCandidate))

	if !cfg.StatusPage.Enabled {
		return nil
	}

	files, err := fs.Sub(views, "views")
	if err != nil {
		return err
	}
	app.Views("fuse", files)
	app.Web(func(route *routing.Router, _ *config.Config) {
		middleware := cfg.StatusPage.Middleware
		if len(middleware) == 0 {
			middleware = []web.Middleware{authorizeStatusPage{authorize: cfg.StatusPage.Authorize}}
		}

		page := route.Prefix("/" + cfg.StatusPage.Prefix).Middleware(middleware...)
		page.Get("/", f.showStatusPage).Name("fuse.status")
		page.Get("/data", f.showStatusData).Name("fuse.status.data")
	})

	return nil
}

// check refuses settings that can never work, so the application doesn't start
// with them.
func (cfg Config) check() error {
	for name, service := range cfg.Services {
		for _, threshold := range []int{service.Threshold, service.PeakHoursThreshold} {
			if threshold < 0 || threshold > 100 {
				return fmt.Errorf("fuse: the %s service's threshold of %d isn't a percentage from 0 to 100", name, threshold)
			}
		}

		hours := service.PeakHours
		if hours != nil && (hours.Start < 0 || hours.Start > 23 || hours.End < 0 || hours.End > 23) {
			return fmt.Errorf("fuse: the %s service's peak hours %d to %d aren't hours from 0 to 23", name, hours.Start, hours.End)
		}
	}

	return nil
}

// isEnabled reports whether Fuse protects jobs. The {prefix}:enabled cache key
// is a kill switch that overrides Config.Enabled.
func (f *Fuse) isEnabled(ctx context.Context) (bool, error) {
	value, ok, err := cache.Get[any](ctx, f.cfg.CachePrefix+":enabled")
	if err != nil || !ok || value == nil {
		return f.cfg.Enabled, err
	}

	return truthy(value), nil
}

// truthy reads a kill switch value as PHP's (bool) cast does, so 0, "0", "",
// and false all turn Fuse off.
func truthy(value any) bool {
	switch v := value.(type) {
	case bool:
		return v
	case float64:
		return v != 0
	case string:
		return v != "" && v != "0"
	case []any:
		return len(v) > 0
	case map[string]any:
		return len(v) > 0
	}

	return true
}
