package fuse

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"html/template"
	"maps"
	"net/http"
	"slices"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/date"
	"go.laravel.com/web"
)

// historyTTL is how long the status page remembers each service's
// transitions.
const historyTTL = 24 * time.Hour

// statusPage is the data the fuse::status view receives. Override the view at
// resources/views/vendor/fuse/status.html.
type statusPage struct {
	// PollingInterval is how often the page fetches /data, in seconds.
	PollingInterval int64
	// InitialData is the services' status as JSON, as /data answers it.
	InitialData template.JS
	// DataAvailable is false when the cache couldn't be read.
	DataAvailable bool
	// CircuitBreakerEnabled reports whether Fuse protects jobs.
	CircuitBreakerEnabled bool
}

// serviceData is a service's stats with the transitions the page has seen.
type serviceData struct {
	Stats        `json:",inline"`
	StateHistory []transition `json:"state_history"`
}

type transition struct {
	From string `json:"from"`
	To   string `json:"to"`
	Time string `json:"time"`
}

type status struct {
	services map[string]serviceData
	enabled  bool
}

// showStatusPage answers GET /fuse with the status page.
func (f *Fuse) showStatusPage(r *web.Request) *web.Response {
	current, ok := f.readStatus(r)

	services := map[string]serviceData{}
	if ok {
		services = current.services
	}
	initial, err := json.Marshal(services, jsontext.EscapeForHTML(true), jsontext.EscapeForJS(true))
	if err != nil {
		return web.Fail(err)
	}

	return web.View("fuse::status", statusPage{
		PollingInterval:       int64(cmpDuration(f.cfg.StatusPage.PollingInterval, 2*time.Second) / time.Second),
		InitialData:           template.JS(initial),
		DataAvailable:         ok,
		CircuitBreakerEnabled: ok && current.enabled,
	})
}

// showStatusData answers GET /fuse/data with the services' status, which the
// page polls. It answers 503 when the cache can't be read.
func (f *Fuse) showStatusData(r *web.Request) *web.Response {
	current, ok := f.readStatus(r)
	if !ok {
		return web.JSON(map[string]string{"message": "Circuit data is unavailable."}).WithStatus(http.StatusServiceUnavailable)
	}

	return web.JSON(map[string]any{
		"services":                current.services,
		"circuit_breaker_enabled": current.enabled,
		"timestamp":               date.Now(r).Format(time.TimeOnly),
	})
}

// readStatus returns every configured service's status. When the cache can't
// be read, it reports the error and returns false.
func (f *Fuse) readStatus(ctx context.Context) (status, bool) {
	current, err := f.buildStatus(ctx)
	if err != nil {
		laravel.Report(ctx, err)

		return status{}, false
	}

	return current, true
}

func (f *Fuse) buildStatus(ctx context.Context) (status, error) {
	services := map[string]serviceData{}
	for _, name := range slices.Sorted(maps.Keys(f.cfg.Services)) {
		breaker := NewCircuitBreaker(ctx, name)
		if _, err := breaker.IsOpen(ctx); err != nil {
			return status{}, err
		}

		stats, err := breaker.Stats(ctx)
		if err != nil {
			return status{}, err
		}

		history, err := f.track(ctx, name, stats.State)
		if err != nil {
			return status{}, err
		}

		services[name] = serviceData{Stats: stats, StateHistory: history}
	}

	enabled, err := f.isEnabled(ctx)
	if err != nil {
		return status{}, err
	}

	return status{services: services, enabled: enabled}, nil
}

// track records a change from the state the page last saw, keeping the last
// 20 transitions.
func (f *Fuse) track(ctx context.Context, service string, state CircuitState) ([]transition, error) {
	lastKey := f.cfg.CachePrefix + ":status:last_state:" + service
	historyKey := f.cfg.CachePrefix + ":status:history:" + service

	last, seen, err := cache.Get[CircuitState](ctx, lastKey)
	if err != nil {
		return nil, err
	}
	history, _, err := cache.Get[[]transition](ctx, historyKey)
	if err != nil {
		return nil, err
	}
	if history == nil {
		history = []transition{}
	}

	if seen && last != state {
		history = append(history, transition{From: string(last), To: string(state), Time: date.Now(ctx).Format(time.TimeOnly)})
		history = history[max(len(history)-20, 0):]

		if err := cache.Put(ctx, historyKey, history, historyTTL); err != nil {
			return nil, err
		}
	}

	if err := cache.Put(ctx, lastKey, state, historyTTL); err != nil {
		return nil, err
	}

	return history, nil
}

// authorizeStatusPage refuses requests that Authorize refuses, and allows only
// the local environment when Authorize is nil.
type authorizeStatusPage struct {
	authorize func(r *web.Request) error
}

func (m authorizeStatusPage) Handle(r *web.Request, next web.Next) *web.Response {
	if m.authorize == nil {
		if config.From(r).App.Env != config.Local {
			return web.Abort(http.StatusForbidden)
		}

		return next(r)
	}

	if err := m.authorize(r); err != nil {
		return web.Fail(err)
	}

	return next(r)
}
