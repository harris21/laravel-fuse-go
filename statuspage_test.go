package fuse_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"go.laravel.com/web"

	fuse "github.com/harris21/laravel-fuse-go"
)

func statusPage(change func(cfg *fuse.Config)) func(cfg *fuse.Config) {
	return func(cfg *fuse.Config) {
		cfg.StatusPage.Enabled = true
		cfg.Services["stripe"] = fuse.Service{}
		cfg.Services["mailgun"] = fuse.Service{Threshold: 60}
		if change != nil {
			change(cfg)
		}
	}
}

var local = withEnv("APP_ENV", "local")

func TestTheStatusPageIsMissingUntilEnabled(t *testing.T) {
	app := newApp(t, nil, local)

	app.Get("/fuse").AssertNotFound()
	app.Get("/fuse/data").AssertNotFound()
}

func TestTheStatusPageOpensLocally(t *testing.T) {
	app := newApp(t, statusPage(nil), local)

	app.Get("/fuse").AssertOK().AssertSee("FUSE").AssertSee("/fuse/data")
}

func TestTheStatusPageIsForbiddenOutsideTheLocalEnvironment(t *testing.T) {
	app := newApp(t, statusPage(nil))

	app.Get("/fuse").AssertForbidden()
	app.Get("/fuse/data").AssertForbidden()
}

func TestAuthorizeDecidesWhoMayOpenThePage(t *testing.T) {
	allow := statusPage(func(cfg *fuse.Config) {
		cfg.StatusPage.Authorize = func(r *web.Request) error {
			if r.Header.Get("X-Admin") == "yes" {
				return nil
			}

			return web.Errorf(http.StatusForbidden, "admins only")
		}
	})
	app := newApp(t, allow)

	app.Get("/fuse").AssertForbidden()
	app.WithHeader("X-Admin", "yes").Get("/fuse").AssertOK()
}

func TestCustomMiddlewareReplacesTheDefaultCheck(t *testing.T) {
	open := statusPage(func(cfg *fuse.Config) {
		cfg.StatusPage.Middleware = []web.Middleware{web.MiddlewareFunc(func(r *web.Request, next web.Next) *web.Response { return next(r) })}
	})
	app := newApp(t, open)

	app.Get("/fuse").AssertOK()
}

func TestTheDataEndpointReportsEveryService(t *testing.T) {
	app := newApp(t, statusPage(nil), local)
	app.fail(t, "stripe", 10)

	app.GetJSON("/fuse/data").AssertOK().
		AssertJSONPath("services.stripe.state", "open").
		AssertJSONPath("services.mailgun.state", "closed").
		AssertJSONPath("services.mailgun.threshold", 60).
		AssertJSONPath("circuit_breaker_enabled", true).
		AssertJSONStructure(map[string]any{"services": map[string]any{"stripe": []any{"attempts", "failures", "failure_rate", "state_history", "probe_candidate"}}, "timestamp": nil})
}

func TestTheDataEndpointHandlesNoServices(t *testing.T) {
	app := newApp(t, func(cfg *fuse.Config) { cfg.StatusPage.Enabled = true }, local)

	app.GetJSON("/fuse/data").AssertOK().AssertJSONCount("services", 0)
}

func TestThePageTracksStateHistory(t *testing.T) {
	app := newApp(t, statusPage(nil), local)

	app.GetJSON("/fuse/data").AssertJSONCount("services.stripe.state_history", 0)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	app.GetJSON("/fuse/data").
		AssertJSONCount("services.stripe.state_history", 1).
		AssertJSONPath("services.stripe.state_history.0.from", "closed").
		AssertJSONPath("services.stripe.state_history.0.to", "open")
}

func TestStateHistoryIsKeptPerCachePrefix(t *testing.T) {
	app := newApp(t, statusPage(func(cfg *fuse.Config) { cfg.CachePrefix = "other" }), local)
	app.put(t, "fuse:status:history:stripe", []map[string]string{{"from": "closed", "to": "open", "time": "10:00:00"}})

	app.GetJSON("/fuse/data").AssertJSONCount("services.stripe.state_history", 0)
}

func TestTheKillSwitchShowsOnThePage(t *testing.T) {
	app := newApp(t, statusPage(nil), local)
	app.put(t, "fuse:enabled", false)

	app.GetJSON("/fuse/data").AssertJSONPath("circuit_breaker_enabled", false)
	app.Get("/fuse").AssertSee("render(initialData,  false ,")

	disabled := newApp(t, statusPage(func(cfg *fuse.Config) { cfg.Enabled = false }), local)
	disabled.GetJSON("/fuse/data").AssertJSONPath("circuit_breaker_enabled", false)
}

func TestTheStatusPageNamesItsRoutes(t *testing.T) {
	app := newApp(t, statusPage(func(cfg *fuse.Config) { cfg.StatusPage.Prefix = "ops/circuits" }), local)

	if url := app.Route("fuse.status.data"); !strings.HasSuffix(url, "/ops/circuits/data") {
		t.Errorf("fuse.status.data is %s", url)
	}
	app.Get("/ops/circuits").AssertOK().AssertSee("/ops/circuits/data")
}

func TestTheStatusPageReportsAnOutageWhenTheCacheIsDown(t *testing.T) {
	app := newApp(t, statusPage(nil), local)
	app.store.down.Store(true)

	app.GetJSON("/fuse/data").AssertServiceUnavailable().AssertJSONPath("message", "Circuit data is unavailable.")
	app.Get("/fuse").AssertOK().AssertSee("const dataAvailable =  false ;")

	if !errors.Is(app.reported.all()[0], errCacheDown) {
		t.Errorf("reported %v, want the cache error", app.reported.all())
	}
}
