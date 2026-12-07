package fuse_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/httpclient"
	"go.laravel.com/laraveltest"
	"go.laravel.com/rate"
	"go.laravel.com/web"

	fuse "github.com/harris21/laravel-fuse-go"
)

func statusError(status int) error {
	return fmt.Errorf("charging: %w", &httpclient.StatusError{Response: &httpclient.Response{Status: status, URL: &url.URL{Scheme: "https", Host: "api.stripe.com"}}})
}

func TestTheDefaultClassifier(t *testing.T) {
	cases := map[string]struct {
		err  error
		want bool
	}{
		"rate limit":       {&rate.TooManyAttemptsError{}, false},
		"429 response":     {statusError(429), false},
		"401 response":     {statusError(401), false},
		"403 response":     {statusError(403), false},
		"429 web error":    {web.Errorf(http.StatusTooManyRequests, "slow down"), false},
		"400 response":     {statusError(400), true},
		"404 response":     {statusError(404), true},
		"500 response":     {statusError(500), true},
		"503 response":     {statusError(503), true},
		"connection error": {&httpclient.ConnectionError{}, true},
		"any other error":  {errors.New("boom"), true},
		"403 web error":    {web.Errorf(http.StatusForbidden, "no"), true},
	}
	for name, c := range cases {
		if got := (fuse.DefaultFailureClassifier{}).ShouldCount(c.err); got != c.want {
			t.Errorf("%s: ShouldCount is %v, want %v", name, got, c.want)
		}
	}
}

func TestAnErrorTheClassifierIgnoresCountsOnlyAsAnAttempt(t *testing.T) {
	app := newApp(t, nil)

	for range 10 {
		if err := app.breaker("api").RecordFailure(app.Context(), statusError(429)); err != nil {
			t.Fatal(err)
		}
	}

	stats := app.stats(t, "api")
	if stats.State != fuse.Closed || stats.Attempts != 10 || stats.Failures != 0 {
		t.Errorf("stats are %+v, want a closed circuit with 10 attempts and no failures", stats)
	}
}

type idempotencyClassifier struct{}

func (idempotencyClassifier) ShouldCount(err error) bool {
	return !strings.Contains(err.Error(), "idempotency") && fuse.DefaultFailureClassifier{}.ShouldCount(err)
}

func TestACustomClassifierDecidesForItsService(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {FailureClassifier: idempotencyClassifier{}}}))

	must(0, app.breaker("stripe").RecordFailure(app.Context(), errors.New("idempotency key reused")))
	must(0, app.breaker("stripe").RecordFailure(app.Context(), statusError(401)))
	must(0, app.breaker("stripe").RecordFailure(app.Context(), errors.New("boom")))
	must(0, app.breaker("other").RecordFailure(app.Context(), errors.New("idempotency key reused")))

	if failures := app.stats(t, "stripe").Failures; failures != 1 {
		t.Errorf("stripe counted %d failures, want 1", failures)
	}
	if failures := app.stats(t, "other").Failures; failures != 1 {
		t.Errorf("a service without the classifier counted %d failures, want 1", failures)
	}
}

func TestBadSettingsStopTheApplication(t *testing.T) {
	cases := map[string]struct {
		configure func(cfg *fuse.Config)
		env       map[string]string
		want      string
	}{
		"threshold":  {configure: withServices(map[string]fuse.Service{"api": {Threshold: 120}}), want: "threshold of 120"},
		"peak hours": {configure: withServices(map[string]fuse.Service{"api": {PeakHours: &fuse.Hours{Start: 9, End: 24}}}), want: "peak hours 9 to 24"},
		"timezone":   {env: map[string]string{"FUSE_TIMEZONE": "Mars/Olympus"}, want: "FUSE_TIMEZONE"},
		"enabled":    {env: map[string]string{"FUSE_ENABLED": "maybe"}, want: "FUSE_ENABLED"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if c.configure == nil {
				c.configure = func(*fuse.Config) {}
			}
			_, err := laravel.New(laravel.Options{
				Config:   laraveltest.Config(),
				Env:      config.NewEnv(c.env),
				Packages: []laravel.Package{fuse.New(c.configure)},
			})
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("got %v, want an error about %s", err, c.want)
			}
		})
	}
}
