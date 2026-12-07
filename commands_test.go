package fuse_test

import (
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"go.laravel.com/eventtest"

	fuse "github.com/harris21/laravel-fuse-go"
)

var twoServices = withServices(map[string]fuse.Service{
	"stripe":  {Threshold: 50, Timeout: 30 * time.Second},
	"mailgun": {Threshold: 60, Timeout: 120 * time.Second},
})

func TestStatusShowsEveryConfiguredService(t *testing.T) {
	app := newApp(t, twoServices)

	app.Command("fuse:status").AssertSuccessful().
		AssertOutputContains("stripe").AssertOutputContains("mailgun").
		AssertOutputContains("CLOSED").AssertOutputContains("120s")
}

func TestStatusShowsOneService(t *testing.T) {
	app := newApp(t, twoServices)

	app.Command("fuse:status stripe").AssertSuccessful().
		AssertOutputContains("stripe").AssertOutputMissing("mailgun")
}

func TestCommandsWarnAboutAServiceThatIsNotConfigured(t *testing.T) {
	app := newApp(t, twoServices)

	for _, command := range []string{"fuse:status", "fuse:reset", "fuse:open", "fuse:close"} {
		app.Command(command + " unknown").AssertSuccessful().
			AssertErrorOutputContains("Service 'unknown' is not configured")
	}
}

func TestCommandsWarnWhenNoServicesAreConfigured(t *testing.T) {
	app := newApp(t, nil)

	app.Command("fuse:status").AssertSuccessful().AssertErrorOutputContains("No services configured")
	app.Command("fuse:reset").AssertSuccessful().AssertErrorOutputContains("No services configured")
}

func TestResetClosesOneOrEveryCircuit(t *testing.T) {
	app := newApp(t, twoServices)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	must(app.breaker("mailgun").ForceOpen(app.Context()))

	app.Command("fuse:reset stripe").AssertSuccessful().AssertErrorOutputContains("Circuit breaker stripe has been reset to closed state")
	if app.state(t, "stripe") != fuse.Closed || app.state(t, "mailgun") != fuse.Open {
		t.Fatalf("stripe is %s and mailgun %s, want closed and open", app.state(t, "stripe"), app.state(t, "mailgun"))
	}

	app.Command("fuse:reset").AssertSuccessful().AssertErrorOutputContains("Circuit breaker mailgun has been reset")
	if app.state(t, "mailgun") != fuse.Closed {
		t.Errorf("mailgun is %s, want closed", app.state(t, "mailgun"))
	}
}

func TestOpenAndCloseChangeTheCircuitOnceAndSayWhenNothingChanged(t *testing.T) {
	app := newApp(t, twoServices)
	dispatched := eventtest.New(app.Client)

	app.Command("fuse:open stripe").AssertErrorOutputContains("Circuit breaker for stripe has been manually opened.")
	app.Command("fuse:open stripe").AssertErrorOutputContains("Circuit breaker for stripe was already open.")
	dispatched.AssertDispatchedTimes[fuse.CircuitBreakerOpened](1)

	app.Command("fuse:close stripe").AssertErrorOutputContains("Circuit breaker for stripe has been manually closed.")
	app.Command("fuse:close stripe").AssertErrorOutputContains("Circuit breaker for stripe was already closed.")
	dispatched.AssertDispatchedTimes[fuse.CircuitBreakerClosed](1)

	if stats := app.stats(t, "stripe"); stats.OpenedAt != nil {
		t.Errorf("opened_at survived closing: %d", *stats.OpenedAt)
	}
}

func TestAManuallyOpenedCircuitStillRecoversAfterItsTimeout(t *testing.T) {
	app := newApp(t, twoServices)
	app.Command("fuse:open stripe").AssertSuccessful()

	app.Travel(31 * time.Second)

	if open := must(app.breaker("stripe").IsOpen(app.Context())); open {
		t.Error("the circuit is still open after its timeout")
	}
}

func TestStatusPrintsJSON(t *testing.T) {
	app := newApp(t, twoServices)
	app.Freeze()
	app.Command("fuse:open stripe").AssertSuccessful()

	result := app.Command("fuse:status --json").AssertSuccessful()

	var out struct {
		Services []map[string]any `json:"services"`
	}
	if err := json.Unmarshal([]byte(result.Stdout), &out); err != nil {
		t.Fatalf("the output isn't JSON: %v\n%s", err, result.Stdout)
	}
	if len(out.Services) != 2 || out.Services[0]["service"] != "mailgun" || out.Services[1]["service"] != "stripe" {
		t.Fatalf("services are %v, want mailgun then stripe", out.Services)
	}
	stripe := out.Services[1]
	for _, key := range []string{"state", "failure_rate", "attempts", "failures", "threshold", "min_requests", "timeout", "window", "opened_at", "recovery_at", "probe_candidate"} {
		if _, ok := stripe[key]; !ok {
			t.Errorf("stripe's status has no %s: %v", key, stripe)
		}
	}
	if stripe["state"] != "open" || stripe["recovery_at"] != float64(app.Now().Unix()+30) {
		t.Errorf("stripe is %v, recovering at %v, want open at %d", stripe["state"], stripe["recovery_at"], app.Now().Unix()+30)
	}
	if !strings.Contains(result.Stdout, "\n    ") {
		t.Error("the JSON isn't indented")
	}
}

func TestStatusShowsTheElectedProbe(t *testing.T) {
	app := newApp(t, withServices(map[string]fuse.Service{"stripe": {RecoveryStrategy: fuse.OldestJobProbe{}}}), onQueue)
	must(app.breaker("stripe").ForceOpen(app.Context()))
	app.Attempt(chargeJob{}).AssertReleased()
	app.Travel(42 * time.Second)

	app.Command("fuse:status").AssertOutputContains("laravel-fuse-go_test.chargeJob (42s old)")

	result := app.Command("fuse:status --json")
	if !strings.Contains(result.Stdout, `"dispatched_at"`) || !strings.Contains(result.Stdout, `"name": "github.com/harris21/laravel-fuse-go_test.chargeJob"`) {
		t.Errorf("the JSON doesn't include the candidate:\n%s", result.Stdout)
	}
}
