package fuse

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"flag"
	"fmt"
	"maps"
	"slices"
	"strings"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/date"
)

// statusCommand displays the status of circuit breakers.
type statusCommand struct {
	fuse *Fuse
	json bool
}

func (*statusCommand) Name() string        { return "fuse:status" }
func (*statusCommand) Description() string { return "Display the status of circuit breakers" }

func (s *statusCommand) Flags(flags *flag.FlagSet) {
	flags.BoolVar(&s.json, "json", false, "JSON output")
}

func (*statusCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "SERVICE", Description: "The service to show, or every service when omitted"}}
}

type serviceStatus struct {
	Service string `json:"service"`
	Stats   `json:",inline"`
}

func (s *statusCommand) Run(ctx context.Context, c *console.Console) error {
	services, ok := s.fuse.resolveServices(c)
	if !ok {
		return nil
	}

	statuses := make([]serviceStatus, 0, len(services))
	for _, service := range services {
		stats, err := NewCircuitBreaker(ctx, service).Stats(ctx)
		if err != nil {
			return err
		}
		statuses = append(statuses, serviceStatus{Service: service, Stats: stats})
	}

	if s.json {
		output, err := json.Marshal(map[string]any{"services": statuses}, jsontext.WithIndent("    "))
		if err != nil {
			return err
		}
		c.Line(string(output))

		return nil
	}

	rows := make([][]string, 0, len(statuses))
	for _, status := range statuses {
		rows = append(rows, []string{
			status.Service,
			stateLabel(c, status.State),
			fmt.Sprintf("%.1f%%", status.FailureRate),
			fmt.Sprint(status.Attempts),
			fmt.Sprint(status.Failures),
			fmt.Sprintf("%d%%", status.Threshold),
			fmt.Sprintf("%ds", status.Timeout),
			fmt.Sprintf("%ds", status.Window),
			describeProbe(ctx, status.ProbeCandidate),
		})
	}
	c.Table([]string{"Service", "State", "Failure Rate", "Requests", "Failures", "Threshold", "Timeout", "Window", "Probe"}, rows)

	return nil
}

// resetCommand resets circuit breakers to the closed state.
type resetCommand struct {
	fuse *Fuse
}

func (*resetCommand) Name() string        { return "fuse:reset" }
func (*resetCommand) Description() string { return "Reset circuit breakers to closed state" }

func (*resetCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "SERVICE", Description: "The service to reset, or every service when omitted"}}
}

func (r *resetCommand) Run(ctx context.Context, c *console.Console) error {
	services, ok := r.fuse.resolveServices(c)
	if !ok {
		return nil
	}

	for _, service := range services {
		if err := NewCircuitBreaker(ctx, service).Reset(ctx); err != nil {
			return err
		}
		c.Info(fmt.Sprintf("Circuit breaker %s has been reset to closed state", service))
	}

	return nil
}

// openCommand opens a circuit breaker by hand.
type openCommand struct {
	fuse *Fuse
}

func (*openCommand) Name() string        { return "fuse:open" }
func (*openCommand) Description() string { return "Manually open circuit breaker" }

func (*openCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "SERVICE", Description: "The service whose circuit to open", Required: true}}
}

func (o *openCommand) Run(ctx context.Context, c *console.Console) error {
	service := c.Args[0]
	if !o.fuse.isConfigured(c, service) {
		return nil
	}

	changed, err := NewCircuitBreaker(ctx, service).ForceOpen(ctx)
	if err != nil {
		return err
	}

	if changed {
		c.Info(fmt.Sprintf("Circuit breaker for %s has been manually opened.", service))
	} else {
		c.Info(fmt.Sprintf("Circuit breaker for %s was already open.", service))
	}

	return nil
}

// closeCommand closes a circuit breaker by hand.
type closeCommand struct {
	fuse *Fuse
}

func (*closeCommand) Name() string        { return "fuse:close" }
func (*closeCommand) Description() string { return "Manually close circuit breaker" }

func (*closeCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "SERVICE", Description: "The service whose circuit to close", Required: true}}
}

func (cl *closeCommand) Run(ctx context.Context, c *console.Console) error {
	service := c.Args[0]
	if !cl.fuse.isConfigured(c, service) {
		return nil
	}

	changed, err := NewCircuitBreaker(ctx, service).ForceClose(ctx)
	if err != nil {
		return err
	}

	if changed {
		c.Info(fmt.Sprintf("Circuit breaker for %s has been manually closed.", service))
	} else {
		c.Info(fmt.Sprintf("Circuit breaker for %s was already closed.", service))
	}

	return nil
}

// resolveServices returns the service named on the command line, or every
// configured service in name order. It warns and reports false when there is
// nothing to show.
func (f *Fuse) resolveServices(c *console.Console) ([]string, bool) {
	if len(c.Args) > 0 {
		return c.Args[:1], f.isConfigured(c, c.Args[0])
	}

	services := slices.Sorted(maps.Keys(f.cfg.Services))
	if len(services) == 0 {
		c.Warn("No services configured in fuse.Config")

		return nil, false
	}

	return services, true
}

func (f *Fuse) isConfigured(c *console.Console, service string) bool {
	if _, ok := f.cfg.Services[service]; !ok {
		c.Warn(fmt.Sprintf("Service '%s' is not configured in fuse.Config", service))

		return false
	}

	return true
}

func stateLabel(c *console.Console, state CircuitState) string {
	switch state {
	case Open:
		return c.Paint(console.Error, "OPEN")
	case HalfOpen:
		return c.Paint(console.Warning, "HALF-OPEN")
	default:
		return c.Paint(console.Success, "CLOSED")
	}
}

// describeProbe names the elected probe job and its age, such as
// jobs.ChargeCustomer (42s old).
func describeProbe(ctx context.Context, candidate *HeldJob) string {
	if candidate == nil {
		return "-"
	}

	age := max(date.Now(ctx).Sub(candidate.DispatchedAt), 0)

	return fmt.Sprintf("%s (%ds old)", shortName(candidate.Name), int64(age.Seconds()))
}

// shortName leaves out a job name's module path, as the queue worker's output
// does: app/jobs.ChargeCustomer becomes jobs.ChargeCustomer.
func shortName(name string) string {
	return name[strings.LastIndex(name, "/")+1:]
}
