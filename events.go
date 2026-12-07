package fuse

// CircuitBreakerOpened is dispatched when a circuit trips and starts holding its
// jobs back. Fuse doesn't log or alert on its own, so listen for it to page
// someone or record a metric:
//
//	func AlertOnCircuitOpen(ctx context.Context, e fuse.CircuitBreakerOpened) error {
//		slog.WarnContext(ctx, "circuit opened", "service", e.Service, "rate", e.FailureRate)
//
//		return nil
//	}
type CircuitBreakerOpened struct {
	// Service is the service's name.
	Service string
	// FailureRate is the failure percentage that tripped the circuit, or 0
	// when the circuit was opened by hand.
	FailureRate float64
	// Attempts counts the window's attempts.
	Attempts int64
	// Failures counts the window's failures.
	Failures int64
}

// CircuitBreakerHalfOpen is dispatched when an open circuit's timeout passes,
// and the circuit starts testing whether its service has recovered.
type CircuitBreakerHalfOpen struct {
	// Service is the service's name.
	Service string
}

// CircuitBreakerClosed is dispatched when a circuit closes, and its jobs run
// normally again.
type CircuitBreakerClosed struct {
	// Service is the service's name.
	Service string
}
