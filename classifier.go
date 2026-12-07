package fuse

import (
	"errors"
	"net/http"
	"slices"

	"go.laravel.com/httpclient"
)

// FailureClassifier decides whether an error means the service is down. An
// error that doesn't count still counts as an attempt, so it lowers the
// failure rate. Set one per service with [Service].FailureClassifier, and fall
// back to [DefaultFailureClassifier] for the errors you don't handle:
//
//	type StripeFailureClassifier struct{}
//
//	func (StripeFailureClassifier) ShouldCount(err error) bool {
//		if errors.Is(err, stripe.ErrIdempotency) {
//			return false
//		}
//
//		return fuse.DefaultFailureClassifier{}.ShouldCount(err)
//	}
type FailureClassifier interface {
	// ShouldCount reports whether err counts toward the failure rate.
	ShouldCount(err error) bool
}

// ExcludedStatusCodes are the HTTP client response statuses that
// [DefaultFailureClassifier] never counts: rate limits and authentication
// problems say nothing about whether the service is up.
var ExcludedStatusCodes = []int{http.StatusTooManyRequests, http.StatusUnauthorized, http.StatusForbidden}

// DefaultFailureClassifier counts every error except a 429, such as a
// *rate.TooManyAttemptsError, and an *httpclient.StatusError whose status is in
// [ExcludedStatusCodes].
type DefaultFailureClassifier struct{}

// ShouldCount reports whether err counts toward the failure rate.
func (DefaultFailureClassifier) ShouldCount(err error) bool {
	if status, ok := errors.AsType[interface {
		error
		StatusCode() int
	}](err); ok && status.StatusCode() == http.StatusTooManyRequests {
		return false
	}

	if failed, ok := errors.AsType[*httpclient.StatusError](err); ok && failed.Response != nil {
		return !slices.Contains(ExcludedStatusCodes, failed.Response.Status)
	}

	return true
}
