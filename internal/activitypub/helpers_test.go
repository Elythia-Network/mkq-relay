package activitypub

import (
	"testing"
	"time"
)

// fuzzDeadline bounds one call in parser tests copied from elythia.
const fuzzDeadline = 5 * time.Second

// within fails t when fn does not return before fuzzDeadline.
func within(t *testing.T, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(fuzzDeadline):
		t.Fatalf("did not return within %s", fuzzDeadline)
	}
}
