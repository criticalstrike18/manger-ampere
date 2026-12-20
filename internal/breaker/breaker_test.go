package breaker

import (
	"errors"
	"testing"
	"time"
)

func TestCircuitBreakerLifecycle(t *testing.T) {
	cb := New(Config{
		Name:             "test-breaker",
		FailureThreshold: 3,
		SuccessThreshold: 1,
		BaseBackoff:      50 * time.Millisecond,
		MaxBackoff:       200 * time.Millisecond,
	})

	if cb.State() != StateClosed {
		t.Fatalf("Expected initial state CLOSED, got %s", cb.State())
	}
	if !cb.Allow() {
		t.Fatalf("Expected Allow() = true when CLOSED")
	}

	testErr := errors.New("upstream timeout 504")

	// 1. First 2 failures: still closed
	tripped := cb.RecordFailure(testErr)
	if tripped || cb.State() != StateClosed {
		t.Errorf("Expected still CLOSED after 1 failure")
	}
	tripped = cb.RecordFailure(testErr)
	if tripped || cb.State() != StateClosed {
		t.Errorf("Expected still CLOSED after 2 failures")
	}

	// 2. 3rd failure: trips to OPEN
	tripped = cb.RecordFailure(testErr)
	if !tripped || cb.State() != StateOpen {
		t.Fatalf("Expected OPEN after 3 failures, got state=%s, tripped=%v", cb.State(), tripped)
	}

	// 3. Immediately after tripping: Allow() must be false
	if cb.Allow() {
		t.Errorf("Expected Allow() = false immediately after tripping to OPEN")
	}

	// 4. Wait for BaseBackoff to expire
	time.Sleep(60 * time.Millisecond)

	// Now Allow() should transition to HALF_OPEN and return true for probe
	if !cb.Allow() {
		t.Fatalf("Expected Allow() = true after backoff expired (HALF_OPEN)")
	}
	if cb.State() != StateHalfOpen {
		t.Fatalf("Expected HALF_OPEN state, got %s", cb.State())
	}

	// 5. Successful probe transitions back to CLOSED
	recovered := cb.RecordSuccess()
	if !recovered || cb.State() != StateClosed {
		t.Fatalf("Expected CLOSED after successful probe, got state=%s, recovered=%v", cb.State(), recovered)
	}
	if cb.ConsecutiveFailures() != 0 {
		t.Errorf("Expected failures reset to 0, got %d", cb.ConsecutiveFailures())
	}
}

func TestCircuitBreakerProbeFailureDoublesBackoff(t *testing.T) {
	cb := New(Config{
		Name:             "test-probe-fail",
		FailureThreshold: 2,
		SuccessThreshold: 1,
		BaseBackoff:      40 * time.Millisecond,
		MaxBackoff:       200 * time.Millisecond,
	})

	err := errors.New("502 bad gateway")
	cb.RecordFailure(err)
	cb.RecordFailure(err) // Trips to OPEN

	if cb.State() != StateOpen {
		t.Fatalf("Expected OPEN state")
	}

	time.Sleep(50 * time.Millisecond)
	if !cb.Allow() {
		t.Fatalf("Expected Allow() = true (half-open transition)")
	}

	// Probe fails!
	tripped := cb.RecordFailure(err)
	if !tripped || cb.State() != StateOpen {
		t.Fatalf("Expected re-trip to OPEN upon probe failure")
	}

	// Backoff doubled from 40ms to 80ms: after 50ms it should still be OPEN and Allow() = false
	time.Sleep(50 * time.Millisecond)
	if cb.Allow() {
		t.Errorf("Expected Allow() = false during doubled backoff (80ms total)")
	}

	time.Sleep(40 * time.Millisecond)
	if !cb.Allow() {
		t.Errorf("Expected Allow() = true after full doubled backoff elapsed")
	}
}
