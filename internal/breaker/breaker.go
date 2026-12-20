package breaker

import (
	"sync"
	"time"
)

// State represents the current lifecycle phase of the circuit breaker
type State string

const (
	StateClosed   State = "CLOSED"
	StateOpen     State = "OPEN"
	StateHalfOpen State = "HALF_OPEN"
)

// Config configures circuit breaker thresholds and backoff parameters
type Config struct {
	Name             string
	FailureThreshold int
	SuccessThreshold int
	BaseBackoff      time.Duration
	MaxBackoff       time.Duration
}

// CircuitBreaker guards remote services against cascading failures during outages
type CircuitBreaker struct {
	mu                   sync.RWMutex
	name                 string
	state                State
	failureThreshold     int
	successThreshold     int
	baseBackoff          time.Duration
	maxBackoff           time.Duration
	consecutiveFailures  int
	consecutiveSuccesses int
	currentBackoff       time.Duration
	nextRetryTime        time.Time
	lastError            error
	lastStateChange      time.Time
}

// New creates a configured CircuitBreaker instance
func New(cfg Config) *CircuitBreaker {
	failureThreshold := cfg.FailureThreshold
	if failureThreshold <= 0 {
		failureThreshold = 3
	}
	successThreshold := cfg.SuccessThreshold
	if successThreshold <= 0 {
		successThreshold = 1
	}
	baseBackoff := cfg.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = 30 * time.Second
	}
	maxBackoff := cfg.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = 10 * time.Minute
	}
	if maxBackoff < baseBackoff {
		maxBackoff = baseBackoff
	}

	return &CircuitBreaker{
		name:             cfg.Name,
		state:            StateClosed,
		failureThreshold: failureThreshold,
		successThreshold: successThreshold,
		baseBackoff:      baseBackoff,
		maxBackoff:       maxBackoff,
		currentBackoff:   baseBackoff,
		lastStateChange:  time.Now(),
	}
}

// Name returns the identifier of the circuit breaker
func (cb *CircuitBreaker) Name() string {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.name
}

// Allow determines if a request or worker cycle should be permitted to execute
func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := time.Now()

	switch cb.state {
	case StateClosed:
		return true

	case StateOpen:
		if now.After(cb.nextRetryTime) {
			// Transition to Half-Open for probe attempt
			cb.state = StateHalfOpen
			cb.consecutiveSuccesses = 0
			cb.lastStateChange = now
			return true
		}
		return false

	case StateHalfOpen:
		// In Half-Open, allow single probe attempt
		return true

	default:
		return true
	}
}

// RecordSuccess records a successful upstream interaction
// Returns true if the circuit just transitioned back to StateClosed
func (cb *CircuitBreaker) RecordSuccess() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveFailures = 0
	cb.lastError = nil

	if cb.state == StateHalfOpen {
		cb.consecutiveSuccesses++
		if cb.consecutiveSuccesses >= cb.successThreshold {
			cb.state = StateClosed
			cb.currentBackoff = cb.baseBackoff
			cb.lastStateChange = time.Now()
			return true
		}
	} else if cb.state == StateOpen {
		cb.state = StateClosed
		cb.currentBackoff = cb.baseBackoff
		cb.lastStateChange = time.Now()
		return true
	}

	return false
}

// RecordFailure records a failed upstream interaction
// Returns true if the circuit just transitioned to StateOpen
func (cb *CircuitBreaker) RecordFailure(err error) bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.lastError = err
	now := time.Now()

	if cb.state == StateHalfOpen {
		// Probe failed: double backoff and trip back to OPEN immediately
		cb.state = StateOpen
		cb.currentBackoff *= 2
		if cb.currentBackoff > cb.maxBackoff {
			cb.currentBackoff = cb.maxBackoff
		}
		cb.nextRetryTime = now.Add(cb.currentBackoff)
		cb.lastStateChange = now
		return true
	}

	cb.consecutiveFailures++
	if cb.state == StateClosed && cb.consecutiveFailures >= cb.failureThreshold {
		cb.state = StateOpen
		cb.currentBackoff = cb.baseBackoff
		cb.nextRetryTime = now.Add(cb.currentBackoff)
		cb.lastStateChange = now
		return true
	}

	return false
}

// State returns the current State
func (cb *CircuitBreaker) State() State {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state
}

// NextRetry returns when the breaker will attempt its next probe
func (cb *CircuitBreaker) NextRetry() time.Time {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.nextRetryTime
}

// ConsecutiveFailures returns how many consecutive failures have occurred
func (cb *CircuitBreaker) ConsecutiveFailures() int {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.consecutiveFailures
}

// LastError returns the last error recorded
func (cb *CircuitBreaker) LastError() error {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.lastError
}
