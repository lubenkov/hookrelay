package delivery

import (
	"sync"
	"sync/atomic"
	"time"
)

type BreakerState int

const (
	BreakerClosed BreakerState = iota
	BreakerOpen
	BreakerHalfOpen
)

type BreakerConfig struct {
	ConsecutiveFailures int
	FailureRatio        float64
	MinRequests         int
	Window              int
	Cooldown            time.Duration
}

type Breaker struct {
	mu               sync.Mutex
	config           BreakerConfig
	state            BreakerState
	consecutive      int
	failures         int
	results          []bool
	next             int
	openedAt         time.Time
	halfOpenInFlight bool
	now              func() time.Time
}

func NewBreaker(config BreakerConfig) *Breaker {
	return newBreaker(config, time.Now)
}

func newBreaker(config BreakerConfig, now func() time.Time) *Breaker {
	if config.Window < 1 {
		config.Window = 1
	}
	if config.MinRequests < 1 {
		config.MinRequests = 1
	}
	if config.MinRequests > config.Window {
		config.MinRequests = config.Window
	}
	if config.ConsecutiveFailures < 1 {
		config.ConsecutiveFailures = 1
	}
	if config.FailureRatio <= 0 || config.FailureRatio > 1 {
		config.FailureRatio = 1
	}
	if config.Cooldown <= 0 {
		config.Cooldown = time.Second
	}
	if now == nil {
		now = time.Now
	}
	return &Breaker{
		config:  config,
		results: make([]bool, 0, config.Window),
		now:     now,
	}
}

func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BreakerClosed:
		return true
	case BreakerOpen:
		if b.now().Sub(b.openedAt) < b.config.Cooldown {
			return false
		}
		b.state = BreakerHalfOpen
		b.halfOpenInFlight = true
		return true
	default:
		if b.halfOpenInFlight {
			return false
		}
		b.halfOpenInFlight = true
		return true
	}
}

func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BreakerOpen:
		return
	case BreakerHalfOpen:
		b.state = BreakerClosed
		b.halfOpenInFlight = false
		b.resetWindow()
		b.consecutive = 0
		return
	default:
		b.consecutive = 0
		b.record(false)
	}
}

func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BreakerOpen:
		return
	case BreakerHalfOpen:
		b.trip()
		return
	default:
		b.consecutive++
		b.record(true)
		if b.consecutive >= b.config.ConsecutiveFailures || b.ratioExceeded() {
			b.trip()
		}
	}
}

func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

func (b *Breaker) excluded() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BreakerOpen:
		return b.now().Sub(b.openedAt) < b.config.Cooldown
	case BreakerHalfOpen:
		return b.halfOpenInFlight
	default:
		return false
	}
}

func (b *Breaker) record(failure bool) {
	if len(b.results) < b.config.Window {
		b.results = append(b.results, failure)
	} else {
		if b.results[b.next] {
			b.failures--
		}
		b.results[b.next] = failure
		b.next = (b.next + 1) % b.config.Window
	}
	if failure {
		b.failures++
	}
}

func (b *Breaker) ratioExceeded() bool {
	if len(b.results) < b.config.MinRequests {
		return false
	}
	return float64(b.failures)/float64(len(b.results)) >= b.config.FailureRatio
}

func (b *Breaker) trip() {
	b.state = BreakerOpen
	b.openedAt = b.now()
	b.halfOpenInFlight = false
}

func (b *Breaker) resetWindow() {
	b.results = b.results[:0]
	b.next = 0
	b.failures = 0
}

type Breakers struct {
	mu      sync.Mutex
	config  BreakerConfig
	items   map[string]*Breaker
	now     func() time.Time
	enabled atomic.Bool
}

func NewBreakers(config BreakerConfig) *Breakers {
	return newBreakers(config, time.Now)
}

func newBreakers(config BreakerConfig, now func() time.Time) *Breakers {
	breakers := &Breakers{
		config: config,
		items:  make(map[string]*Breaker),
		now:    now,
	}
	breakers.enabled.Store(true)
	return breakers
}

func (bs *Breakers) Disable() {
	bs.enabled.Store(false)
}

func (bs *Breakers) Allow(endpointID string) bool {
	if !bs.enabled.Load() {
		return true
	}
	return bs.breaker(endpointID).Allow()
}

func (bs *Breakers) Success(endpointID string) {
	if !bs.enabled.Load() {
		return
	}
	bs.breaker(endpointID).Success()
}

func (bs *Breakers) Failure(endpointID string) {
	if !bs.enabled.Load() {
		return
	}
	bs.breaker(endpointID).Failure()
}

func (bs *Breakers) State(endpointID string) BreakerState {
	return bs.breaker(endpointID).State()
}

func (bs *Breakers) OpenEndpoints() []string {
	if !bs.enabled.Load() {
		return nil
	}
	bs.mu.Lock()
	defer bs.mu.Unlock()
	open := make([]string, 0)
	for id, breaker := range bs.items {
		if breaker.excluded() {
			open = append(open, id)
		}
	}
	return open
}

func (bs *Breakers) OpenCount() int {
	if !bs.enabled.Load() {
		return 0
	}
	bs.mu.Lock()
	defer bs.mu.Unlock()
	count := 0
	for _, breaker := range bs.items {
		if breaker.excluded() {
			count++
		}
	}
	return count
}

func (bs *Breakers) breaker(endpointID string) *Breaker {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	breaker, ok := bs.items[endpointID]
	if !ok {
		breaker = newBreaker(bs.config, bs.now)
		bs.items[endpointID] = breaker
	}
	return breaker
}
