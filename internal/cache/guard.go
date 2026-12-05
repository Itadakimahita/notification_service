package cache

import (
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
)

var errCacheDown = errors.New("cache unavailable")

var (
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cache_requests_total",
		Help: "Cache lookups and writes by cache and result.",
	}, []string{"cache", "result"})
	breakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cache_breaker_state",
		Help: "Cache circuit breaker state: 0 closed, 1 half-open, 2 open.",
	}, []string{"cache"})
)

// Count records one cache event for the cache_requests_total metric.
func Count(cache, result string) { requests.WithLabelValues(cache, result).Inc() }

// NewClient builds a Redis client for disposable cache data with tight timeouts so a slow cache never slows callers.
func NewClient(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  200 * time.Millisecond,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
		PoolTimeout:  50 * time.Millisecond,
		PoolSize:     64,
		MaxRetries:   -1,
	})
}

type Guard struct {
	name string
	cb   *gobreaker.CircuitBreaker[struct{}]
}

// NewGuard builds a circuit breaker that opens after repeated cache failures and probes again after a short pause.
func NewGuard(name string) *Guard {
	g := &Guard{name: name}
	g.cb = gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        "cache-" + name,
		MaxRequests: 1,
		Timeout:     2 * time.Second,
		ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= 5 },
		IsSuccessful: func(err error) bool {
			return err == nil || errors.Is(err, redis.Nil)
		},
		OnStateChange: func(_ string, _, to gobreaker.State) {
			breakerState.WithLabelValues(name).Set(float64(to))
		},
	})
	breakerState.WithLabelValues(name).Set(0)
	return g
}

// Do runs fn through the breaker; an open breaker returns errCacheDown without touching Redis.
func (g *Guard) Do(fn func() error) error {
	if g == nil {
		return fn()
	}
	_, err := g.cb.Execute(func() (struct{}, error) { return struct{}{}, fn() })
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		Count(g.name, "bypass")
		return errCacheDown
	}
	return err
}
