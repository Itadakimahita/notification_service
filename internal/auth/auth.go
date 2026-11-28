package auth

import (
	"context"
	"errors"
	"strings"
	"sync"

	"golang.org/x/time/rate"
)

var (
	ErrBadKey = errors.New("invalid api key")
	ErrQuota  = errors.New("producer quota exceeded")
)

type ctxKey struct{}

type Authenticator struct {
	keys     map[string]string
	rps      rate.Limit
	burst    int
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
}

// New maps API keys to producers and applies a per-producer token bucket.
func New(keys map[string]string, rps float64, burst int) *Authenticator {
	return &Authenticator{keys: keys, rps: rate.Limit(rps), burst: burst, limiters: map[string]*rate.Limiter{}}
}

func (a *Authenticator) limiter(producer string) *rate.Limiter {
	a.mu.Lock()
	defer a.mu.Unlock()
	l, ok := a.limiters[producer]
	if !ok {
		l = rate.NewLimiter(a.rps, a.burst)
		a.limiters[producer] = l
	}
	return l
}

// Check resolves an "ApiKey <key>" credential to its producer and spends one quota token.
func (a *Authenticator) Check(credential string) (string, error) {
	key, ok := strings.CutPrefix(credential, "ApiKey ")
	producer, known := a.keys[key]
	if !ok || !known {
		return "", ErrBadKey
	}
	if !a.limiter(producer).Allow() {
		return "", ErrQuota
	}
	return producer, nil
}

// WithProducer stores the authenticated producer in ctx.
func WithProducer(ctx context.Context, producer string) context.Context {
	return context.WithValue(ctx, ctxKey{}, producer)
}

// Producer returns the authenticated producer from ctx.
func Producer(ctx context.Context) string {
	p, _ := ctx.Value(ctxKey{}).(string)
	return p
}
