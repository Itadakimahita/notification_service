package overload

import (
	"context"
	"errors"
	"math"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apiv1 "notification-service/gen/go/notification/api/v1"
)

var ErrOverloaded = errors.New("overloaded")

const (
	minLimit     = 20
	maxLimit     = 2000
	initialLimit = 200
	lowShare     = 0.7
	shortWindow  = 10
	longWindow   = 600
	smoothing    = 0.2
)

var (
	limitGauge    = promauto.NewGauge(prometheus.GaugeOpts{Name: "limiter_limit", Help: "Current adaptive concurrency limit."})
	inflightGauge = promauto.NewGauge(prometheus.GaugeOpts{Name: "limiter_inflight", Help: "Requests currently admitted."})
	rejected      = promauto.NewCounterVec(prometheus.CounterOpts{Name: "limiter_rejected_total", Help: "Requests shed by the limiter."}, []string{"priority"})
)

// Limiter is a Gradient2-style adaptive concurrency limit with a share reserved for high priority.
type Limiter struct {
	mu       sync.Mutex
	disabled bool
	limit    float64
	inflight int
	shortRTT float64
	longRTT  float64
	now      func() time.Time
}

// New builds a limiter; LIMITER=off admits everything.
func New() *Limiter {
	l := &Limiter{disabled: os.Getenv("LIMITER") == "off", limit: initialLimit, now: time.Now}
	limitGauge.Set(l.limit)
	return l
}

// Acquire admits a request or returns ErrOverloaded; low priority may only use 70% of the limit.
func (l *Limiter) Acquire(high bool) (func(ok bool), error) {
	l.mu.Lock()
	ceiling := l.limit
	if !high {
		ceiling = l.limit * lowShare
	}
	if !l.disabled && float64(l.inflight) >= ceiling {
		l.mu.Unlock()
		prio := "low"
		if high {
			prio = "high"
		}
		rejected.WithLabelValues(prio).Inc()
		return nil, ErrOverloaded
	}
	l.inflight++
	inflightGauge.Set(float64(l.inflight))
	l.mu.Unlock()

	start := l.now()
	var once sync.Once
	return func(ok bool) {
		once.Do(func() { l.release(l.now().Sub(start), ok) })
	}, nil
}

// release frees a slot and, for successful requests only, updates the RTT averages and the limit.
func (l *Limiter) release(rtt time.Duration, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inflight--
	inflightGauge.Set(float64(l.inflight))
	if !ok {
		return
	}
	sample := float64(rtt)
	if sample <= 0 {
		sample = 1
	}
	if l.shortRTT == 0 {
		l.shortRTT, l.longRTT = sample, sample
	}
	l.shortRTT += (sample - l.shortRTT) * 2 / (shortWindow + 1)
	l.longRTT += (sample - l.longRTT) * 2 / (longWindow + 1)
	gradient := math.Max(0.5, math.Min(1, l.longRTT/l.shortRTT))
	newLimit := l.limit*gradient + math.Sqrt(l.limit)
	l.limit = math.Max(minLimit, math.Min(maxLimit, l.limit*(1-smoothing)+newLimit*smoothing))
	limitGauge.Set(l.limit)
}

// Limit returns the current limit.
func (l *Limiter) Limit() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

// isHigh decides a gRPC request's priority: explicit high, transactional category, reads, or an all-high batch.
func isHigh(req any) bool {
	switch r := req.(type) {
	case *apiv1.CreateNotificationRequest:
		return createIsHigh(r)
	case *apiv1.BatchCreateNotificationsRequest:
		for _, it := range r.GetItems() {
			if !createIsHigh(it) {
				return false
			}
		}
		return len(r.GetItems()) > 0
	default:
		return true
	}
}

func createIsHigh(r *apiv1.CreateNotificationRequest) bool {
	switch r.GetPriority() {
	case "high":
		return true
	case "low":
		return false
	}
	return r.GetCategory() == "transactional"
}

// UnaryInterceptor sheds gRPC requests with RESOURCE_EXHAUSTED when the limiter rejects them.
func UnaryInterceptor(l *Limiter) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		release, err := l.Acquire(isHigh(req))
		if err != nil {
			return nil, status.Error(codes.ResourceExhausted, "overloaded")
		}
		resp, err := h(ctx, req)
		release(err == nil)
		return resp, err
	}
}
