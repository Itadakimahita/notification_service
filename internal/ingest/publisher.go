package ingest

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sony/gobreaker/v2"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/domain"
	"notification-service/internal/kafkax"
)

const produceTimeout = 3 * time.Second

var publishTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "accept_publish_total",
	Help: "Accept-path publishes to Kafka by result (ok, error, breaker_open).",
}, []string{"result"})

type KafkaPublisher struct {
	cl *kgo.Client
	cb *gobreaker.CircuitBreaker[struct{}]
}

// NewKafkaPublisher wraps a producer client with a breaker that fails fast after 5 consecutive produce errors.
func NewKafkaPublisher(cl *kgo.Client) *KafkaPublisher {
	return &KafkaPublisher{cl: cl, cb: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        "kafka-producer",
		Timeout:     5 * time.Second,
		ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= 5 },
	})}
}

// Publish produces the requested event with acks=all and returns ErrUnavailable when Kafka cannot take it.
func (p *KafkaPublisher) Publish(ctx context.Context, n *domain.Notification) error {
	rec, err := kafkax.RequestedRecord(n)
	if err != nil {
		return err
	}
	_, err = p.cb.Execute(func() (struct{}, error) {
		pctx, cancel := context.WithTimeout(ctx, produceTimeout)
		defer cancel()
		return struct{}{}, p.cl.ProduceSync(pctx, rec).FirstErr()
	})
	switch {
	case errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests):
		publishTotal.WithLabelValues("breaker_open").Inc()
		return ErrUnavailable
	case err != nil:
		publishTotal.WithLabelValues("error").Inc()
		return ErrUnavailable
	}
	publishTotal.WithLabelValues("ok").Inc()
	return nil
}

type RowWriter interface {
	Write(ctx context.Context, ns []*domain.Notification) error
}

type SyncPublisher struct {
	Writer RowWriter
	Next   Publisher
}

// Publish writes the row to the database first and then publishes, the synchronous dual-write baseline.
func (p *SyncPublisher) Publish(ctx context.Context, n *domain.Notification) error {
	if err := p.Writer.Write(ctx, []*domain.Notification{n}); err != nil {
		return err
	}
	return p.Next.Publish(ctx, n)
}
