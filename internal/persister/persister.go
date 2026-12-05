package persister

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sony/gobreaker/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pb "notification-service/gen/go/notification/v1"
	"notification-service/internal/domain"
	"notification-service/internal/kafkax"
)

var (
	written   = promauto.NewCounter(prometheus.CounterOpts{Name: "persister_written_total", Help: "Notification rows written behind Kafka."})
	batchSize = promauto.NewHistogram(prometheus.HistogramOpts{Name: "persister_batch_size", Help: "Rows per flush.", Buckets: []float64{1, 5, 10, 25, 50, 100, 200, 300, 500, 1000}})
	flushTime = promauto.NewHistogram(prometheus.HistogramOpts{Name: "persister_flush_seconds", Help: "Time to write one batch to the store.", Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5}})
	paused    = promauto.NewGauge(prometheus.GaugeOpts{Name: "persister_paused", Help: "1 while fetching is paused because the store is failing."})
)

type Writer interface {
	Write(ctx context.Context, ns []*domain.Notification) error
}

type Persister struct {
	Client   *kgo.Client
	Writer   Writer
	Log      *slog.Logger
	MaxBatch int
	MaxWait  time.Duration

	cb       *gobreaker.CircuitBreaker[struct{}]
	isPaused bool
}

// Run accumulates requested events until MaxBatch records or MaxWait, writes them, then commits their offsets.
func (p *Persister) Run(ctx context.Context) error {
	p.cb = gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        "persister-store",
		Timeout:     5 * time.Second,
		ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= 3 },
	})
	defer p.Client.AllowRebalance()
	var (
		pending []*kgo.Record
		first   time.Time
	)
	for ctx.Err() == nil {
		pollCtx := ctx
		var cancel context.CancelFunc
		if len(pending) > 0 {
			pollCtx, cancel = context.WithDeadline(ctx, first.Add(p.MaxWait))
		}
		fetches := p.Client.PollRecords(pollCtx, p.MaxBatch-len(pending))
		if cancel != nil {
			cancel()
		}
		if ctx.Err() != nil {
			break
		}
		fetches.EachError(func(t string, part int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				p.Log.Error("fetch error", "topic", t, "partition", part, "err", err)
			}
		})
		recs := fetches.Records()
		if len(pending) == 0 && len(recs) > 0 {
			first = time.Now()
		}
		pending = append(pending, recs...)
		if !ShouldFlush(len(pending), p.MaxBatch, first, p.MaxWait, time.Now()) {
			if len(pending) == 0 {
				p.Client.AllowRebalance()
			}
			continue
		}
		if err := p.flush(ctx, pending); err != nil {
			return err
		}
		pending = pending[:0]
		p.Client.AllowRebalance()
	}
	return nil
}

// ShouldFlush reports whether a batch is full or its oldest record has waited long enough.
func ShouldFlush(n, maxBatch int, first time.Time, maxWait time.Duration, now time.Time) bool {
	return n > 0 && (n >= maxBatch || now.Sub(first) >= maxWait)
}

// flush writes the batch, pausing fetches and backing off while the store fails, then commits.
func (p *Persister) flush(ctx context.Context, recs []*kgo.Record) error {
	ns := Decode(recs, p.Log)
	start := time.Now()
	for backoff := 100 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		_, err := p.cb.Execute(func() (struct{}, error) { return struct{}{}, p.Writer.Write(ctx, ns) })
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil
		}
		if !p.isPaused {
			p.Client.PauseFetchTopics(kafkax.TopicRequested)
			p.isPaused = true
			paused.Set(1)
			p.Log.Warn("store failing, pausing fetch", "err", err)
		}
		p.Client.AllowRebalance()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
	}
	if p.isPaused {
		p.Client.ResumeFetchTopics(kafkax.TopicRequested)
		p.isPaused = false
		paused.Set(0)
		p.Log.Info("store recovered, resuming fetch")
	}
	flushTime.Observe(time.Since(start).Seconds())
	batchSize.Observe(float64(len(ns)))
	written.Add(float64(len(ns)))
	if err := p.Client.CommitRecords(ctx, recs...); err != nil && ctx.Err() == nil {
		p.Log.Error("commit failed", "err", err)
	}
	return nil
}

// Decode turns requested-event records into notifications, skipping records that cannot be decoded.
func Decode(recs []*kgo.Record, log *slog.Logger) []*domain.Notification {
	out := make([]*domain.Notification, 0, len(recs))
	for _, r := range recs {
		var e pb.NotificationRequested
		if err := proto.Unmarshal(r.Value, &e); err != nil {
			log.Error("undecodable requested event", "offset", r.Offset, "err", err)
			continue
		}
		out = append(out, kafkax.FromRequested(&e))
	}
	return out
}
