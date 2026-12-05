package ingest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"

	"notification-service/internal/domain"
	"notification-service/internal/store/dynamo"
)

const (
	MaxBatch      = 1000
	batchWorkers  = 32
	maxDataBytes  = 16 * 1024
	maxScheduleIn = 90 * 24 * time.Hour
)

var (
	ErrNotFound    = errors.New("notification not found")
	ErrPersist     = errors.New("failed to persist notification")
	ErrLoad        = errors.New("failed to load notification")
	ErrUnavailable = errors.New("accept path unavailable")
	ErrOverloaded  = errors.New("overloaded")
)

// ValidationError is a client mistake in the request; transports map it to 400 / InvalidArgument.
type ValidationError struct{ msg string }

func (e *ValidationError) Error() string { return e.msg }

func invalid(format string, a ...any) error { return &ValidationError{msg: fmt.Sprintf(format, a...)} }

type Publisher interface {
	Publish(ctx context.Context, n *domain.Notification) error
}

type Reader interface {
	Get(ctx context.Context, id string) (*domain.Notification, error)
}

type Cache interface {
	Put(ctx context.Context, n *domain.Notification)
	Fill(ctx context.Context, n *domain.Notification)
	Get(ctx context.Context, id string) (*domain.Notification, bool)
}

// Input is a transport-neutral notification request.
type Input struct {
	UserID         string
	TemplateID     string
	Category       domain.Category
	Priority       domain.Priority
	Channels       []domain.Channel
	Data           map[string]string
	SendAt         *time.Time
	ExpiresAt      *time.Time
	IdempotencyKey string
}

type Result struct {
	NotificationID string
	Duplicate      bool
}

type ItemResult struct {
	Index int
	Result
	Err error
}

type Service struct {
	pub    Publisher
	reader Reader
	cache  Cache
	now    func() time.Time
}

const cacheTimeout = 50 * time.Millisecond

// New builds the Kafka-first ingestion service shared by the REST and gRPC transports; cache may be nil.
func New(pub Publisher, reader Reader, cache Cache) *Service {
	return &Service{pub: pub, reader: reader, cache: cache, now: time.Now}
}

// Accept validates one request, publishes it to Kafka and returns once the brokers acknowledged it.
func (s *Service) Accept(ctx context.Context, producer string, in Input) (Result, error) {
	ctx, span := otel.Tracer("ingest").Start(ctx, "notification.accept")
	defer span.End()
	n, err := in.Build(producer, s.now())
	if err != nil {
		return Result{}, err
	}
	n.ID = domain.NotificationID(producer, in.IdempotencyKey)
	span.SetAttributes(attribute.String("notification_id", n.ID))
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	n.TraceParent = carrier.Get("traceparent")
	if err := s.pub.Publish(ctx, n); err != nil {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		return Result{}, ErrUnavailable
	}
	if s.cache != nil {
		go s.cacheOp(func(c context.Context) { s.cache.Put(c, n) })
	}
	return Result{NotificationID: n.ID}, nil
}

// cacheOp runs a cache write detached from the request with a short timeout so it never delays the caller.
func (s *Service) cacheOp(fn func(context.Context)) {
	ctx, cancel := context.WithTimeout(context.Background(), cacheTimeout)
	defer cancel()
	fn(ctx)
}

// AcceptBatch runs Accept over items with a bounded worker pool and keeps per-item results in order.
func (s *Service) AcceptBatch(ctx context.Context, producer string, items []Input) ([]ItemResult, error) {
	if len(items) == 0 || len(items) > MaxBatch {
		return nil, invalid("items must contain 1..%d entries", MaxBatch)
	}
	results := make([]ItemResult, len(items))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(batchWorkers, len(items)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				res, err := s.Accept(ctx, producer, items[i])
				results[i] = ItemResult{Index: i, Result: res, Err: err}
			}
		}()
	}
	for i := range items {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	return results, nil
}

// Get returns a notification owned by producer from the cache or the store; other producers' notifications look missing.
func (s *Service) Get(ctx context.Context, producer, id string) (*domain.Notification, error) {
	if s.cache != nil {
		if n, ok := s.cache.Get(ctx, id); ok {
			if n.Producer != producer {
				return nil, ErrNotFound
			}
			return n, nil
		}
	}
	n, err := s.reader.Get(ctx, id)
	switch {
	case errors.Is(err, dynamo.ErrNotFound):
		return nil, ErrNotFound
	case err != nil:
		return nil, ErrLoad
	}
	if s.cache != nil {
		go s.cacheOp(func(c context.Context) { s.cache.Fill(c, n) })
	}
	if n.Producer != producer {
		return nil, ErrNotFound
	}
	return n, nil
}

// Build validates the input and converts it into a notification.
func (in Input) Build(producer string, now time.Time) (*domain.Notification, error) {
	if in.UserID == "" || len(in.UserID) > 128 {
		return nil, invalid("user_id is required (max 128 chars)")
	}
	if in.TemplateID == "" || len(in.TemplateID) > 128 {
		return nil, invalid("template_id is required (max 128 chars)")
	}
	if !in.Category.Valid() {
		return nil, invalid("category must be transactional or marketing")
	}
	if in.Priority == "" {
		in.Priority = domain.PriorityLow
		if in.Category == domain.CategoryTransactional {
			in.Priority = domain.PriorityHigh
		}
	}
	if !in.Priority.Valid() {
		return nil, invalid("priority must be high or low")
	}
	seen := map[domain.Channel]bool{}
	var channels []domain.Channel
	for _, c := range in.Channels {
		if !c.Valid() {
			return nil, invalid("unknown channel %q", c)
		}
		if !seen[c] {
			seen[c] = true
			channels = append(channels, c)
		}
	}
	size := 0
	for k, v := range in.Data {
		size += len(k) + len(v)
	}
	if size > maxDataBytes {
		return nil, invalid("data exceeds 16KB")
	}

	n := domain.NewNotification(producer, in.UserID, in.TemplateID, in.Category, in.Priority, channels, in.Data, now)
	if in.SendAt != nil {
		if in.SendAt.After(now.Add(maxScheduleIn)) {
			return nil, invalid("send_at is more than 90 days ahead")
		}
		if in.SendAt.After(now) {
			n.SendAt = in.SendAt.Unix()
		}
	}
	if in.ExpiresAt != nil {
		if !in.ExpiresAt.After(now) || in.ExpiresAt.Unix() <= n.SendAt {
			return nil, invalid("expires_at must be in the future and after send_at")
		}
		n.ExpiresAt = in.ExpiresAt.Unix()
	}
	n.ComputeTTL()
	return n, nil
}
