package grpcapi

import (
	"context"
	"errors"
	"os"
	"path"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	apiv1 "notification-service/gen/go/notification/api/v1"
	"notification-service/internal/auth"
	"notification-service/internal/domain"
	"notification-service/internal/ingest"
)

var requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "grpc_request_duration_seconds",
	Help:    "gRPC request latency by method and status code.",
	Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
}, []string{"method", "code"})

type server struct {
	apiv1.UnimplementedNotificationServiceServer
	ingest *ingest.Service
}

// New builds a gRPC server exposing the same ingestion API as the REST transport.
func New(svc *ingest.Service, a *auth.Authenticator, opts ...grpc.ServerOption) *grpc.Server {
	opts = append(opts, grpc.ChainUnaryInterceptor(metrics, authInterceptor(a)))
	g := grpc.NewServer(opts...)
	apiv1.RegisterNotificationServiceServer(g, &server{ingest: svc})
	return g
}

// metrics records latency per method, mirroring httpx.Metrics.
func metrics(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := h(ctx, req)
	requestDuration.WithLabelValues(path.Base(info.FullMethod), status.Code(err).String()).Observe(time.Since(start).Seconds())
	return resp, err
}

// authInterceptor authenticates the "authorization" metadata and enforces the producer quota.
func authInterceptor(a *auth.Authenticator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		var credential string
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if v := md.Get("authorization"); len(v) > 0 {
				credential = v[0]
			}
		}
		producer, err := a.Check(credential)
		switch {
		case errors.Is(err, auth.ErrBadKey):
			return nil, status.Error(codes.Unauthenticated, err.Error())
		case errors.Is(err, auth.ErrQuota):
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		return h(auth.WithProducer(ctx, producer), req)
	}
}

// KeepaliveFromEnv caps connection age (GRPC_MAX_CONN_AGE, default 30s) so clients reconnect and spread over new pods.
func KeepaliveFromEnv() grpc.ServerOption {
	age := 30 * time.Second
	if d, err := time.ParseDuration(os.Getenv("GRPC_MAX_CONN_AGE")); err == nil && d > 0 {
		age = d
	}
	return grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionAge: age, MaxConnectionAgeGrace: 10 * time.Second})
}

// toStatus maps service errors to gRPC status codes.
func toStatus(ctx context.Context, err error) error {
	var ve *ingest.ValidationError
	switch {
	case errors.As(err, &ve):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ingest.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ingest.ErrUnavailable):
		_ = grpc.SetHeader(ctx, metadata.Pairs("retry-after", "1"))
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, ingest.ErrOverloaded):
		_ = grpc.SetHeader(ctx, metadata.Pairs("retry-after", "1"))
		return status.Error(codes.ResourceExhausted, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func (s *server) CreateNotification(ctx context.Context, req *apiv1.CreateNotificationRequest) (*apiv1.CreateNotificationResponse, error) {
	res, err := s.ingest.Accept(ctx, auth.Producer(ctx), fromProto(req))
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &apiv1.CreateNotificationResponse{NotificationId: res.NotificationID, Duplicate: res.Duplicate}, nil
}

func (s *server) BatchCreateNotifications(ctx context.Context, req *apiv1.BatchCreateNotificationsRequest) (*apiv1.BatchCreateNotificationsResponse, error) {
	items := make([]ingest.Input, len(req.GetItems()))
	for i, it := range req.GetItems() {
		items[i] = fromProto(it)
	}
	res, err := s.ingest.AcceptBatch(ctx, auth.Producer(ctx), items)
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	out := make([]*apiv1.BatchItemResult, len(res))
	for i, r := range res {
		idx := int32(r.Index) //nolint:gosec // bounded by ingest.MaxBatch
		out[i] = &apiv1.BatchItemResult{Index: idx, NotificationId: r.NotificationID, Duplicate: r.Duplicate}
		if r.Err != nil {
			out[i] = &apiv1.BatchItemResult{Index: idx, Error: r.Err.Error()}
		}
	}
	return &apiv1.BatchCreateNotificationsResponse{Results: out}, nil
}

func (s *server) GetNotification(ctx context.Context, req *apiv1.GetNotificationRequest) (*apiv1.GetNotificationResponse, error) {
	n, err := s.ingest.Get(ctx, auth.Producer(ctx), req.GetNotificationId())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &apiv1.GetNotificationResponse{Notification: toProto(n)}, nil
}

func fromProto(r *apiv1.CreateNotificationRequest) ingest.Input {
	in := ingest.Input{
		UserID: r.GetUserId(), TemplateID: r.GetTemplateId(), Category: domain.Category(r.GetCategory()),
		Priority: domain.Priority(r.GetPriority()), Data: r.GetData(), IdempotencyKey: r.GetIdempotencyKey(),
	}
	for _, ch := range r.GetChannels() {
		in.Channels = append(in.Channels, domain.Channel(ch))
	}
	if r.GetSendAt() != nil {
		t := r.GetSendAt().AsTime()
		in.SendAt = &t
	}
	if r.GetExpiresAt() != nil {
		t := r.GetExpiresAt().AsTime()
		in.ExpiresAt = &t
	}
	return in
}

func toProto(n *domain.Notification) *apiv1.Notification {
	out := &apiv1.Notification{
		NotificationId: n.ID, Producer: n.Producer, UserId: n.UserID, TemplateId: n.TemplateID,
		Category: string(n.Category), Priority: string(n.Priority), Data: n.Data, SendAt: n.SendAt,
		ExpiresAt: n.ExpiresAt, CreatedAt: n.CreatedAt, Status: string(n.Status), ChannelDetail: n.ChannelDetail,
		ChannelStatus: make(map[string]string, len(n.ChannelStatus)),
	}
	for _, ch := range n.Channels {
		out.Channels = append(out.Channels, string(ch))
	}
	for k, v := range n.ChannelStatus {
		out.ChannelStatus[k] = string(v)
	}
	return out
}
