package grpcapi

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "notification-service/gen/go/notification/api/v1"
	"notification-service/internal/auth"
	"notification-service/internal/domain"
	"notification-service/internal/ingest"
	"notification-service/internal/store/dynamo"
)

type fakeStore struct {
	mu   sync.Mutex
	byID map[string]*domain.Notification
	idem map[string]string
}

func (f *fakeStore) Create(_ context.Context, n *domain.Notification, key string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if id, ok := f.idem[n.Producer+"#"+key]; ok && key != "" {
		return id, false, nil
	}
	if key != "" {
		f.idem[n.Producer+"#"+key] = n.ID
	}
	f.byID[n.ID] = n
	return n.ID, true, nil
}

func (f *fakeStore) Publish(_ context.Context, n *domain.Notification) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byID[n.ID] = n
	return nil
}

func (f *fakeStore) Get(_ context.Context, id string) (*domain.Notification, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n, ok := f.byID[id]; ok {
		return n, nil
	}
	return nil, dynamo.ErrNotFound
}

func newGRPC(t *testing.T) (pb.NotificationServiceClient, *fakeStore) {
	t.Helper()
	st := &fakeStore{byID: map[string]*domain.Notification{}, idem: map[string]string{}}
	lis := bufconn.Listen(1 << 20)
	srv := New(ingest.New(st, st, nil), auth.New(map[string]string{"k1": "p1", "k2": "p2"}, 1000, 1000))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewNotificationServiceClient(conn), st
}

func withKey(key string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "ApiKey "+key)
}

func validProto() *pb.CreateNotificationRequest {
	return &pb.CreateNotificationRequest{UserId: "u1", TemplateId: "otp", Category: "transactional", Data: map[string]string{"code": "123"}}
}

func TestGRPCAuthRequired(t *testing.T) {
	c, _ := newGRPC(t)
	_, err := c.CreateNotification(context.Background(), validProto())
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = c.CreateNotification(withKey("bad"), validProto())
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestGRPCCreateIdempotentAndGet(t *testing.T) {
	c, st := newGRPC(t)
	req := validProto()
	req.IdempotencyKey = "abc"
	first, err := c.CreateNotification(withKey("k1"), req)
	require.NoError(t, err)
	require.False(t, first.Duplicate)
	again, err := c.CreateNotification(withKey("k1"), req)
	require.NoError(t, err)
	require.False(t, again.Duplicate)
	require.Equal(t, first.NotificationId, again.NotificationId)
	require.Len(t, st.byID, 1)

	got, err := c.GetNotification(withKey("k1"), &pb.GetNotificationRequest{NotificationId: first.NotificationId})
	require.NoError(t, err)
	require.Equal(t, "high", got.Notification.Priority)
	require.Equal(t, "ACCEPTED", got.Notification.Status)

	_, err = c.GetNotification(withKey("k2"), &pb.GetNotificationRequest{NotificationId: first.NotificationId})
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestGRPCValidationAndBatch(t *testing.T) {
	c, _ := newGRPC(t)
	_, err := c.CreateNotification(withKey("k1"), &pb.CreateNotificationRequest{UserId: "u1"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = c.BatchCreateNotifications(withKey("k1"), &pb.BatchCreateNotificationsRequest{})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	resp, err := c.BatchCreateNotifications(withKey("k1"), &pb.BatchCreateNotificationsRequest{
		Items: []*pb.CreateNotificationRequest{validProto(), {UserId: "u2"}, validProto()},
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 3)
	require.NotEmpty(t, resp.Results[0].NotificationId)
	require.NotEmpty(t, resp.Results[1].Error)
	require.Equal(t, int32(2), resp.Results[2].Index)
}
