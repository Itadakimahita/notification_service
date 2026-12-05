package scylla

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"notification-service/internal/domain"
)

// TestHotSemantics needs SCYLLA_LIVE_HOSTS and the notif_live keyspace from deploy/db/scylla/live.cql.
func TestHotSemantics(t *testing.T) {
	hosts := os.Getenv("SCYLLA_LIVE_HOSTS")
	if hosts == "" {
		t.Skip("SCYLLA_LIVE_HOSTS not set")
	}
	sess, err := ConnectLive(strings.Split(hosts, ","), "notif_live", true)
	require.NoError(t, err)
	defer sess.Close()
	h := NewHot(sess)
	ctx := context.Background()

	n := domain.NewNotification("p", "u-hot", "otp", domain.CategoryTransactional, domain.PriorityHigh,
		[]domain.Channel{domain.ChannelPush}, map[string]string{"k": "v"}, time.Now())
	require.NoError(t, h.Write(ctx, []*domain.Notification{n, n}))

	require.NoError(t, h.Apply(ctx, n.ID, "push", domain.StatusDelivered, ""))
	require.NoError(t, h.Apply(ctx, n.ID, "push", domain.StatusQueued, "late retry"))
	got, err := h.Get(ctx, n.ID)
	require.NoError(t, err)
	require.Equal(t, "u-hot", got.UserID)
	require.Equal(t, domain.StatusDelivered, got.ChannelStatus["push"])

	user := "inbox-" + n.ID
	for i := range 3 {
		m := domain.NewNotification("p", user, "otp", domain.CategoryTransactional, domain.PriorityHigh, nil, nil, time.Now())
		require.NoError(t, h.Put(ctx, user, m.ID, "t", "b", time.Now().Add(time.Duration(i)*time.Second).Unix()))
		require.NoError(t, h.Put(ctx, user, m.ID, "t", "b", time.Now().Add(time.Duration(i)*time.Second).Unix()))
	}
	unread, err := h.Unread(ctx, user)
	require.NoError(t, err)
	require.EqualValues(t, 3, unread, "redelivered inbox items must not be counted twice")
	items, _, err := h.List(ctx, user, 2, "")
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Greater(t, items[0].CreatedAt, items[1].CreatedAt)
	require.NoError(t, h.MarkRead(ctx, user, items[0].ID))
	require.NoError(t, h.MarkRead(ctx, user, items[0].ID))
	unread, err = h.Unread(ctx, user)
	require.NoError(t, err)
	require.EqualValues(t, 2, unread)
}

func TestStatusTimestampOrdersByRank(t *testing.T) {
	require.Greater(t, StatusTimestamp(domain.StatusDelivered.Rank()), StatusTimestamp(domain.StatusQueued.Rank()))
	require.Less(t, StatusTimestamp(5), time.Now().UnixMicro(), "timestamps must not be in the future")
}
