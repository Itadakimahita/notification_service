package scylla

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"

	"notification-service/internal/domain"
)

// TestSemantics needs SIS3_SCYLLA_HOSTS and a keyspace created by `dbbench scylla-seed`.
func TestSemantics(t *testing.T) {
	hosts := os.Getenv("SIS3_SCYLLA_HOSTS")
	if hosts == "" {
		t.Skip("SIS3_SCYLLA_HOSTS not set")
	}
	sess, err := Connect(strings.Split(hosts, ","), 1)
	require.NoError(t, err)
	defer sess.Close()
	ctx := context.Background()

	for _, lwt := range []bool{true, false} {
		s := &Store{S: sess, LWT: lwt}
		n := domain.NewNotification("semantics", "user-test", "otp", domain.CategoryTransactional, domain.PriorityHigh,
			[]domain.Channel{domain.ChannelPush}, map[string]string{"code": "1"}, time.Now())
		key := "key-" + n.ID
		id, created, err := s.Create(ctx, n, key)
		require.NoError(t, err)
		require.True(t, created)
		again, created, err := s.Create(ctx, domain.NewNotification("semantics", "user-test", "otp", domain.CategoryTransactional,
			domain.PriorityHigh, nil, nil, time.Now()), key)
		require.NoError(t, err)
		require.False(t, created, "same idempotency key must not create a second notification")
		require.Equal(t, id, again)

		uid, err := gocql.ParseUUID(id)
		require.NoError(t, err)
		require.NoError(t, s.ApplyStatus(ctx, uid, "push", string(domain.StatusDelivered), domain.StatusDelivered.Rank(), ""))
		require.NoError(t, s.ApplyStatus(ctx, uid, "push", string(domain.StatusSent), domain.StatusSent.Rank(), ""))
		got, err := s.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, domain.StatusDelivered, got.ChannelStatus["push"], "lwt=%v: a late lower-rank event must be ignored", lwt)
	}
}
