package postgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"notification-service/internal/domain"
)

// TestSemantics needs SIS3_PG_DSN pointing at a database built by `dbbench pg-step` and SIS3_PG_LEVEL.
func TestSemantics(t *testing.T) {
	dsn := os.Getenv("SIS3_PG_DSN")
	if dsn == "" {
		t.Skip("SIS3_PG_DSN not set")
	}
	level := SchemaPartitioned
	if v := os.Getenv("SIS3_PG_LEVEL"); v != "" {
		level = int(v[0] - '0')
	}
	ctx := context.Background()
	pool, err := Connect(ctx, dsn, 2)
	require.NoError(t, err)
	defer pool.Close()
	s := New(pool, nil, level)

	n := domain.NewNotification("semantics", "user-test", "otp", domain.CategoryTransactional, domain.PriorityHigh,
		[]domain.Channel{domain.ChannelPush}, map[string]string{"code": "1"}, time.Now())
	key := "key-" + n.ID
	id, created, err := s.Create(ctx, n, key)
	require.NoError(t, err)
	require.True(t, created)

	replay := domain.NewNotification("semantics", "user-test", "otp", domain.CategoryTransactional, domain.PriorityHigh,
		[]domain.Channel{domain.ChannelPush}, nil, time.Now())
	again, created, err := s.Create(ctx, replay, key)
	require.NoError(t, err)
	require.False(t, created, "same idempotency key must not create a second notification")
	require.Equal(t, id, again)

	uid := uuid.MustParse(id)
	require.NoError(t, s.ApplyStatus(ctx, uid, "push", string(domain.StatusDelivered), domain.StatusDelivered.Rank(), ""))
	require.NoError(t, s.ApplyStatus(ctx, uid, "push", string(domain.StatusSent), domain.StatusSent.Rank(), ""))
	got, err := s.Get(ctx, id)
	require.NoError(t, err)
	require.Equal(t, domain.StatusDelivered, got.ChannelStatus["push"], "a late lower-rank event must be ignored")
}
