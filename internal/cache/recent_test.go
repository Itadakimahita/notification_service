package cache

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"notification-service/internal/domain"
)

func testCache(t *testing.T) *redis.Client {
	addr := os.Getenv("CACHE_REDIS_ADDR")
	if addr == "" {
		t.Skip("CACHE_REDIS_ADDR not set")
	}
	rdb := NewClient(addr)
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func newNotification() *domain.Notification {
	return domain.NewNotification("p", "u1", "otp", domain.CategoryTransactional, domain.PriorityHigh,
		[]domain.Channel{domain.ChannelPush}, map[string]string{"code": "1"}, time.Now())
}

func up(id string, st domain.Status) StatusUpdate {
	return StatusUpdate{ID: id, Channel: "push", Status: st, Rank: st.Rank()}
}

func TestRankGuardKeepsHighestStatus(t *testing.T) {
	r := NewRecent(testCache(t), time.Minute)
	ctx := context.Background()
	n := newNotification()
	r.Put(ctx, n)
	r.ApplyStatus(ctx, []StatusUpdate{up(n.ID, domain.StatusDelivered)})
	r.ApplyStatus(ctx, []StatusUpdate{up(n.ID, domain.StatusSent)})
	got, ok := r.Get(ctx, n.ID)
	require.True(t, ok)
	require.Equal(t, domain.StatusDelivered, got.ChannelStatus["push"])
	require.Equal(t, "u1", got.UserID)
}

func TestStubIsMissAndFillMergesByRank(t *testing.T) {
	rdb := testCache(t)
	r := NewRecent(rdb, time.Minute)
	ctx := context.Background()
	n := newNotification()
	r.ApplyStatus(ctx, []StatusUpdate{up(n.ID, domain.StatusDelivered)})
	_, ok := r.Get(ctx, n.ID)
	require.False(t, ok, "a status-only stub must be a miss")
	ttl := rdb.PTTL(ctx, key(n.ID)).Val()
	require.LessOrEqual(t, ttl, stubTTL)

	stale := *n
	stale.ChannelStatus = map[string]domain.Status{"push": domain.StatusSent}
	r.Fill(ctx, &stale)
	got, ok := r.Get(ctx, n.ID)
	require.True(t, ok)
	require.Equal(t, domain.StatusDelivered, got.ChannelStatus["push"], "a fill must not overwrite a newer status")
}

func TestUnavailableCacheIsAMiss(t *testing.T) {
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 20 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = dead.Close() })
	r := NewRecent(dead, time.Minute)
	ctx := context.Background()
	for range 10 {
		_, ok := r.Get(ctx, uuid.NewString())
		require.False(t, ok)
	}
	start := time.Now()
	_, ok := r.Get(ctx, uuid.NewString())
	require.False(t, ok)
	require.Less(t, time.Since(start), 5*time.Millisecond, "open breaker must skip Redis")
}
