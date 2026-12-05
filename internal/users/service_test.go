package users

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"notification-service/internal/domain"
)

type countingStore struct {
	Store
	data  domain.UserData
	loads int
	mu    sync.Mutex
	delay time.Duration
}

func (c *countingStore) Load(context.Context, string) (domain.UserData, error) {
	time.Sleep(c.delay)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.loads++
	return c.data, nil
}

func (c *countingStore) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.loads
}

func (c *countingStore) PutProfile(context.Context, domain.Profile) error { return nil }

func testRedis(t *testing.T) *redis.Client {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestUnknownUsersAreNotCached(t *testing.T) {
	store := &countingStore{}
	svc := NewService(store, testRedis(t), time.Minute)
	ctx := context.Background()
	id := "ghost-" + time.Now().Format("150405.000000")

	for range 3 {
		d, err := svc.Load(ctx, id)
		require.NoError(t, err)
		require.False(t, d.Found)
	}
	require.Equal(t, 3, store.loads)
}

func TestFoundUsersAreCachedAndInvalidatedOnWrite(t *testing.T) {
	store := &countingStore{data: domain.UserData{Found: true, Profile: domain.Profile{UserID: "u"}, Devices: []domain.Device{{ID: "d", Token: "secret", Active: true}}}}
	svc := NewService(store, testRedis(t), time.Minute)
	ctx := context.Background()
	id := "found-" + time.Now().Format("150405.000000")
	store.data.Profile.UserID = id

	for range 3 {
		d, err := svc.Load(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "secret", d.Devices[0].Token)
	}
	require.Equal(t, 1, store.loads)

	require.NoError(t, svc.PutProfile(ctx, domain.Profile{UserID: id}))
	_, err := svc.Load(ctx, id)
	require.NoError(t, err)
	require.Equal(t, 2, store.loads)
}

func TestLeaseAllowsOneStoreLoadAcrossInstances(t *testing.T) {
	rdb := testRedis(t)
	id := "lease-" + time.Now().Format("150405.000000")
	store := &countingStore{data: domain.UserData{Found: true, Profile: domain.Profile{UserID: id}}, delay: 20 * time.Millisecond}
	a, b := NewService(store, rdb, time.Minute), NewService(store, rdb, time.Minute)
	ctx := context.Background()

	var wg sync.WaitGroup
	var failed atomic.Int32
	for i := range 50 {
		svc := a
		if i%2 == 1 {
			svc = b
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if d, err := svc.Load(ctx, id); err != nil || !d.Found {
				failed.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Zero(t, failed.Load())
	require.Equal(t, 1, store.count(), "only the lease holder may load from the store")
}

func TestWriteOnOneInstanceInvalidatesOthersL1(t *testing.T) {
	rdb := testRedis(t)
	id := "inval-" + time.Now().Format("150405.000000")
	store := &countingStore{data: domain.UserData{Found: true, Profile: domain.Profile{UserID: id, Locale: "en"}}}
	a, b := NewService(store, rdb, time.Minute), NewService(store, rdb, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.Subscribe(ctx)
	time.Sleep(100 * time.Millisecond)

	_, err := b.Load(ctx, id)
	require.NoError(t, err)
	store.mu.Lock()
	store.data.Profile.Locale = "kk"
	store.mu.Unlock()
	require.NoError(t, a.PutProfile(ctx, domain.Profile{UserID: id}))

	require.Eventually(t, func() bool {
		d, err := b.Load(ctx, id)
		return err == nil && d.Profile.Locale == "kk"
	}, time.Second, 10*time.Millisecond)
}

func TestLoadFailsOpenWhenCacheIsDown(t *testing.T) {
	store := &countingStore{data: domain.UserData{Found: true, Profile: domain.Profile{UserID: "u"}}}
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 20 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = dead.Close() })
	svc := NewService(store, dead, time.Minute)
	d, err := svc.Load(context.Background(), "u")
	require.NoError(t, err)
	require.True(t, d.Found)
}
