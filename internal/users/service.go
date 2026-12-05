package users

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"notification-service/internal/cache"
	"notification-service/internal/domain"
)

const (
	keyPrefix    = "user:"
	leasePrefix  = "lease:user:"
	invalChannel = "user-inval"
	cacheName    = "user"
	l1Size       = 50_000
	l1TTL        = 15 * time.Second
	leaseTTL     = 3 * time.Second
	leasePoll    = 10 * time.Millisecond
	leaseWait    = 50 * time.Millisecond
)

// fillScript stores the loaded value only while the caller still holds the lease, then releases it; an invalidation deletes the lease and so rejects a stale fill.
var fillScript = redis.NewScript(`
if redis.call('GET', KEYS[2]) == ARGV[1] then
  if ARGV[2] ~= '' then
    redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  end
  redis.call('DEL', KEYS[2])
  return 1
end
return 0
`)

type Store interface {
	Load(ctx context.Context, userID string) (domain.UserData, error)
	PutProfile(ctx context.Context, p domain.Profile) error
	PutPreferences(ctx context.Context, userID string, prefs []domain.Preference) error
	PutDevice(ctx context.Context, userID string, d domain.Device) (string, error)
	DeleteDevice(ctx context.Context, userID, deviceID string) error
	DeactivateDevice(ctx context.Context, userID, deviceID string) error
}

type Service struct {
	store    Store
	rdb      *redis.Client
	ttl      time.Duration
	sf       singleflight.Group
	l1       *expirable.LRU[string, domain.UserData]
	guard    *cache.Guard
	useLease bool
}

// NewService wraps the user store with an in-process L1 and a Redis L2 cache; misses are filled under a distributed lease and writes invalidate both tiers.
func NewService(store Store, rdb *redis.Client, ttl time.Duration) *Service {
	s := &Service{store: store, rdb: rdb, ttl: ttl, guard: cache.NewGuard(cacheName), useLease: os.Getenv("CACHE_LEASE") != "off"}
	if os.Getenv("USER_L1") != "off" {
		s.l1 = expirable.NewLRU[string, domain.UserData](l1Size, nil, l1TTL)
	}
	return s
}

// Subscribe evicts L1 entries invalidated by any instance until ctx ends; the whole L1 is purged on every (re)subscribe because messages may have been missed.
func (s *Service) Subscribe(ctx context.Context) {
	if s.rdb == nil || s.l1 == nil {
		return
	}
	for ctx.Err() == nil {
		ps := s.rdb.Subscribe(ctx, invalChannel)
		if _, err := ps.Receive(ctx); err == nil {
			s.l1.Purge()
			for {
				msg, err := ps.ReceiveMessage(ctx)
				if err != nil {
					break
				}
				s.l1.Remove(msg.Payload)
			}
		}
		_ = ps.Close()
		s.l1.Purge()
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

// Load returns user data from L1, then Redis, then the store; unknown users are never cached and cache failures fall back to the store.
func (s *Service) Load(ctx context.Context, userID string) (domain.UserData, error) {
	if s.l1 != nil {
		if d, ok := s.l1.Get(userID); ok {
			cache.Count(cacheName, "l1_hit")
			return d, nil
		}
	}
	if s.rdb == nil {
		return s.store.Load(ctx, userID)
	}
	key := keyPrefix + userID
	d, ok, err := s.getL2(ctx, key)
	if err != nil {
		cache.Count(cacheName, "error")
		return s.store.Load(ctx, userID)
	}
	if ok {
		cache.Count(cacheName, "l2_hit")
		s.remember(userID, d)
		return d, nil
	}
	if !s.useLease {
		return s.loadSingleflight(ctx, userID, key)
	}
	return s.loadWithLease(ctx, userID, key)
}

// getL2 reads and decodes the Redis entry; ok is false on a miss.
func (s *Service) getL2(ctx context.Context, key string) (domain.UserData, bool, error) {
	var raw []byte
	err := s.guard.Do(func() error {
		var e error
		raw, e = s.rdb.Get(ctx, key).Bytes()
		return e
	})
	if errors.Is(err, redis.Nil) {
		return domain.UserData{}, false, nil
	}
	if err != nil {
		return domain.UserData{}, false, err
	}
	var d domain.UserData
	if gob.NewDecoder(bytes.NewReader(raw)).Decode(&d) != nil {
		return domain.UserData{}, false, nil
	}
	return d, true, nil
}

// loadWithLease lets only the lease holder load from the store; others wait briefly for its fill, then load without filling.
func (s *Service) loadWithLease(ctx context.Context, userID, key string) (domain.UserData, error) {
	lease := leasePrefix + userID
	token := newToken()
	var acquired bool
	err := s.guard.Do(func() error {
		var e error
		acquired, e = s.rdb.SetNX(ctx, lease, token, leaseTTL).Result()
		return e
	})
	if err != nil {
		cache.Count(cacheName, "error")
		return s.store.Load(ctx, userID)
	}
	if !acquired {
		for waited := time.Duration(0); waited < leaseWait; waited += leasePoll {
			select {
			case <-ctx.Done():
				return domain.UserData{}, ctx.Err()
			case <-time.After(leasePoll):
			}
			if d, ok, err := s.getL2(ctx, key); err == nil && ok {
				cache.Count(cacheName, "lease_wait")
				s.remember(userID, d)
				return d, nil
			}
		}
		cache.Count(cacheName, "lease_fallback")
		return s.store.Load(ctx, userID)
	}
	if d, ok, err := s.getL2(ctx, key); err == nil && ok {
		_ = s.guard.Do(func() error { return fillScript.Run(ctx, s.rdb, []string{key, lease}, token, "", 0).Err() })
		cache.Count(cacheName, "l2_hit")
		s.remember(userID, d)
		return d, nil
	}
	cache.Count(cacheName, "miss")
	d, err := s.store.Load(ctx, userID)
	var val []byte
	if err == nil && d.Found {
		var buf bytes.Buffer
		if gob.NewEncoder(&buf).Encode(d) == nil {
			val = buf.Bytes()
		}
	}
	_ = s.guard.Do(func() error {
		return fillScript.Run(ctx, s.rdb, []string{key, lease}, token, val, jitter(s.ttl).Milliseconds()).Err()
	})
	if err != nil {
		return domain.UserData{}, err
	}
	s.remember(userID, d)
	return d, nil
}

// loadSingleflight is the pre-lease path: per-process request collapsing with an unconditional fill.
func (s *Service) loadSingleflight(ctx context.Context, userID, key string) (domain.UserData, error) {
	cache.Count(cacheName, "miss")
	v, err, _ := s.sf.Do(userID, func() (any, error) {
		d, err := s.store.Load(ctx, userID)
		if err != nil {
			return nil, err
		}
		if !d.Found {
			return d, nil
		}
		var buf bytes.Buffer
		if gob.NewEncoder(&buf).Encode(d) == nil {
			_ = s.guard.Do(func() error { return s.rdb.Set(ctx, key, buf.Bytes(), jitter(s.ttl)).Err() })
		}
		return d, nil
	})
	if err != nil {
		return domain.UserData{}, err
	}
	d := v.(domain.UserData)
	s.remember(userID, d)
	return d, nil
}

// remember keeps known users in L1.
func (s *Service) remember(userID string, d domain.UserData) {
	if s.l1 != nil && d.Found {
		s.l1.Add(userID, d)
	}
}

// invalidate drops the user from every tier and tells other instances to drop their L1 copy.
func (s *Service) invalidate(ctx context.Context, userID string) {
	if s.l1 != nil {
		s.l1.Remove(userID)
	}
	if s.rdb == nil {
		return
	}
	err := s.guard.Do(func() error {
		_, err := s.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			p.Del(ctx, keyPrefix+userID, leasePrefix+userID)
			p.Publish(ctx, invalChannel, userID)
			return nil
		})
		return err
	})
	if err != nil {
		cache.Count(cacheName, "error")
		slog.Warn("user cache invalidation failed", "user_id", userID, "err", err)
	}
}

// jitter spreads expiry by ±10% so entries filled together do not expire together.
func jitter(d time.Duration) time.Duration {
	return d - d/10 + time.Duration(mrand.Int64N(int64(d/5)+1))
}

// newToken returns a random lease token.
func newToken() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// PutProfile stores the profile and invalidates the cache.
func (s *Service) PutProfile(ctx context.Context, p domain.Profile) error {
	err := s.store.PutProfile(ctx, p)
	s.invalidate(ctx, p.UserID)
	return err
}

// PutPreferences stores preferences and invalidates the cache.
func (s *Service) PutPreferences(ctx context.Context, userID string, prefs []domain.Preference) error {
	err := s.store.PutPreferences(ctx, userID, prefs)
	s.invalidate(ctx, userID)
	return err
}

// PutDevice registers a device and invalidates the cache.
func (s *Service) PutDevice(ctx context.Context, userID string, d domain.Device) (string, error) {
	id, err := s.store.PutDevice(ctx, userID, d)
	s.invalidate(ctx, userID)
	return id, err
}

// DeleteDevice removes a device and invalidates the cache.
func (s *Service) DeleteDevice(ctx context.Context, userID, deviceID string) error {
	err := s.store.DeleteDevice(ctx, userID, deviceID)
	s.invalidate(ctx, userID)
	return err
}

// DeactivateDevice disables a rejected token and invalidates the cache.
func (s *Service) DeactivateDevice(ctx context.Context, userID, deviceID string) error {
	err := s.store.DeactivateDevice(ctx, userID, deviceID)
	s.invalidate(ctx, userID)
	return err
}
