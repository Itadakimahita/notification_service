package cache

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"notification-service/internal/domain"
)

const (
	recentName = "recent"
	stubTTL    = 30 * time.Second
)

// applyScript sets a channel status only when its rank is higher; on a missing key it creates a short-lived stub.
var applyScript = redis.NewScript(`
local k = KEYS[1]
local ch = ARGV[1]
if redis.call('EXISTS', k) == 0 then
  redis.call('HSET', k, 's:'..ch, ARGV[2], 'r:'..ch, ARGV[3], 'd:'..ch, ARGV[4])
  redis.call('PEXPIRE', k, ARGV[5])
  return 1
end
local cur = tonumber(redis.call('HGET', k, 'r:'..ch) or '-1')
if cur < tonumber(ARGV[3]) then
  redis.call('HSET', k, 's:'..ch, ARGV[2], 'r:'..ch, ARGV[3], 'd:'..ch, ARGV[4])
  return 1
end
return 0
`)

// mergeScript stores the payload if absent, keeps the higher rank per channel and extends the TTL.
var mergeScript = redis.NewScript(`
local k = KEYS[1]
if redis.call('HEXISTS', k, 'p') == 0 then
  redis.call('HSET', k, 'p', ARGV[1])
end
for i = 3, #ARGV, 4 do
  local ch = ARGV[i]
  local cur = tonumber(redis.call('HGET', k, 'r:'..ch) or '-1')
  if cur < tonumber(ARGV[i+2]) then
    redis.call('HSET', k, 's:'..ch, ARGV[i+1], 'r:'..ch, ARGV[i+2], 'd:'..ch, ARGV[i+3])
  end
end
redis.call('PEXPIRE', k, ARGV[2])
return 1
`)

type StatusUpdate struct {
	ID, Channel string
	Status      domain.Status
	Rank        int
	Detail      string
}

type Recent struct {
	rdb   *redis.Client
	ttl   time.Duration
	guard *Guard
}

// NewRecent builds the write-through cache of recently accepted notifications; a nil client or RECENT_CACHE=off disables it.
func NewRecent(rdb *redis.Client, ttl time.Duration) *Recent {
	if os.Getenv("RECENT_CACHE") == "off" {
		rdb = nil
	}
	r := &Recent{rdb: rdb, ttl: ttl, guard: NewGuard(recentName)}
	if rdb != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = applyScript.Load(ctx, rdb).Err()
		_ = mergeScript.Load(ctx, rdb).Err()
	}
	return r
}

func key(id string) string { return "n:" + id }

// jitter spreads expiry by ±10% so entries written together do not expire together.
func jitter(d time.Duration) time.Duration {
	return d - d/10 + time.Duration(rand.Int64N(int64(d/5)+1))
}

// Put caches a just-accepted notification, merging with any status that arrived first.
func (r *Recent) Put(ctx context.Context, n *domain.Notification) { r.merge(ctx, n) }

// Fill caches a notification read from the store without overwriting newer cached statuses.
func (r *Recent) Fill(ctx context.Context, n *domain.Notification) { r.merge(ctx, n) }

func (r *Recent) merge(ctx context.Context, n *domain.Notification) {
	if r.rdb == nil || n == nil {
		return
	}
	payload := *n
	payload.ChannelStatus, payload.ChannelDetail, payload.ChannelRank = nil, nil, nil
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	args := []any{raw, jitter(r.ttl).Milliseconds()}
	for ch, st := range n.ChannelStatus {
		rank := st.Rank()
		if n.ChannelRank != nil && n.ChannelRank[ch] > rank {
			rank = n.ChannelRank[ch]
		}
		args = append(args, ch, string(st), rank, n.ChannelDetail[ch])
	}
	err = r.guard.Do(func() error { return mergeScript.Run(ctx, r.rdb, []string{key(n.ID)}, args...).Err() })
	if err != nil {
		Count(recentName, "error")
		return
	}
	Count(recentName, "write")
}

// Get returns a cached notification; a stub without payload counts as a miss.
func (r *Recent) Get(ctx context.Context, id string) (*domain.Notification, bool) {
	if r.rdb == nil {
		return nil, false
	}
	var fields map[string]string
	err := r.guard.Do(func() error {
		var e error
		fields, e = r.rdb.HGetAll(ctx, key(id)).Result()
		return e
	})
	if err != nil {
		Count(recentName, "error")
		return nil, false
	}
	raw, ok := fields["p"]
	if !ok {
		Count(recentName, "miss")
		return nil, false
	}
	var n domain.Notification
	if json.Unmarshal([]byte(raw), &n) != nil {
		Count(recentName, "error")
		return nil, false
	}
	n.ChannelStatus, n.ChannelDetail, n.ChannelRank = map[string]domain.Status{}, map[string]string{}, map[string]int{}
	best := -1
	for f, v := range fields {
		ch, isStatus := strings.CutPrefix(f, "s:")
		if !isStatus {
			continue
		}
		rank, _ := strconv.Atoi(fields["r:"+ch])
		n.ChannelStatus[ch] = domain.Status(v)
		n.ChannelRank[ch] = rank
		if d := fields["d:"+ch]; d != "" {
			n.ChannelDetail[ch] = d
		}
		if rank > best {
			best, n.Status = rank, domain.Status(v)
		}
	}
	Count(recentName, "hit")
	return &n, true
}

// ApplyStatus applies a batch of status changes in one pipeline with the rank guard; failures are ignored (fail-open).
func (r *Recent) ApplyStatus(ctx context.Context, ups []StatusUpdate) {
	if r.rdb == nil || len(ups) == 0 {
		return
	}
	run := func() error {
		_, err := r.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for _, u := range ups {
				applyScript.EvalSha(ctx, p, []string{key(u.ID)}, u.Channel, string(u.Status), u.Rank, u.Detail, stubTTL.Milliseconds())
			}
			return nil
		})
		return err
	}
	err := r.guard.Do(func() error {
		err := run()
		if err != nil && strings.Contains(err.Error(), "NOSCRIPT") {
			_ = applyScript.Load(ctx, r.rdb).Err()
			err = run()
		}
		return err
	})
	if err != nil {
		Count(recentName, "error")
		return
	}
	Count(recentName, "status_update")
}
