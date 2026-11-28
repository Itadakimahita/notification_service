package postgres

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/domain"
	"notification-service/internal/store/dynamo"
)

// Schema levels match deploy/db/postgres/schema/NN_*.sql.
const (
	SchemaBaseline    = 0
	SchemaIndexes     = 1
	SchemaWritePath   = 2
	SchemaPartitioned = 3
)

// NaivePartitionedGet is the first step-3 Get: the channel subquery correlates on n.created_at, so partitions
// are pruned at run time row by row instead of at plan time. Kept to benchmark the fix ($2) against it.
const NaivePartitionedGet = `SELECT n.id, n.producer, n.user_id, n.template_id, n.category, n.priority, n.channels, n.data, n.created_at, n.status,
       coalesce((SELECT jsonb_object_agg(c.channel, jsonb_build_object('status', c.status, 'rank', c.rank, 'detail', c.detail))
                 FROM notification_channels c WHERE c.notification_id = n.id AND c.created_at = n.created_at), '{}')
FROM notifications n WHERE n.id = $1 AND n.created_at = $2`

// Queries holds the SQL used at one schema level, exposed so EXPLAIN runs exactly what the store runs.
type Queries struct {
	Create, Duplicate, Get, Status, Inbox, Unread, Sweep string
}

type Store struct {
	primary *pgxpool.Pool
	reader  *pgxpool.Pool
	level   int
	Q       Queries
}

// New builds a store for a schema level; reader may equal primary or point at a replica.
func New(primary, reader *pgxpool.Pool, level int) *Store {
	if reader == nil {
		reader = primary
	}
	return &Store{primary: primary, reader: reader, level: level, Q: queries(level)}
}

func queries(level int) Queries {
	q := Queries{
		Create: `WITH k AS (
    INSERT INTO idempotency_keys (producer, key, notification_id) VALUES ($1, $2, $3)
    ON CONFLICT DO NOTHING RETURNING notification_id)
INSERT INTO notifications (id, producer, user_id, template_id, category, priority, channels, data, created_at, status)
SELECT $3, $1, $4, $5, $6, $7, $8, $9, $10, $11 WHERE EXISTS (SELECT 1 FROM k)`,
		Duplicate: `SELECT notification_id FROM idempotency_keys WHERE producer = $1 AND key = $2`,
		Inbox: `SELECT id, notification_id, title, body, read, created_at FROM inbox
WHERE user_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2`,
		Unread: `SELECT count(*) FROM inbox WHERE user_id = $1 AND NOT read`,
		Sweep:  `SELECT id FROM notifications WHERE status = 'SENT' AND created_at < $1 ORDER BY created_at LIMIT $2`,
	}
	switch {
	case level < SchemaWritePath:
		q.Get = `SELECT id, producer, user_id, template_id, category, priority, channels, data, created_at, status, channel_status
FROM notifications WHERE id = $1`
		q.Status = `UPDATE notifications
SET channel_status = jsonb_set(channel_status, ARRAY[$2::text], jsonb_build_object('status', $3::text, 'rank', $4::int, 'detail', $5::text))
WHERE id = $1 AND coalesce((channel_status -> $2::text ->> 'rank')::int, -1) < $4`
	case level < SchemaPartitioned:
		q.Get = `SELECT n.id, n.producer, n.user_id, n.template_id, n.category, n.priority, n.channels, n.data, n.created_at, n.status,
       coalesce((SELECT jsonb_object_agg(c.channel, jsonb_build_object('status', c.status, 'rank', c.rank, 'detail', c.detail))
                 FROM notification_channels c WHERE c.notification_id = n.id), '{}')
FROM notifications n WHERE n.id = $1`
		q.Status = `INSERT INTO notification_channels AS c (notification_id, channel, status, rank, detail) VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (notification_id, channel) DO UPDATE SET status = EXCLUDED.status, rank = EXCLUDED.rank, detail = EXCLUDED.detail
WHERE c.rank < EXCLUDED.rank`
	default:
		q.Get = `SELECT n.id, n.producer, n.user_id, n.template_id, n.category, n.priority, n.channels, n.data, n.created_at, n.status,
       coalesce((SELECT jsonb_object_agg(c.channel, jsonb_build_object('status', c.status, 'rank', c.rank, 'detail', c.detail))
                 FROM notification_channels c WHERE c.notification_id = n.id AND c.created_at = $2), '{}')
FROM notifications n WHERE n.id = $1 AND n.created_at = $2`
		q.Status = `INSERT INTO notification_channels AS c (notification_id, channel, status, rank, detail, created_at) VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (notification_id, channel, created_at) DO UPDATE SET status = EXCLUDED.status, rank = EXCLUDED.rank, detail = EXCLUDED.detail
WHERE c.rank < EXCLUDED.rank`
	}
	return q
}

// IDTime returns the millisecond timestamp embedded in a UUIDv7, which is also the row's created_at.
func IDTime(id uuid.UUID) time.Time {
	var b [8]byte
	copy(b[2:], id[:6])
	return time.UnixMilli(int64(binary.BigEndian.Uint64(b[:]))).UTC() //nolint:gosec // 48-bit timestamp fits int64
}

// Create stores the notification and its idempotency key in one statement; it returns the existing id on replay.
func (s *Store) Create(ctx context.Context, n *domain.Notification, idemKey string) (string, bool, error) {
	id, err := uuid.Parse(n.ID)
	if err != nil {
		return "", false, err
	}
	if idemKey == "" {
		idemKey = n.ID
	}
	channels := make([]string, len(n.Channels))
	for i, c := range n.Channels {
		channels[i] = string(c)
	}
	data, err := json.Marshal(n.Data)
	if err != nil {
		return "", false, err
	}
	tag, err := s.primary.Exec(ctx, s.Q.Create, n.Producer, idemKey, id, n.UserID, n.TemplateID, string(n.Category),
		string(n.Priority), channels, data, IDTime(id), string(n.Status))
	if err != nil {
		return "", false, err
	}
	if tag.RowsAffected() == 1 {
		return n.ID, true, nil
	}
	var existing uuid.UUID
	if err := s.primary.QueryRow(ctx, s.Q.Duplicate, n.Producer, idemKey).Scan(&existing); err != nil {
		return "", false, err
	}
	return existing.String(), false, nil
}

type channelState struct {
	Status string `json:"status"`
	Rank   int    `json:"rank"`
	Detail string `json:"detail"`
}

// Get loads a notification with its per-channel status.
func (s *Store) Get(ctx context.Context, rawID string) (*domain.Notification, error) {
	id, err := uuid.Parse(rawID)
	if err != nil {
		return nil, dynamo.ErrNotFound
	}
	args := []any{id}
	if s.level >= SchemaPartitioned {
		args = append(args, IDTime(id))
	}
	var (
		n          domain.Notification
		nid        uuid.UUID
		channels   []string
		data       map[string]string
		created    time.Time
		category   string
		priority   string
		status     string
		chanStatus map[string]channelState
	)
	err = s.reader.QueryRow(ctx, s.Q.Get, args...).Scan(&nid, &n.Producer, &n.UserID, &n.TemplateID, &category, &priority,
		&channels, &data, &created, &status, &chanStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, dynamo.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	n.ID, n.Category, n.Priority, n.Status, n.Data, n.CreatedAt = nid.String(), domain.Category(category), domain.Priority(priority), domain.Status(status), data, created.Unix()
	for _, c := range channels {
		n.Channels = append(n.Channels, domain.Channel(c))
	}
	n.ChannelStatus, n.ChannelDetail = map[string]domain.Status{}, map[string]string{}
	for ch, st := range chanStatus {
		n.ChannelStatus[ch] = domain.Status(st.Status)
		if st.Detail != "" {
			n.ChannelDetail[ch] = st.Detail
		}
	}
	return &n, nil
}

// ApplyStatus records a channel status only if it ranks above the stored one.
func (s *Store) ApplyStatus(ctx context.Context, id uuid.UUID, channel, status string, rank int, detail string) error {
	args := []any{id, channel, status, rank, detail}
	if s.level >= SchemaPartitioned {
		args = append(args, IDTime(id))
	}
	_, err := s.primary.Exec(ctx, s.Q.Status, args...)
	return err
}

type InboxItem struct {
	ID             int64
	NotificationID uuid.UUID
	Title, Body    string
	Read           bool
	CreatedAt      time.Time
}

// Inbox returns a user's newest inbox items.
func (s *Store) Inbox(ctx context.Context, userID string, limit int) ([]InboxItem, error) {
	rows, err := s.reader.Query(ctx, s.Q.Inbox, userID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (InboxItem, error) {
		var it InboxItem
		err := r.Scan(&it.ID, &it.NotificationID, &it.Title, &it.Body, &it.Read, &it.CreatedAt)
		return it, err
	})
}

// Unread counts a user's unread inbox items.
func (s *Store) Unread(ctx context.Context, userID string) (int, error) {
	var n int
	err := s.reader.QueryRow(ctx, s.Q.Unread, userID).Scan(&n)
	return n, err
}

// Sweep lists notifications stuck in SENT since before the cutoff.
func (s *Store) Sweep(ctx context.Context, before time.Time, limit int) (int, error) {
	rows, err := s.primary.Query(ctx, s.Q.Sweep, before, limit)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	return len(ids), err
}

// Connect opens a pool with an explicit size so connection counts are part of the experiment.
func Connect(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns, cfg.MinConns = maxConns, maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	return pool, pool.Ping(ctx)
}
