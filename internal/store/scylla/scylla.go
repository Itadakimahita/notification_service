package scylla

import (
	"context"
	"errors"
	"time"

	"github.com/gocql/gocql"

	"notification-service/internal/domain"
	"notification-service/internal/store/dynamo"
)

type Store struct {
	S   *gocql.Session
	LWT bool
}

// Connect opens a shard-aware session; conns is the number of connections per host shard.
func Connect(hosts []string, conns int) (*gocql.Session, error) {
	c := gocql.NewCluster(hosts...)
	c.Keyspace = "notif"
	c.Consistency = gocql.LocalOne
	c.SerialConsistency = gocql.LocalSerial
	c.NumConns = max(1, conns)
	c.Timeout = 5 * time.Second
	c.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	return c.CreateSession()
}

func uuidOf(s string) (gocql.UUID, error) { return gocql.ParseUUID(s) }

// Create claims the idempotency key with LWT, then writes the notification. There is no
// cross-table transaction: a crash between the two leaves a key without a notification.
func (s *Store) Create(ctx context.Context, n *domain.Notification, idemKey string) (string, bool, error) {
	id, err := uuidOf(n.ID)
	if err != nil {
		return "", false, err
	}
	if idemKey == "" {
		idemKey = n.ID
	}
	var existing gocql.UUID
	applied, err := s.S.Query(`INSERT INTO idempotency_keys (producer, key, notification_id) VALUES (?, ?, ?) IF NOT EXISTS`,
		n.Producer, idemKey, id).WithContext(ctx).ScanCAS(nil, nil, &existing)
	if err != nil {
		return "", false, err
	}
	if !applied {
		return existing.String(), false, nil
	}
	channels := make([]string, len(n.Channels))
	for i, c := range n.Channels {
		channels[i] = string(c)
	}
	err = s.S.Query(`INSERT INTO notifications (id, producer, user_id, template_id, category, priority, channels, data, created_at, status, status_rank)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, id, n.Producer, n.UserID, n.TemplateID, string(n.Category), string(n.Priority),
		channels, n.Data, time.Unix(n.CreatedAt, 0), string(n.Status), n.Status.Rank()).WithContext(ctx).Exec()
	return n.ID, err == nil, err
}

// Get reads the notification row and its channel rows (two partitions, two point reads).
func (s *Store) Get(ctx context.Context, rawID string) (*domain.Notification, error) {
	id, err := uuidOf(rawID)
	if err != nil {
		return nil, dynamo.ErrNotFound
	}
	var (
		n        domain.Notification
		channels []string
		created  time.Time
		cat, pri string
		status   string
	)
	err = s.S.Query(`SELECT producer, user_id, template_id, category, priority, channels, data, created_at, status FROM notifications WHERE id = ?`, id).
		WithContext(ctx).Scan(&n.Producer, &n.UserID, &n.TemplateID, &cat, &pri, &channels, &n.Data, &created, &status)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, dynamo.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	n.ID, n.Category, n.Priority, n.Status, n.CreatedAt = rawID, domain.Category(cat), domain.Priority(pri), domain.Status(status), created.Unix()
	for _, c := range channels {
		n.Channels = append(n.Channels, domain.Channel(c))
	}
	n.ChannelStatus, n.ChannelDetail = map[string]domain.Status{}, map[string]string{}
	iter := s.S.Query(`SELECT channel, status, detail FROM `+s.channelTable()+` WHERE notification_id = ?`, id).WithContext(ctx).Iter()
	var ch, st, detail string
	for iter.Scan(&ch, &st, &detail) {
		n.ChannelStatus[ch] = domain.Status(st)
		if detail != "" {
			n.ChannelDetail[ch] = detail
		}
	}
	return &n, iter.Close()
}

func (s *Store) channelTable() string {
	if s.LWT {
		return "notification_channels"
	}
	return "notification_channels_ts"
}

// RankTimestamp gives every status write of a notification the timestamp created_at + rank hours, so the
// highest rank wins last-write-wins without a read. It derives from the id, not the writer's clock, and
// stays in the past or near future, within ScyllaDB's restrict_future_timestamp guard.
func RankTimestamp(rank int, created time.Time) int64 {
	return created.UnixMicro() + int64(rank)*int64(time.Hour/time.Microsecond)
}

// IDTime returns the creation time embedded in a UUIDv7.
func IDTime(id gocql.UUID) time.Time {
	ms := int64(id[0])<<40 | int64(id[1])<<32 | int64(id[2])<<24 | int64(id[3])<<16 | int64(id[4])<<8 | int64(id[5])
	return time.UnixMilli(ms)
}

// ApplyStatus records a channel status only if it ranks above the stored one, via LWT or timestamp ordering.
func (s *Store) ApplyStatus(ctx context.Context, id gocql.UUID, channel, status string, rank int, detail string) error {
	if !s.LWT {
		return s.S.Query(`UPDATE notification_channels_ts USING TIMESTAMP ? SET status = ?, rank = ?, detail = ? WHERE notification_id = ? AND channel = ?`,
			RankTimestamp(rank, IDTime(id)), status, rank, detail, id, channel).WithContext(ctx).Exec()
	}
	var cur int
	applied, err := s.S.Query(`UPDATE notification_channels SET status = ?, rank = ?, detail = ? WHERE notification_id = ? AND channel = ? IF rank < ?`,
		status, rank, detail, id, channel, rank).WithContext(ctx).ScanCAS(&cur)
	if err != nil || applied || cur != 0 {
		return err
	}
	_, err = s.S.Query(`INSERT INTO notification_channels (notification_id, channel, status, rank, detail) VALUES (?, ?, ?, ?, ?) IF NOT EXISTS`,
		id, channel, status, rank, detail).WithContext(ctx).ScanCAS(nil, nil, nil, nil, nil)
	return err
}

// Inbox returns a user's newest items: one partition, read in clustering order.
func (s *Store) Inbox(ctx context.Context, userID string, limit int) (int, error) {
	iter := s.S.Query(`SELECT created_at, notification_id, title, body, read FROM inbox WHERE user_id = ? LIMIT ?`, userID, limit).WithContext(ctx).Iter()
	var (
		n    int
		at   time.Time
		nid  gocql.UUID
		t, b string
		read bool
	)
	for iter.Scan(&at, &nid, &t, &b, &read) {
		n++
	}
	return n, iter.Close()
}

// UnreadScan counts unread items by reading the user's whole inbox partition: the untuned way.
func (s *Store) UnreadScan(ctx context.Context, userID string) (int64, error) {
	var n int64
	err := s.S.Query(`SELECT count(*) FROM inbox WHERE user_id = ? AND read = false ALLOW FILTERING`, userID).WithContext(ctx).Scan(&n)
	return n, err
}

// Unread reads the precomputed counter.
func (s *Store) Unread(ctx context.Context, userID string) (int64, error) {
	var n int64
	err := s.S.Query(`SELECT unread FROM inbox_unread WHERE user_id = ?`, userID).WithContext(ctx).Scan(&n)
	if errors.Is(err, gocql.ErrNotFound) {
		return 0, nil
	}
	return n, err
}
