package scylla

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"

	"notification-service/internal/domain"
	"notification-service/internal/store/dynamo"
)

const (
	readTimeout  = 500 * time.Millisecond
	writeTimeout = 2 * time.Second
	writeLimit   = 64
)

var rankBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// StatusTimestamp orders status writes of one notification by rank alone, using one fixed base for every notification.
func StatusTimestamp(rank int) int64 {
	return rankBase.UnixMicro() + int64(rank)*int64(time.Hour/time.Microsecond)
}

// ConnectLive opens a token-aware session on keyspace; disableDiscovery skips peer lookup for clients behind NAT (kind pods).
func ConnectLive(hosts []string, keyspace string, disableDiscovery bool) (*gocql.Session, error) {
	c := gocql.NewCluster(hosts...)
	c.Keyspace = keyspace
	c.Consistency = gocql.LocalOne
	c.Timeout = writeTimeout
	c.ConnectTimeout = 5 * time.Second
	c.NumConns = 2
	c.DisableInitialHostLookup = disableDiscovery
	c.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	return c.CreateSession()
}

type Hot struct {
	S *gocql.Session
}

// NewHot wraps a session as the hot-path notification, status and inbox store.
func NewHot(s *gocql.Session) *Hot { return &Hot{S: s} }

// Write stores notifications with concurrent single-partition inserts; a repeated id simply overwrites the row.
func (h *Hot) Write(ctx context.Context, ns []*domain.Notification) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(writeLimit)
	for _, n := range ns {
		g.Go(func() error {
			id, err := gocql.ParseUUID(n.ID)
			if err != nil {
				return nil
			}
			channels := make([]string, len(n.Channels))
			for i, c := range n.Channels {
				channels[i] = string(c)
			}
			wctx, cancel := context.WithTimeout(ctx, writeTimeout)
			defer cancel()
			return h.S.Query(`INSERT INTO notifications (id, producer, user_id, template_id, category, priority, channels, data, created_at, send_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, id, n.Producer, n.UserID, n.TemplateID, string(n.Category), string(n.Priority),
				channels, n.Data, time.Unix(n.CreatedAt, 0), n.SendAt, n.ExpiresAt).
				WithContext(wctx).Idempotent(true).Exec()
		})
	}
	return g.Wait()
}

// Get reads a notification and its per-channel status (two point reads); missing rows and bad ids are ErrNotFound.
func (h *Hot) Get(ctx context.Context, rawID string) (*domain.Notification, error) {
	id, err := gocql.ParseUUID(rawID)
	if err != nil {
		return nil, dynamo.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	var (
		n        domain.Notification
		channels []string
		created  time.Time
		cat, pri string
	)
	err = h.S.Query(`SELECT producer, user_id, template_id, category, priority, channels, data, created_at, send_at, expires_at FROM notifications WHERE id = ?`, id).
		WithContext(ctx).Scan(&n.Producer, &n.UserID, &n.TemplateID, &cat, &pri, &channels, &n.Data, &created, &n.SendAt, &n.ExpiresAt)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, dynamo.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	n.ID, n.Category, n.Priority, n.Status, n.CreatedAt = rawID, domain.Category(cat), domain.Priority(pri), domain.StatusAccepted, created.Unix()
	for _, c := range channels {
		n.Channels = append(n.Channels, domain.Channel(c))
	}
	n.ChannelStatus, n.ChannelDetail, n.ChannelRank = map[string]domain.Status{}, map[string]string{}, map[string]int{}
	iter := h.S.Query(`SELECT channel, status, rank, detail FROM notification_channels_ts WHERE notification_id = ?`, id).WithContext(ctx).Iter()
	var (
		ch, st, detail string
		rank           int
		best           = -1
	)
	for iter.Scan(&ch, &st, &rank, &detail) {
		n.ChannelStatus[ch] = domain.Status(st)
		n.ChannelRank[ch] = rank
		if detail != "" {
			n.ChannelDetail[ch] = detail
		}
		if rank > best {
			best, n.Status = rank, domain.Status(st)
		}
	}
	return &n, iter.Close()
}

// Apply records a channel status as a blind upsert; the rank-based write timestamp makes the highest rank win.
func (h *Hot) Apply(ctx context.Context, nid, channel string, st domain.Status, detail string) error {
	id, err := gocql.ParseUUID(nid)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return h.S.Query(`UPDATE notification_channels_ts USING TIMESTAMP ? SET status = ?, rank = ?, detail = ? WHERE notification_id = ? AND channel = ?`,
		StatusTimestamp(st.Rank()), string(st), st.Rank(), detail, id, channel).WithContext(ctx).Idempotent(true).Exec()
}

// inboxItemID encodes the clustering key so MarkRead can address the row.
func inboxItemID(created time.Time, nid gocql.UUID) string {
	return fmt.Sprintf("%013d_%s", created.UnixMilli(), nid.String())
}

// parseInboxItemID splits an item id back into its clustering key.
func parseInboxItemID(itemID string) (time.Time, gocql.UUID, error) {
	ms, rawID, ok := strings.Cut(itemID, "_")
	if !ok {
		return time.Time{}, gocql.UUID{}, dynamo.ErrNotFound
	}
	v, err := strconv.ParseInt(ms, 10, 64)
	if err != nil {
		return time.Time{}, gocql.UUID{}, dynamo.ErrNotFound
	}
	id, err := gocql.ParseUUID(rawID)
	if err != nil {
		return time.Time{}, gocql.UUID{}, dynamo.ErrNotFound
	}
	return time.UnixMilli(v), id, nil
}

// Put stores an inbox item and counts it as unread only the first time, so a redelivered message is not counted twice.
func (h *Hot) Put(ctx context.Context, userID, notificationID, title, body string, createdAt int64) error {
	nid, err := gocql.ParseUUID(notificationID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	created := time.Unix(createdAt, 0)
	var existing bool
	err = h.S.Query(`SELECT read FROM inbox WHERE user_id = ? AND created_at = ? AND notification_id = ?`, userID, created, nid).
		WithContext(ctx).Scan(&existing)
	switch {
	case err == nil:
		return nil
	case !errors.Is(err, gocql.ErrNotFound):
		return err
	}
	if err := h.S.Query(`INSERT INTO inbox (user_id, created_at, notification_id, title, body, read) VALUES (?, ?, ?, ?, ?, false)`,
		userID, created, nid, title, body).WithContext(ctx).Exec(); err != nil {
		return err
	}
	return h.S.Query(`UPDATE inbox_unread SET unread = unread + 1 WHERE user_id = ?`, userID).WithContext(ctx).Exec()
}

// List returns a user's inbox newest first; the cursor is the driver's paging state.
func (h *Hot) List(ctx context.Context, userID string, limit int32, cursor string) ([]dynamo.InboxItem, string, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	state, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, "", err
	}
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	iter := h.S.Query(`SELECT created_at, notification_id, title, body, read FROM inbox WHERE user_id = ?`, userID).
		WithContext(ctx).PageSize(int(limit)).PageState(state).Iter()
	var (
		items   []dynamo.InboxItem
		created time.Time
		nid     gocql.UUID
		item    dynamo.InboxItem
	)
	for iter.Scan(&created, &nid, &item.Title, &item.Body, &item.Read) {
		item.ID, item.CreatedAt = inboxItemID(created, nid), created.Unix()
		items = append(items, item)
	}
	next := iter.PageState()
	if err := iter.Close(); err != nil {
		return nil, "", err
	}
	return items, base64.RawURLEncoding.EncodeToString(next), nil
}

// MarkRead marks an inbox item read and decrements the unread counter only if it was unread.
func (h *Hot) MarkRead(ctx context.Context, userID, itemID string) error {
	created, nid, err := parseInboxItemID(itemID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	var read bool
	err = h.S.Query(`SELECT read FROM inbox WHERE user_id = ? AND created_at = ? AND notification_id = ?`, userID, created, nid).
		WithContext(ctx).Scan(&read)
	if errors.Is(err, gocql.ErrNotFound) {
		return dynamo.ErrNotFound
	}
	if err != nil || read {
		return err
	}
	if err := h.S.Query(`UPDATE inbox SET read = true WHERE user_id = ? AND created_at = ? AND notification_id = ?`, userID, created, nid).
		WithContext(ctx).Exec(); err != nil {
		return err
	}
	return h.S.Query(`UPDATE inbox_unread SET unread = unread - 1 WHERE user_id = ?`, userID).WithContext(ctx).Exec()
}

// Unread returns the unread badge count with one point read.
func (h *Hot) Unread(ctx context.Context, userID string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	var n int64
	err := h.S.Query(`SELECT unread FROM inbox_unread WHERE user_id = ?`, userID).WithContext(ctx).Scan(&n)
	if errors.Is(err, gocql.ErrNotFound) {
		return 0, nil
	}
	return n, err
}
