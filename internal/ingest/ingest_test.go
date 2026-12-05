package ingest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"notification-service/internal/domain"
	"notification-service/internal/store/dynamo"
)

type fakeStore struct {
	mu   sync.Mutex
	byID map[string]*domain.Notification
}

func (f *fakeStore) Publish(_ context.Context, n *domain.Notification) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byID[n.ID] = n
	return nil
}

func (f *fakeStore) Get(_ context.Context, id string) (*domain.Notification, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n, ok := f.byID[id]; ok {
		return n, nil
	}
	return nil, dynamo.ErrNotFound
}

func valid() Input {
	return Input{UserID: "u", TemplateID: "t", Category: domain.CategoryTransactional}
}

func TestDefaultPriorityByCategory(t *testing.T) {
	n, err := Input{UserID: "u", TemplateID: "t", Category: domain.CategoryMarketing}.Build("p", time.Now())
	require.NoError(t, err)
	require.Equal(t, domain.PriorityLow, n.Priority)
	n, err = valid().Build("p", time.Now())
	require.NoError(t, err)
	require.Equal(t, domain.PriorityHigh, n.Priority)
}

func TestValidationErrorsAreTyped(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	for name, in := range map[string]Input{
		"missing user": {TemplateID: "t", Category: domain.CategoryMarketing},
		"bad channel":  {UserID: "u", TemplateID: "t", Category: domain.CategoryMarketing, Channels: []domain.Channel{"fax"}},
		"expired":      {UserID: "u", TemplateID: "t", Category: domain.CategoryMarketing, ExpiresAt: &past},
	} {
		_, err := New(&fakeStore{byID: map[string]*domain.Notification{}}, nil, nil).Accept(context.Background(), "p", in)
		var ve *ValidationError
		require.True(t, errors.As(err, &ve), name)
	}
}

func TestBatchAndScopedGet(t *testing.T) {
	st := &fakeStore{byID: map[string]*domain.Notification{}}
	svc := New(st, st, nil)
	_, err := svc.AcceptBatch(context.Background(), "p", nil)
	var ve *ValidationError
	require.True(t, errors.As(err, &ve))

	res, err := svc.AcceptBatch(context.Background(), "p", []Input{valid(), {UserID: "u"}, valid()})
	require.NoError(t, err)
	require.Len(t, res, 3)
	require.NoError(t, res[0].Err)
	require.Error(t, res[1].Err)
	require.Equal(t, 2, res[2].Index)
	require.Len(t, st.byID, 2)

	_, err = svc.Get(context.Background(), "p", res[0].NotificationID)
	require.NoError(t, err)
	_, err = svc.Get(context.Background(), "other", res[0].NotificationID)
	require.ErrorIs(t, err, ErrNotFound)
}

type failingPub struct{}

func (failingPub) Publish(context.Context, *domain.Notification) error { return errors.New("kafka down") }

type countingReader struct{ calls int }

func (c *countingReader) Get(context.Context, string) (*domain.Notification, error) {
	c.calls++
	return nil, dynamo.ErrNotFound
}

type mapCache struct {
	mu sync.Mutex
	m  map[string]*domain.Notification
}

func (c *mapCache) Put(_ context.Context, n *domain.Notification) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[n.ID] = n
}

func (c *mapCache) Fill(ctx context.Context, n *domain.Notification) { c.Put(ctx, n) }

func (c *mapCache) Get(_ context.Context, id string) (*domain.Notification, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.m[id]
	return n, ok
}

func TestPublishFailureIsUnavailable(t *testing.T) {
	_, err := New(failingPub{}, nil, nil).Accept(context.Background(), "p", valid())
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestSameKeySameID(t *testing.T) {
	st := &fakeStore{byID: map[string]*domain.Notification{}}
	svc := New(st, st, nil)
	in := valid()
	in.IdempotencyKey = "k1"
	a, err := svc.Accept(context.Background(), "p", in)
	require.NoError(t, err)
	b, err := svc.Accept(context.Background(), "p", in)
	require.NoError(t, err)
	require.Equal(t, a.NotificationID, b.NotificationID)
	require.False(t, b.Duplicate)
}

func TestGetServedFromCache(t *testing.T) {
	st := &fakeStore{byID: map[string]*domain.Notification{}}
	cache := &mapCache{m: map[string]*domain.Notification{}}
	reader := &countingReader{}
	svc := New(st, reader, cache)
	res, err := svc.Accept(context.Background(), "p", valid())
	require.NoError(t, err)
	require.Eventually(t, func() bool { _, ok := cache.Get(context.Background(), res.NotificationID); return ok }, time.Second, 5*time.Millisecond)
	n, err := svc.Get(context.Background(), "p", res.NotificationID)
	require.NoError(t, err)
	require.Equal(t, res.NotificationID, n.ID)
	require.Zero(t, reader.calls)
	_, err = svc.Get(context.Background(), "other", res.NotificationID)
	require.ErrorIs(t, err, ErrNotFound)
}
