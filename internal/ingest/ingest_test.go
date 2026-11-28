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

func (f *fakeStore) Create(_ context.Context, n *domain.Notification, _ string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byID[n.ID] = n
	return n.ID, true, nil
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
		_, err := New(&fakeStore{byID: map[string]*domain.Notification{}}).Accept(context.Background(), "p", in)
		var ve *ValidationError
		require.True(t, errors.As(err, &ve), name)
	}
}

func TestBatchAndScopedGet(t *testing.T) {
	st := &fakeStore{byID: map[string]*domain.Notification{}}
	svc := New(st)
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
