package overload

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1 "notification-service/gen/go/notification/api/v1"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

func newTestLimiter() (*Limiter, *fakeClock) {
	c := &fakeClock{t: time.Unix(0, 0)}
	l := New()
	l.disabled = false
	l.now = c.now
	return l, c
}

func run(t *testing.T, l *Limiter, c *fakeClock, rtt time.Duration, n int) {
	for range n {
		release, err := l.Acquire(true)
		require.NoError(t, err)
		c.t = c.t.Add(rtt)
		release(true)
	}
}

func TestLimitShrinksWhenLatencyRises(t *testing.T) {
	l, c := newTestLimiter()
	run(t, l, c, time.Millisecond, 700)
	before := l.Limit()
	run(t, l, c, 20*time.Millisecond, 50)
	require.Less(t, l.Limit(), before)
}

func TestLowPriorityShedBeforeHigh(t *testing.T) {
	l, _ := newTestLimiter()
	l.limit = 100
	var releases []func(bool)
	for range 75 {
		r, err := l.Acquire(true)
		require.NoError(t, err)
		releases = append(releases, r)
	}
	_, err := l.Acquire(false)
	require.ErrorIs(t, err, ErrOverloaded)
	r, err := l.Acquire(true)
	require.NoError(t, err)
	releases = append(releases, r)
	for _, r := range releases {
		r(false)
	}
	require.Equal(t, 0, l.inflight)
}

func TestPriorityOfRequests(t *testing.T) {
	require.True(t, isHigh(&apiv1.CreateNotificationRequest{Category: "transactional"}))
	require.False(t, isHigh(&apiv1.CreateNotificationRequest{Category: "marketing"}))
	require.True(t, isHigh(&apiv1.CreateNotificationRequest{Category: "marketing", Priority: "high"}))
	require.True(t, isHigh(&apiv1.GetNotificationRequest{}))
	require.False(t, isHigh(&apiv1.BatchCreateNotificationsRequest{Items: []*apiv1.CreateNotificationRequest{{Category: "transactional"}, {Category: "marketing"}}}))
}
