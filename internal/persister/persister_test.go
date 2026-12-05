package persister

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/domain"
	"notification-service/internal/kafkax"
)

func TestShouldFlush(t *testing.T) {
	now := time.Now()
	require.False(t, ShouldFlush(0, 500, now, 50*time.Millisecond, now))
	require.True(t, ShouldFlush(500, 500, now, 50*time.Millisecond, now))
	require.False(t, ShouldFlush(1, 500, now, 50*time.Millisecond, now.Add(10*time.Millisecond)))
	require.True(t, ShouldFlush(1, 500, now, 50*time.Millisecond, now.Add(50*time.Millisecond)))
}

func TestDecodeRoundTripAndSkipsGarbage(t *testing.T) {
	n := domain.NewNotification("p", "u", "t", domain.CategoryTransactional, domain.PriorityHigh,
		[]domain.Channel{domain.ChannelPush}, map[string]string{"k": "v"}, time.Unix(1700000000, 0))
	rec, err := kafkax.RequestedRecord(n)
	require.NoError(t, err)
	out := Decode([]*kgo.Record{rec, {Value: []byte{0xff, 0xff}}}, slog.Default())
	require.Len(t, out, 1)
	require.Equal(t, n.ID, out[0].ID)
	require.Equal(t, n.CreatedAt, out[0].CreatedAt)
	require.Equal(t, n.Channels, out[0].Channels)
	require.Equal(t, "v", out[0].Data["k"])
}
