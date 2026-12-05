package kafkax

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	events "notification-service/gen/go/notification/v1"
	"notification-service/internal/domain"
)

// RequestedRecord encodes a notification as a requested event keyed by user id, carrying its trace context.
func RequestedRecord(n *domain.Notification) (*kgo.Record, error) {
	val, err := proto.Marshal(RequestedEvent(n))
	if err != nil {
		return nil, err
	}
	rec := &kgo.Record{
		Topic:   TopicRequested,
		Key:     []byte(n.UserID),
		Value:   val,
		Headers: []kgo.RecordHeader{{Key: "notification_id", Value: []byte(n.ID)}},
	}
	if n.TraceParent != "" {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(n.TraceParent)})
	}
	return rec, nil
}

// RequestedEvent converts a notification into its protobuf requested event.
func RequestedEvent(n *domain.Notification) *events.NotificationRequested {
	channels := make([]string, len(n.Channels))
	for i, c := range n.Channels {
		channels[i] = string(c)
	}
	return &events.NotificationRequested{
		NotificationId: n.ID, Producer: n.Producer, UserId: n.UserID, TemplateId: n.TemplateID,
		Category: string(n.Category), Priority: string(n.Priority), Channels: channels, Data: n.Data,
		SendAt: n.SendAt, ExpiresAt: n.ExpiresAt, CreatedAt: n.CreatedAt,
	}
}

// FromRequested converts a requested event back into an accepted notification.
func FromRequested(e *events.NotificationRequested) *domain.Notification {
	n := &domain.Notification{
		ID: e.NotificationId, Producer: e.Producer, UserID: e.UserId, TemplateID: e.TemplateId,
		Category: domain.Category(e.Category), Priority: domain.Priority(e.Priority), Data: e.Data,
		SendAt: e.SendAt, ExpiresAt: e.ExpiresAt, CreatedAt: e.CreatedAt, Status: domain.StatusAccepted,
		ChannelStatus: map[string]domain.Status{}, ChannelDetail: map[string]string{}, ChannelRank: map[string]int{},
	}
	for _, c := range e.Channels {
		n.Channels = append(n.Channels, domain.Channel(c))
	}
	n.ComputeTTL()
	return n
}
