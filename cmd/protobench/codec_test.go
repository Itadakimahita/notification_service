package main

import (
	"encoding/json"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	apiv1 "notification-service/gen/go/notification/api/v1"
	"notification-service/internal/domain"
)

func sampleNotification() *domain.Notification {
	n := domain.NewNotification("bench", "user-000042", "order_shipped", domain.CategoryTransactional, domain.PriorityHigh,
		[]domain.Channel{"push", "email", "inapp"}, map[string]string{"name": "Dias", "code": "123456", "order_id": "ord-7f3a9c21",
			"amount": "12 990 KZT", "link": "https://example.com/orders/ord-7f3a9c21"}, time.Now())
	n.ChannelStatus = map[string]domain.Status{"push": "DELIVERED", "email": "SENT", "inapp": "DELIVERED"}
	return n
}

func protoNotification(n *domain.Notification) *apiv1.Notification {
	out := &apiv1.Notification{NotificationId: n.ID, Producer: n.Producer, UserId: n.UserID, TemplateId: n.TemplateID,
		Category: string(n.Category), Priority: string(n.Priority), Data: n.Data, CreatedAt: n.CreatedAt, Status: string(n.Status),
		ChannelStatus: map[string]string{}}
	for _, c := range n.Channels {
		out.Channels = append(out.Channels, string(c))
	}
	for k, v := range n.ChannelStatus {
		out.ChannelStatus[k] = string(v)
	}
	return out
}

// BenchmarkCodec compares encode+decode cost of the create request and the get response payloads.
func BenchmarkCodec(b *testing.B) {
	restReq, protoReq := restSample(), protoSample()
	n := sampleNotification()
	pn := protoNotification(n)

	b.Run("create/json", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf, _ := json.Marshal(restReq)
			var out restItem
			_ = json.Unmarshal(buf, &out)
			b.ReportMetric(float64(len(buf)), "bytes/msg")
		}
	})
	b.Run("create/proto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf, _ := proto.Marshal(protoReq)
			var out apiv1.CreateNotificationRequest
			_ = proto.Unmarshal(buf, &out)
			b.ReportMetric(float64(len(buf)), "bytes/msg")
		}
	})
	b.Run("get/json", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf, _ := json.Marshal(n)
			var out domain.Notification
			_ = json.Unmarshal(buf, &out)
			b.ReportMetric(float64(len(buf)), "bytes/msg")
		}
	})
	b.Run("get/proto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf, _ := proto.Marshal(pn)
			var out apiv1.Notification
			_ = proto.Unmarshal(buf, &out)
			b.ReportMetric(float64(len(buf)), "bytes/msg")
		}
	})
}
