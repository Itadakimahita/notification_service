package notificationv1

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func samples() map[string]proto.Message {
	return map[string]proto.Message{
		"NotificationRequested": &NotificationRequested{
			NotificationId: "01a1902a-473b-7e73-99bb-792b3445d324", Producer: "demo", UserId: "user-000042",
			TemplateId: "welcome", Category: "transactional", Priority: "high", Channels: []string{"push", "inapp"},
			Data: map[string]string{"name": "Dias", "code": "123456"}, CreatedAt: 1793420232,
		},
		"DispatchMessage": &DispatchMessage{
			NotificationId: "01a1902a-473b-7e73-99bb-792b3445d324", Producer: "demo", UserId: "user-000042", Channel: "push",
			Target: "fcm-token-0123456789abcdef0123456789abcdef0123456789abcdef", Platform: "ios",
			Title: "Hello Dias", Body: "Welcome, Dias! Your code is 123456.", Category: "transactional", Priority: "high", CreatedAt: 1793420232,
		},
		"StatusEvent": &StatusEvent{NotificationId: "01a1902a-473b-7e73-99bb-792b3445d324", Channel: "push", Status: "DELIVERED", Provider: "mock-push", At: 1793420240},
	}
}

func TestProtobufIsSmallerThanJSON(t *testing.T) {
	for name, m := range samples() {
		pb, err := proto.Marshal(m)
		require.NoError(t, err)
		js, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
		require.NoError(t, err)
		t.Logf("%-22s protobuf %4d B   json %4d B   protobuf is %.0f%% of json", name, len(pb), len(js), 100*float64(len(pb))/float64(len(js)))
		require.Less(t, len(pb), len(js), name)
	}
}

func BenchmarkEncode(b *testing.B) {
	m := samples()["DispatchMessage"]
	b.Run("protobuf", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, _ = proto.Marshal(m)
		}
	})
	b.Run("protojson", func(b *testing.B) {
		b.ReportAllocs()
		opts := protojson.MarshalOptions{UseProtoNames: true}
		for range b.N {
			_, _ = opts.Marshal(m)
		}
	})
	b.Run("encoding_json", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, _ = json.Marshal(m)
		}
	})
}

func BenchmarkDecode(b *testing.B) {
	m := samples()["DispatchMessage"]
	pbBytes, _ := proto.Marshal(m)
	jsBytes, _ := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
	b.Run("protobuf", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var out DispatchMessage
			_ = proto.Unmarshal(pbBytes, &out)
		}
	})
	b.Run("protojson", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var out DispatchMessage
			_ = protojson.Unmarshal(jsBytes, &out)
		}
	})
	b.Run("encoding_json", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var out DispatchMessage
			_ = json.Unmarshal(jsBytes, &out)
		}
	})
}
