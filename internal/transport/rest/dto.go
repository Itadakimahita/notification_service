package rest

import (
	"time"

	"notification-service/internal/domain"
	"notification-service/internal/ingest"
)

type createRequest struct {
	UserID         string            `json:"user_id"`
	TemplateID     string            `json:"template_id"`
	Category       domain.Category   `json:"category"`
	Priority       domain.Priority   `json:"priority"`
	Channels       []domain.Channel  `json:"channels"`
	Data           map[string]string `json:"data"`
	SendAt         *time.Time        `json:"send_at"`
	ExpiresAt      *time.Time        `json:"expires_at"`
	IdempotencyKey string            `json:"idempotency_key"`
}

func (r createRequest) input() ingest.Input {
	return ingest.Input{
		UserID: r.UserID, TemplateID: r.TemplateID, Category: r.Category, Priority: r.Priority, Channels: r.Channels,
		Data: r.Data, SendAt: r.SendAt, ExpiresAt: r.ExpiresAt, IdempotencyKey: r.IdempotencyKey,
	}
}

type createResponse struct {
	NotificationID string `json:"notification_id"`
	Duplicate      bool   `json:"duplicate"`
}

type batchRequest struct {
	Items []createRequest `json:"items"`
}

type batchItemResult struct {
	Index          int    `json:"index"`
	NotificationID string `json:"notification_id,omitempty"`
	Duplicate      bool   `json:"duplicate,omitempty"`
	Error          string `json:"error,omitempty"`
}
