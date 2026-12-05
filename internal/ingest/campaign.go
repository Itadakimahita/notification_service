package ingest

import (
	"context"

	"notification-service/internal/domain"
)

type CampaignEmitter struct {
	Pub Publisher
}

// Create publishes a campaign recipient's notification; the producer is "campaign:<id>", so the id is unique per campaign and recipient.
func (e *CampaignEmitter) Create(ctx context.Context, n *domain.Notification, idemKey string) (string, bool, error) {
	n.ID = domain.NotificationID(n.Producer, idemKey)
	if err := e.Pub.Publish(ctx, n); err != nil {
		return "", false, err
	}
	return n.ID, true, nil
}
