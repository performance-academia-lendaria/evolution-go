package instance_model

import "github.com/google/uuid"

// QRLogoutNotification is the delivery state of a confirmed history revocation.
type QRLogoutNotification struct {
	QRHistoryRevocation
	IntentMetadataPending             bool
	WebSocketRecipientTracking        bool
	WebhookPayload                    string
	NotificationClaimID               uuid.UUID
	NotificationConfirmedDestinations string
}
