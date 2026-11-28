package instance_model

import (
	"time"

	"github.com/google/uuid"
)

type QRHistoryRevocation struct {
	InstanceID            uuid.UUID
	AuthStoreID           uuid.UUID
	AuthGeneration        uuid.UUID
	JID                   string `gorm:"column:jid"`
	CredentialFingerprint string
	ClientName            string
	ConfirmedAt           time.Time `gorm:"default:statement_timestamp()"`
	RetryAt               time.Time `gorm:"default:statement_timestamp()"`
	ClaimID               *uuid.UUID
	CompletedAt           *time.Time
	OnConnect             *bool
	NotificationDueAt     *time.Time `gorm:"-:migration"`
	NotifyLogout          bool       `gorm:"-"`
	LogoutHandledLive     bool       `gorm:"-"`
}

func (QRHistoryRevocation) TableName() string { return "qr_history_revocations" }

// QRLiveLogoutCompletion records an admitted live notice while the outbox
// schema is unavailable. It is installed with the base instance tables.
type QRLiveLogoutCompletion struct {
	InstanceID            uuid.UUID `gorm:"primaryKey;type:uuid"`
	AuthStoreID           uuid.UUID `gorm:"primaryKey;type:uuid"`
	AuthGeneration        uuid.UUID `gorm:"primaryKey;type:uuid"`
	JID                   string    `gorm:"primaryKey;column:jid"`
	CredentialFingerprint string    `gorm:"primaryKey"`
	ClientName            string
	OnConnect             *bool
	Handled               bool
	RetryAt               time.Time `gorm:"default:statement_timestamp()"`
}

func (q QRLiveLogoutCompletion) Revocation() QRHistoryRevocation {
	return QRHistoryRevocation{
		InstanceID: q.InstanceID, AuthStoreID: q.AuthStoreID, AuthGeneration: q.AuthGeneration,
		JID: q.JID, CredentialFingerprint: q.CredentialFingerprint, ClientName: q.ClientName,
		OnConnect: q.OnConnect, NotifyLogout: !q.Handled, LogoutHandledLive: q.Handled,
	}
}
