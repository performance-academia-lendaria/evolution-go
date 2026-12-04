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
	AuthNoticeRetained    bool       `gorm:"-"`
}

func (QRHistoryRevocation) TableName() string { return "qr_history_revocations" }

// QRLogoutFallback retains the exact notice until the outbox schema is available.
type QRLogoutFallback struct {
	InstanceID            uuid.UUID `gorm:"primaryKey;type:uuid"`
	AuthStoreID           uuid.UUID `gorm:"primaryKey;type:uuid"`
	AuthGeneration        uuid.UUID `gorm:"primaryKey;type:uuid"`
	JID                   string    `gorm:"primaryKey;column:jid"`
	CredentialFingerprint string    `gorm:"primaryKey"`
	ClientName            string
	OnConnect             *bool
}

func (q QRLogoutFallback) Revocation() QRHistoryRevocation {
	return QRHistoryRevocation{
		InstanceID: q.InstanceID, AuthStoreID: q.AuthStoreID, AuthGeneration: q.AuthGeneration,
		JID: q.JID, CredentialFingerprint: q.CredentialFingerprint, ClientName: q.ClientName,
		OnConnect: q.OnConnect, NotifyLogout: true,
	}
}
