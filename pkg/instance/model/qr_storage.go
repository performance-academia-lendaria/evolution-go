package instance_model

import (
	"time"

	"github.com/google/uuid"
)

// QRInstanceState maps columns installed by the explicit QR migration.
type QRInstanceState struct {
	ID                      string     `gorm:"type:uuid;primaryKey"`
	QRAuthStoreID           *uuid.UUID `gorm:"type:uuid"`
	QRAuthGeneration        *uuid.UUID `gorm:"type:uuid"`
	QRCredentialFingerprint *string    `gorm:"type:text"`
	QRLeaseOwner            *uuid.UUID `gorm:"type:uuid"`
	QRLeaseGeneration       int64      `gorm:"not null;default:0"`
	QRLeaseExpiresAt        *time.Time
}

func (QRInstanceState) TableName() string {
	return "instances"
}

// QRAuthStoreBinding records the authorized generation outside the device store.
type QRAuthStoreBinding struct {
	StoreID    uuid.UUID  `gorm:"type:uuid;primaryKey"`
	Generation uuid.UUID  `gorm:"type:uuid;not null"`
	Status     string     `gorm:"type:text;not null;check:qr_auth_store_binding_status,status IN ('active','blocked')"`
	VerifiedAt *time.Time `gorm:"check:qr_auth_store_binding_verified,status <> 'active' OR verified_at IS NOT NULL"`
}

// QRDeviceUnlinkJob is independent of both the instance and the legacy command.
type QRDeviceUnlinkJob struct {
	InstanceID            uuid.UUID `gorm:"type:uuid;primaryKey"`
	OperationID           uuid.UUID `gorm:"type:uuid;primaryKey"`
	Origin                string    `gorm:"type:text;primaryKey;check:qr_device_unlink_origin,origin IN ('logout','delete')"`
	ClientName            string    `gorm:"type:text;not null;index:idx_qr_device_unlink_pending,priority:1,where:cleanup_completed_at IS NULL"`
	AuthStoreID           uuid.UUID `gorm:"type:uuid;not null"`
	AuthGeneration        uuid.UUID `gorm:"type:uuid;not null"`
	JID                   string    `gorm:"column:jid;type:text;not null"`
	CredentialFingerprint string    `gorm:"type:text;not null"`
	RequiredProxyRef      *string   `gorm:"type:text"`
	RetryAt               time.Time `gorm:"not null;index:idx_qr_device_unlink_pending,priority:2"`
	RemoteConfirmedAt     *time.Time
	CleanupCompletedAt    *time.Time `gorm:"check:qr_device_unlink_cleanup,cleanup_completed_at IS NULL OR remote_confirmed_at IS NOT NULL"`
}
