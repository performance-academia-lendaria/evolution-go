package instance_model

import "time"

// QRCommand survives removal of the instance it addresses.
type QRCommand struct {
	InstanceID                   string     `gorm:"type:uuid;primaryKey"`
	Action                       string     `gorm:"type:text;primaryKey;check:qr_command_action,action IN ('create','delete')"`
	OperationID                  string     `gorm:"type:uuid;primaryKey"`
	ClientName                   string     `gorm:"type:text;not null;index:idx_qr_unlink_pending,priority:1,where:unlink_due_at IS NOT NULL"`
	Fingerprint                  string     `gorm:"type:char(64);not null"`
	Outcome                      string     `gorm:"type:text;not null;check:qr_command_outcome,(action = 'create' AND outcome = 'created') OR (action = 'delete' AND outcome IN ('deleted','absent','kept'))"`
	CreatedAt                    time.Time  `gorm:"not null"`
	UnlinkJID                    *string    `gorm:"column:unlink_jid;type:text"`
	UnlinkCredentialFingerprint  *string    `gorm:"type:text"`
	UnlinkAuthStore              *string    `gorm:"type:text"`
	UnlinkReconciliationRequired bool       `gorm:"not null;default:false"`
	UnlinkProxy                  *string    `gorm:"type:text"`
	UnlinkDueAt                  *time.Time `gorm:"index:idx_qr_unlink_pending,priority:2"`
	UnlinkCompletedAt            *time.Time // WhatsApp acknowledged; local cleanup can still be due.
}

type QRUnlinkCredential struct {
	Fingerprint string
	AuthStore   string
}

// QRDeleteReceipt separates the relational delete from device unlink.
type QRDeleteReceipt struct {
	Outcome                      string `json:"outcome"`
	UnlinkPending                bool   `json:"unlinkPending"`
	UnlinkReconciliationRequired bool   `json:"unlinkReconciliationRequired,omitempty"`
	OperationID                  string `json:"operationId,omitempty"`
}

func (QRCommand) TableName() string {
	return "qr_instance_commands"
}
