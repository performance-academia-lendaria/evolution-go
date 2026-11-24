package instance_model

import "time"

// QRCommand survives removal of the instance it addresses.
type QRCommand struct {
	InstanceID  string    `gorm:"type:uuid;primaryKey"`
	Action      string    `gorm:"type:text;primaryKey;check:qr_command_action,action IN ('create','delete')"`
	OperationID string    `gorm:"type:uuid;primaryKey"`
	ClientName  string    `gorm:"type:text;not null"`
	Fingerprint string    `gorm:"type:char(64);not null"`
	Outcome     string    `gorm:"type:text;not null;check:qr_command_outcome,(action = 'create' AND outcome = 'created') OR (action = 'delete' AND outcome IN ('deleted','absent','kept'))"`
	CreatedAt   time.Time `gorm:"not null"`
}

func (QRCommand) TableName() string {
	return "qr_instance_commands"
}
