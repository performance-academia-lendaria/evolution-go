package instance_model

import (
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

type Instance struct {
	Id               string    `json:"id" gorm:"type:uuid;primaryKey"`
	Name             string    `json:"name"`
	Token            string    `json:"token" gorm:"unique"`
	Webhook          string    `json:"webhook"`
	RabbitmqEnable   string    `json:"rabbitmqEnable"`
	WebSocketEnable  string    `json:"websocketEnable"`
	NatsEnable       string    `json:"natsEnable"`
	Jid              string    `json:"jid" gorm:"column:jid"`
	Qrcode           string    `json:"qrcode" gorm:"type:text"`
	Connected        bool      `json:"connected"`
	Expiration       int64     `json:"expiration"`
	DisconnectReason string    `json:"disconnect_reason"`
	Events           string    `json:"events"`
	OsName           string    `json:"os_name"`
	Proxy            string    `json:"proxy"`
	ClientName       string    `json:"client_name"`
	CreatedAt        time.Time `json:"createdAt" gorm:"autoCreateTime"`

	PendingPairingJID        *string              `json:"-" gorm:"column:pending_pairing_jid"`
	PendingPairingCheckpoint *QRPairingCheckpoint `json:"-" gorm:"type:jsonb;serializer:json"`
	QRAuthStoreID            *uuid.UUID           `json:"-" gorm:"->;-:migration;column:qr_auth_store_id"`
	QRAuthGeneration         *uuid.UUID           `json:"-" gorm:"->;-:migration;column:qr_auth_generation"`
	QRCredentialFingerprint  *string              `json:"-" gorm:"->;-:migration;column:qr_credential_fingerprint"`
	LegacyLogoutReceiptID    *uuid.UUID           `json:"-" gorm:"type:uuid"`

	// Advanced Settings
	AlwaysOnline  bool   `json:"alwaysOnline" gorm:"default:false"`
	RejectCall    bool   `json:"rejectCall" gorm:"default:false"`
	MsgRejectCall string `json:"msgRejectCall" gorm:"default:''"`
	ReadMessages  bool   `json:"readMessages" gorm:"default:false"`
	IgnoreGroups  bool   `json:"ignoreGroups" gorm:"default:false"`
	IgnoreStatus  bool   `json:"ignoreStatus" gorm:"default:false"`
}

type QRPairingCheckpoint struct {
	AttemptID             string         `json:"attempt_id"`
	Phase                 QRPairingPhase `json:"phase"`
	CredentialFingerprint string         `json:"credential_fingerprint,omitempty"`
	AuthStoreID           *uuid.UUID     `json:"auth_store_id,omitempty"`
	AuthGeneration        *uuid.UUID     `json:"auth_generation,omitempty"`
	LegacyWrite           bool           `json:"legacy_write,omitempty"`
	RollbackKnown         bool           `json:"rollback_known,omitempty"`
}

func (m *Instance) HasQRAuthProof() bool {
	return m.QRAuthStoreID != nil || m.QRAuthGeneration != nil || m.QRCredentialFingerprint != nil ||
		m.PendingPairingCheckpoint.HasQRAuthProof()
}

func (m *Instance) AllowsLegacyHost(host string) bool {
	return m.ClientName == host || (m.PendingPairingJID == nil && m.PendingPairingCheckpoint == nil && !m.HasQRAuthProof() &&
		(host == "" || m.ClientName == ""))
}

func (c *QRPairingCheckpoint) HasQRAuthProof() bool {
	return c != nil && (c.AuthStoreID != nil || c.AuthGeneration != nil)
}

func (c *QRPairingCheckpoint) IsLegacyWrite() bool { return c != nil && c.LegacyWrite }

type QRPairingPhase string

const (
	QRPairingReserved   QRPairingPhase = "reserved"
	QRPairingWriting    QRPairingPhase = "writing"
	QRPairingCanConfirm QRPairingPhase = "can_confirm"
)

// AdvancedSettings representa as configurações avançadas de uma instância
type AdvancedSettings struct {
	AlwaysOnline  bool   `json:"alwaysOnline"`
	RejectCall    bool   `json:"rejectCall"`
	MsgRejectCall string `json:"msgRejectCall"`
	ReadMessages  bool   `json:"readMessages"`
	IgnoreGroups  bool   `json:"ignoreGroups"`
	IgnoreStatus  bool   `json:"ignoreStatus"`
}

func (m *Instance) BeforeCreate(tx *gorm.DB) (err error) {
	if m.Id == "" {
		m.Id = uuid.New().String()
	}
	return
}
