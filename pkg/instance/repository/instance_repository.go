package instance_repository

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/gomessguii/logger"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	label_model "github.com/evolution-foundation/evolution-go/pkg/label/model"
	label_repository "github.com/evolution-foundation/evolution-go/pkg/label/repository"

	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	message_repository "github.com/evolution-foundation/evolution-go/pkg/message/repository"
)

type InstanceRepository interface {
	CheckQRHistoryRevocations(context.Context) error
	WithQRActiveHistory(context.Context, *instance_model.Instance, func(*instance_model.Instance) error) error
	RecordQRHistoryRevocation(context.Context, instance_model.QRHistoryRevocation, string) (bool, error)
	RecordQRLogoutFallback(context.Context, instance_model.QRHistoryRevocation) error
	PendingQRLogoutFallbacks(context.Context, string) ([]instance_model.QRLogoutFallback, error)
	ClearQRLogoutFallback(context.Context, instance_model.QRHistoryRevocation) error
	MarkQRHistoryRevocationOffline(context.Context, instance_model.QRHistoryRevocation, string) (bool, error)
	ClaimQRHistoryRevocation(context.Context, string) (*instance_model.QRHistoryRevocation, error)
	CompleteQRHistoryRevocation(context.Context, *instance_model.QRHistoryRevocation) error
	PromoteQRLogoutIntent(context.Context, string, *QRLogoutIntentCursor) (bool, error)
	HasScheduledQRLogoutNotification(context.Context, instance_model.QRHistoryRevocation) (bool, error)
	ClaimQRLogoutNotification(context.Context, string, time.Duration) (*instance_model.QRLogoutNotification, error)
	ClaimQRLogoutWithWebSocketReceivers(context.Context, string, time.Duration, []string, bool) (*instance_model.QRLogoutNotification, error)
	RetryQRLogoutNotification(context.Context, *instance_model.QRLogoutNotification) error
	RetryQRLogoutWebSocket(context.Context, *instance_model.QRLogoutNotification, time.Duration) error
	WithQRLogoutAssignment(context.Context, *instance_model.QRLogoutNotification, func(*instance_model.Instance, *bool) error) error
	WithQRLogoutRoute(context.Context, *instance_model.QRLogoutNotification, func(*instance_model.Instance) error) error
	PinQRLogoutWebhookPayload(context.Context, *instance_model.QRLogoutNotification, string, func(*instance_model.Instance, *bool) error) (string, bool, error)
	FinalizeQRLogoutWebhookPayload(context.Context, *instance_model.QRLogoutNotification, string, func(*instance_model.Instance, *bool) error) error
	DiscardUnsentQRLogoutWebhookPayload(context.Context, *instance_model.QRLogoutNotification, string) error
	SaveQRLogoutProgress(context.Context, *instance_model.QRLogoutNotification, string) error
	CompleteQRLogoutNotification(context.Context, *instance_model.QRLogoutNotification, func(*instance_model.Instance) error) error
	ClaimQRUnlink(context.Context, string, time.Time) (*instance_model.QRCommand, error)
	ClaimConfirmedQRUnlink(context.Context, string, time.Time) (*instance_model.QRCommand, error)
	AcknowledgeQRUnlink(context.Context, *instance_model.QRCommand) error
	CompleteQRUnlink(context.Context, *instance_model.QRCommand) error
	CompleteQRLogoutCleanup(ctx context.Context, owner, jid string, credential instance_model.QRUnlinkCredential) error
	IsQRDeviceAssigned(context.Context, string) (bool, error)
	CreateQR(context.Context, instance_model.Instance, string, bool, ...QRProxyPin) error
	DeleteQR(context.Context, QRDelete, func() bool) (string, *instance_model.Instance, error)
	ReadQRDelete(context.Context, string, string, string, string) (string, error)
	ReadQRDeleteReceipt(context.Context, string, string, string, string) (instance_model.QRDeleteReceipt, error)
	ReadQRCreate(context.Context, string, string) (*instance_model.Instance, error)
	Create(instance instance_model.Instance) (*instance_model.Instance, error)
	GetInstanceByID(instanceId string) (*instance_model.Instance, error)
	GetInstanceByIDContext(context.Context, string) (*instance_model.Instance, error)
	GetConnectedInstanceByID(instanceId string) (*instance_model.Instance, error)
	GetInstanceByToken(token string) (*instance_model.Instance, error)
	GetInstanceByName(name string) (*instance_model.Instance, error)
	UpdateDisconnected(id string, clearEvents bool) error
	UpdateDisconnectedContext(ctx context.Context, id string, clearEvents bool) error
	MarkSavedQRDisconnected(ctx context.Context, id, owner, jid string) error
	UpdateLoggedOut(id, jid, reason, executingHost string, credential instance_model.QRUnlinkCredential) (string, error)
	ResetRejectedPairing(ctx context.Context, instanceID, owner string) error
	UpdateConnectionSettings(context.Context, *instance_model.Instance, bool) error
	RenewWebhookAuthorization(ctx context.Context, instanceID, owner, previous, next string) error
	ReserveQRPairing(ctx context.Context, id, owner, expectedJID, jid, attemptID string) error
	BeginQRPairingCredential(ctx context.Context, id, owner, jid, attemptID, fingerprint string) error
	BeginQRPairingReceipt(ctx context.Context, id, owner, jid string, checkpoint instance_model.QRPairingCheckpoint, reserve func(context.Context) error) error
	CheckQRAuthStore(ctx context.Context, storeID, generation uuid.UUID) error
	WithQRAuthStore(ctx context.Context, storeID, generation uuid.UUID, read func() error) error
	WithQRPromotedDevice(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error
	WithQRLegacyDevice(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error
	WithQRLegacyAssignment(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error
	ConfirmQRRestoredSession(ctx context.Context, expected *instance_model.Instance, verify func() error) error
	ConfirmQRLegacySession(ctx context.Context, expected *instance_model.Instance, verify func(*instance_model.Instance) error) error
	ListQRPairingRollbacks(ctx context.Context, owner string) ([]instance_model.Instance, error)
	RememberQRPairingRollback(ctx context.Context, id, owner, jid string, checkpoint instance_model.QRPairingCheckpoint) error
	ReleaseUnwrittenQRPairingCredential(ctx context.Context, id, owner, jid, attemptID, fingerprint string) error
	ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attemptID string, checkCredential func(context.Context, instance_model.QRPairingCheckpoint) (bool, error)) error
	UpdatePairing(ctx context.Context, id, jid, attemptID string, verifyReceipt func(context.Context, instance_model.QRPairingCheckpoint) error) error
	UpdateConnected(userId string, status bool, disconnectReason string) error
	UpdateConnectedContext(ctx context.Context, userId string, status bool, disconnectReason string) error
	UpdateQrcode(userId string, qr string) error
	UpdateQrcodeContext(ctx context.Context, userId string, qr string) error
	UpdateProxy(userId string, proxy string) error
	UpdateJid(userId string, jid string) error
	GetInstancesToRestore(clientName string) ([]*instance_model.Instance, error)
	GetAll(clientName string) ([]*instance_model.Instance, error)
	Delete(ctx context.Context, instance *instance_model.Instance, executingHost string, lookup QRUnlinkCredentialLookup) (string, *instance_model.Instance, error)
	GetAdvancedSettings(instanceId string) (*instance_model.AdvancedSettings, error)
	UpdateAdvancedSettings(instanceId string, settings *instance_model.AdvancedSettings) error
}

var ErrInstanceWebhookConflict = errors.New("instance is already configured with a different webhook")

type instanceRepository struct {
	db          *gorm.DB
	labelRepo   label_repository.LabelRepository
	messageRepo message_repository.MessageRepository
}

func (i *instanceRepository) Create(instance instance_model.Instance) (*instance_model.Instance, error) {
	explicitID := instance.Id != ""
	if explicitID {
		id, err := uuid.Parse(instance.Id)
		if err != nil {
			return nil, err
		}
		instance.Id = id.String()
	} else {
		instance.Id = uuid.NewString()
	}
	err := i.withQRInstance(context.Background(), instance.Id, func(tx *gorm.DB) error {
		if explicitID {
			if err := checkQRRetirement(tx, instance.Id); err != nil {
				return err
			}
			if _, err := qrReceipt(tx, instance.Id, "create", instance.Id); !errors.Is(err, gorm.ErrRecordNotFound) {
				if err != nil {
					return err
				}
				return ErrQRCommandConflict
			}
		}
		if instance.Jid != "" {
			if err := lockQRDevice(tx, instance.Jid); err != nil {
				return err
			}
			var guarded bool
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM instances
				WHERE (jid = ? AND NOT (`+qrInstanceWithoutPromotedProof+`))
				OR (pending_pairing_jid = ? AND (
					pending_pairing_checkpoint ->> 'auth_store_id' IS NOT NULL
					OR pending_pairing_checkpoint ->> 'auth_generation' IS NOT NULL)))`, instance.Jid, instance.Jid).
				Scan(&guarded).Error; err != nil {
				return err
			}
			if guarded {
				return ErrQRCommandConflict
			}
		}
		if err := lockInstanceName(tx, instance.Name); err != nil {
			return err
		}
		var existing instance_model.Instance
		if err := tx.Where("name = ?", instance.Name).Take(&existing).Error; !errors.Is(err, gorm.ErrRecordNotFound) {
			if err != nil {
				return err
			}
			return fmt.Errorf("instance already exists")
		}
		return tx.Create(&instance).Error
	})
	if err != nil {
		return nil, err
	}
	return &instance, nil
}

func (i *instanceRepository) GetInstanceByToken(token string) (*instance_model.Instance, error) {
	var instance instance_model.Instance
	err := i.db.Where("token = ?", token).First(&instance).Error
	if err != nil {
		return nil, err
	}

	return &instance, nil
}

func (i *instanceRepository) GetInstanceByName(name string) (*instance_model.Instance, error) {
	var instance instance_model.Instance
	err := i.db.Where("name = ?", name).First(&instance).Error
	if err != nil {
		return nil, err
	}

	return &instance, nil
}

func (i *instanceRepository) GetInstanceByID(instanceId string) (*instance_model.Instance, error) {
	return i.GetInstanceByIDContext(context.Background(), instanceId)
}

func (i *instanceRepository) GetInstanceByIDContext(ctx context.Context, instanceId string) (*instance_model.Instance, error) {
	// Valida o formato do UUID
	if _, err := uuid.Parse(instanceId); err != nil {
		return nil, fmt.Errorf("invalid UUID format: %v", err)
	}

	var instance instance_model.Instance
	err := i.db.WithContext(ctx).Where("id = ?", instanceId).First(&instance).Error
	if err != nil {
		return nil, err
	}

	return &instance, nil
}

func (i *instanceRepository) GetConnectedInstanceByID(instanceId string) (*instance_model.Instance, error) {
	var instance instance_model.Instance
	err := i.db.Where("id = ? AND connected = ?", instanceId, true).First(&instance).Error
	if err != nil {
		return nil, err
	}

	return &instance, nil
}

func (i *instanceRepository) UpdateDisconnected(id string, clearEvents bool) error {
	return i.UpdateDisconnectedContext(context.Background(), id, clearEvents)
}

func (i *instanceRepository) UpdateDisconnectedContext(ctx context.Context, id string, clearEvents bool) error {
	updates := map[string]interface{}{"connected": false}
	if clearEvents {
		updates["events"] = ""
	}
	return updateExistingInstance(i.db.WithContext(ctx).Model(&instance_model.Instance{}).Where("id = ?", id).Updates(updates))
}

func (i *instanceRepository) MarkSavedQRDisconnected(ctx context.Context, id, owner, jid string) error {
	return i.db.WithContext(ctx).Model(&instance_model.Instance{}).
		Where("id = ? AND client_name = ? AND jid = ? AND pending_pairing_jid IS NULL AND connected", id, owner, jid).
		Update("connected", false).Error
}

func (i *instanceRepository) UpdateLoggedOut(id, jid, reason, executingHost string, credential instance_model.QRUnlinkCredential) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var owner string
	err := i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		updates := map[string]any{
			"connected": false, "jid": "", "qrcode": "", "pending_pairing_jid": nil, "pending_pairing_checkpoint": nil,
		}
		if reason != "" {
			updates["disconnect_reason"] = reason
		}
		var instance instance_model.Instance
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id = ? AND ((pending_pairing_jid IS NULL AND COALESCE(jid, '') = ?) OR pending_pairing_jid = ?)", id, jid, jid).
			Take(&instance).Error; err != nil {
			return err
		}
		if instance.HasQRAuthProof() && !confirmedLegacyWriteLogout(&instance, jid, reason, executingHost, credential) {
			return ErrQRPairingCredentialUncertain
		}
		if !instance.AllowsLegacyHost(executingHost) {
			return gorm.ErrRecordNotFound
		}
		if jid != "" {
			if err := lockQRDevice(tx, jid); err != nil {
				return err
			}
			owner = executingHost
			updates["legacy_logout_receipt_id"] = nil
			restoredOnUnnamedHost := owner == "" && instance.ClientName != ""
			receiptID, err := retainQRLogoutCleanup(tx, id, owner, jid, credential, restoredOnUnnamedHost)
			if err != nil {
				return err
			}
			if restoredOnUnnamedHost {
				updates["legacy_logout_receipt_id"] = receiptID
			}
		}
		return updateExistingInstance(tx.Model(&instance).Updates(updates))
	})
	return owner, err
}

func updateExistingInstance(result *gorm.DB) error {
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

func (i *instanceRepository) UpdateConnectionSettings(ctx context.Context, instance *instance_model.Instance, preserveWebhook bool) error {
	query := i.db.WithContext(ctx).Model(&instance_model.Instance{}).
		Where("id = ? AND COALESCE(client_name, '') = ?", instance.Id, instance.ClientName)
	if preserveWebhook {
		query = query.Where("(webhook IS NULL OR webhook IN ('', 'disabled') OR webhook = ?)", instance.Webhook)
	}
	result := query.Updates(map[string]interface{}{
		"events":            instance.Events,
		"webhook":           instance.Webhook,
		"rabbitmq_enable":   instance.RabbitmqEnable,
		"nats_enable":       instance.NatsEnable,
		"web_socket_enable": instance.WebSocketEnable,
	})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		if preserveWebhook {
			var current instance_model.Instance
			if err := i.db.WithContext(ctx).Where("id = ? AND client_name = ?", instance.Id, instance.ClientName).First(&current).Error; err != nil {
				return err
			}
			return ErrInstanceWebhookConflict
		}
		return gorm.ErrRecordNotFound
	}
	return nil
}

func (i *instanceRepository) RenewWebhookAuthorization(ctx context.Context, instanceID, owner, previous, next string) error {
	result := i.db.WithContext(ctx).Model(&instance_model.Instance{}).
		Where("id = ? AND client_name = ? AND webhook = ? AND connected = true AND jid <> ''",
			instanceID, owner, previous).
		Update("webhook", next)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrInstanceWebhookConflict
	}
	return nil
}

func (i *instanceRepository) UpdateConnected(userId string, status bool, disconnectReason string) error {
	return i.UpdateConnectedContext(context.Background(), userId, status, disconnectReason)
}

func (i *instanceRepository) UpdateConnectedContext(ctx context.Context, userId string, status bool, disconnectReason string) error {
	var reason any = disconnectReason
	if !status && disconnectReason == "Reconnecting" {
		reason = gorm.Expr("CASE WHEN disconnect_reason IN ? THEN disconnect_reason ELSE ? END", qrPairingRejections[:], disconnectReason)
	}
	return i.db.WithContext(ctx).Model(&instance_model.Instance{}).Where("id = ?", userId).
		Updates(map[string]any{"connected": status, "disconnect_reason": reason}).Error
}

func (i *instanceRepository) UpdateQrcode(userId string, qr string) error {
	return i.UpdateQrcodeContext(context.Background(), userId, qr)
}

func (i *instanceRepository) UpdateQrcodeContext(ctx context.Context, userId string, qr string) error {
	query := i.db.WithContext(ctx).Model(&instance_model.Instance{}).Where("id = ?", userId)
	if qr != "" {
		query = query.Where("pending_pairing_jid IS NULL")
	}
	return query.Update("qrcode", qr).Error
}

func (i *instanceRepository) UpdateProxy(userID string, proxy string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return i.withQRInstance(ctx, userID, func(tx *gorm.DB) error {
		var instance instance_model.Instance
		if err := tx.Select("id", "proxy").Where("id = ?", userID).Take(&instance).Error; err != nil {
			return err
		}
		var previous struct{ Required bool }
		if json.Unmarshal([]byte(instance.Proxy), &previous) == nil && previous.Required {
			var replacement map[string]json.RawMessage
			if json.Unmarshal([]byte(proxy), &replacement) != nil || replacement == nil {
				return ErrRequiredProxyRemoval
			}
			replacement["required"] = json.RawMessage("true")
			saved, err := json.Marshal(replacement)
			if err != nil {
				return err
			}
			proxy = string(saved)
		}
		return updateExistingInstance(tx.Model(&instance).Update("proxy", proxy))
	})
}

var ErrRequiredProxyRemoval = errors.New("required proxy cannot be removed")

func (i *instanceRepository) UpdateJid(userId string, jid string) error {
	return i.withQRDeviceAssignment(context.Background(), userId, jid, func(tx *gorm.DB) error {
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND pending_pairing_jid IS NULL", userId).
			Where(qrInstanceWithoutPromotedProof).Update("jid", jid))
	})
}

func (i *instanceRepository) GetInstancesToRestore(clientName string) ([]*instance_model.Instance, error) {
	query := i.db.Where("client_name = ? AND (connected OR pending_pairing_jid IS NOT NULL)", clientName)
	if clientName == "" {
		// Preserve the unscoped legacy startup for already connected
		// instances. A pending companion always belongs to its exact host.
		query = i.db.Where("connected OR (pending_pairing_jid IS NOT NULL AND COALESCE(client_name, '') = '')")
	}
	var instances []*instance_model.Instance
	if err := query.Find(&instances).Error; err != nil {
		return nil, err
	}
	return instances, nil
}

func (i *instanceRepository) GetAll(clientName string) ([]*instance_model.Instance, error) {
	var instances []*instance_model.Instance
	err := i.db.Where("client_name = ?", clientName).Find(&instances).Error
	if err != nil {
		return nil, err
	}

	return instances, nil
}

func (i *instanceRepository) Delete(ctx context.Context, instance *instance_model.Instance, executingHost string, lookup QRUnlinkCredentialLookup) (string, *instance_model.Instance, error) {
	if !instance.AllowsLegacyHost(executingHost) {
		return "", nil, gorm.ErrRecordNotFound
	}
	// Use a separate deterministic command ID for the legacy endpoint. A
	// durable tombstone prevents an old runtime from writing into a reused ID.
	commandID := LegacyQRDeleteOperationID(instance.Id)
	sum := sha256.Sum256([]byte(instance.Name))
	digest := hex.EncodeToString(sum[:])
	command := QRDelete{
		InstanceID: instance.Id, OperationID: commandID, ClientName: executingHost,
		Agent: instance.Name, Fingerprint: digest, Force: true, LookupUnlinkCredential: lookup,
		legacyOwner: &instance.ClientName, legacyJID: instance.Jid,
	}
	return i.DeleteQR(ctx, command, nil)
}

func LegacyQRDeleteOperationID(instanceId string) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("evolution/legacy-delete/"+instanceId)).String()
}

func deleteInstance(tx *gorm.DB, instanceId string) error {
	// Deleta todas as labels associadas à instância
	if err := tx.Where("instance_id = ?", instanceId).Delete(&label_model.Label{}).Error; err != nil {
		return fmt.Errorf("erro ao deletar labels: %v", err)
	}

	// Deleta todas as mensagens associadas à instância
	if err := tx.Where("source = ?", instanceId).Delete(&message_model.Message{}).Error; err != nil {
		return fmt.Errorf("erro ao deletar mensagens: %v", err)
	}

	// Deleta a instância
	if err := tx.Where("id = ?", instanceId).Delete(&instance_model.Instance{}).Error; err != nil {
		return fmt.Errorf("erro ao deletar instância: %v", err)
	}

	return nil
}

func (i *instanceRepository) GetAdvancedSettings(instanceId string) (*instance_model.AdvancedSettings, error) {
	// Valida o formato do UUID
	if _, err := uuid.Parse(instanceId); err != nil {
		return nil, fmt.Errorf("invalid UUID format: %v", err)
	}

	var instance instance_model.Instance
	err := i.db.Select("always_online, reject_call, msg_reject_call, read_messages, ignore_groups, ignore_status").
		Where("id = ?", instanceId).First(&instance).Error
	if err != nil {
		return nil, err
	}

	settings := &instance_model.AdvancedSettings{
		AlwaysOnline:  instance.AlwaysOnline,
		RejectCall:    instance.RejectCall,
		MsgRejectCall: instance.MsgRejectCall,
		ReadMessages:  instance.ReadMessages,
		IgnoreGroups:  instance.IgnoreGroups,
		IgnoreStatus:  instance.IgnoreStatus,
	}

	return settings, nil
}

func (i *instanceRepository) UpdateAdvancedSettings(instanceId string, settings *instance_model.AdvancedSettings) error {
	// Valida o formato do UUID
	if _, err := uuid.Parse(instanceId); err != nil {
		return fmt.Errorf("invalid UUID format: %v", err)
	}

	updates := map[string]interface{}{
		"always_online":   settings.AlwaysOnline,
		"reject_call":     settings.RejectCall,
		"msg_reject_call": settings.MsgRejectCall,
		"read_messages":   settings.ReadMessages,
		"ignore_groups":   settings.IgnoreGroups,
		"ignore_status":   settings.IgnoreStatus,
	}

	err := i.db.Model(&instance_model.Instance{}).Where("id = ?", instanceId).Updates(updates).Error
	if err != nil {
		logger.LogError("Error updating advanced settings in DB: %v", err)
		return err
	}

	return nil
}

func NewInstanceRepository(db *gorm.DB) InstanceRepository {
	return &instanceRepository{
		db: db,
	}
}
