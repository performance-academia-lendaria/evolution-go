package instance_repository

import (
	"context"
	"errors"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ClaimQRUnlink defers the next attempt before any network call. If the
// process stops after claiming, another pass can pick up the same job.
func (i *instanceRepository) ClaimQRUnlink(ctx context.Context, owner string, now time.Time) (*instance_model.QRCommand, error) {
	return i.claimQRUnlink(ctx, owner, now, false)
}

func (i *instanceRepository) ClaimConfirmedQRUnlink(ctx context.Context, owner string, now time.Time) (*instance_model.QRCommand, error) {
	return i.claimQRUnlink(ctx, owner, now, true)
}

func (i *instanceRepository) claimQRUnlink(ctx context.Context, owner string, now time.Time, confirmedOnly bool) (*instance_model.QRCommand, error) {
	var job instance_model.QRCommand
	err := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		due := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("client_name = ? AND unlink_due_at <= ? AND unlink_credential_fingerprint IS NOT NULL AND NOT unlink_reconciliation_required", owner, now)
		if confirmedOnly {
			due = due.Where("unlink_completed_at IS NOT NULL")
		}
		if err := due.Order("unlink_due_at, instance_id").Take(&job).Error; err != nil {
			return err
		}
		return qrUnlinkPending(tx, &job).
			Update("unlink_due_at", now.Add(time.Minute)).Error
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

func qrUnlinkPending(db *gorm.DB, job *instance_model.QRCommand) *gorm.DB {
	return db.Model(&instance_model.QRCommand{}).Where(
		"instance_id = ? AND operation_id = ? AND client_name = ? AND action = 'delete' AND unlink_due_at IS NOT NULL",
		job.InstanceID, job.OperationID, job.ClientName,
	)
}

func (i *instanceRepository) AcknowledgeQRUnlink(ctx context.Context, job *instance_model.QRCommand) error {
	if job.UnlinkJID == nil || job.UnlinkCredentialFingerprint == nil {
		return gorm.ErrRecordNotFound
	}
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx)
	return db.Transaction(func(tx *gorm.DB) error {
		if err := lockQRDevice(tx, *job.UnlinkJID); err != nil {
			return err
		}
		credential := instance_model.QRUnlinkCredential{Fingerprint: *job.UnlinkCredentialFingerprint}
		if job.UnlinkAuthStore != nil {
			credential.AuthStore = *job.UnlinkAuthStore
		}
		var pending instance_model.QRCommand
		if err := qrUnlinkPending(tx, job).Where("unlink_jid = ? AND unlink_credential_fingerprint = ? AND COALESCE(unlink_auth_store, '') = ?",
			*job.UnlinkJID, credential.Fingerprint, credential.AuthStore).Take(&pending).Error; err != nil {
			return err
		}
		return acknowledgeQRDeviceUnlinks(tx, job.ClientName, *job.UnlinkJID, credential).Error
	})
}

func acknowledgeQRDeviceUnlinks(tx *gorm.DB, owner, jid string, credential instance_model.QRUnlinkCredential) *gorm.DB {
	return qrDeviceUnlinks(tx, owner, jid, credential).
		Update("unlink_completed_at", gorm.Expr("COALESCE(unlink_completed_at, CURRENT_TIMESTAMP)"))
}

func qrDeviceUnlinks(db *gorm.DB, owner, jid string, credential instance_model.QRUnlinkCredential) *gorm.DB {
	pending := db.Model(&instance_model.QRCommand{}).
		Where("unlink_jid = ? AND unlink_credential_fingerprint = ? AND unlink_due_at IS NOT NULL AND NOT unlink_reconciliation_required",
			jid, credential.Fingerprint)
	if credential.AuthStore == "" {
		return pending.Where("client_name = ? AND unlink_auth_store IS NULL", owner)
	}
	return pending.Where("(unlink_auth_store = ? OR (client_name = ? AND unlink_auth_store IS NULL))", credential.AuthStore, owner)
}

func retainQRLogoutCleanup(tx *gorm.DB, instanceID, owner, jid string, credential instance_model.QRUnlinkCredential, requireReceipt bool) (*uuid.UUID, error) {
	if credential.Fingerprint == "" {
		return nil, nil
	}
	acknowledged := acknowledgeQRDeviceUnlinks(tx, owner, jid, credential)
	if acknowledged.Error != nil || (acknowledged.RowsAffected != 0 && !requireReceipt) {
		return nil, acknowledged.Error
	}
	now := time.Now().UTC()
	operationID := uuid.New()
	// The device is already revoked remotely. Keep the instance and queue
	// only the local deletion, using the same receipt as a confirmed unlink.
	receipt := instance_model.QRCommand{
		InstanceID: instanceID, OperationID: operationID.String(), ClientName: owner,
		Action: "delete", Outcome: QRKept, Fingerprint: credential.Fingerprint,
		UnlinkJID: &jid, UnlinkCredentialFingerprint: &credential.Fingerprint,
		UnlinkDueAt: &now, UnlinkCompletedAt: &now,
	}
	if credential.AuthStore != "" {
		receipt.UnlinkAuthStore = &credential.AuthStore
	}
	if err := tx.Create(&receipt).Error; err != nil {
		return nil, err
	}
	return &operationID, nil
}

func (i *instanceRepository) CompleteQRUnlink(ctx context.Context, job *instance_model.QRCommand) error {
	pending := qrUnlinkPending(i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx), job).
		Where("unlink_credential_fingerprint = ?", job.UnlinkCredentialFingerprint)
	return completeQRUnlinks(pending)
}

func (i *instanceRepository) CompleteQRLogoutCleanup(ctx context.Context, owner, jid string, credential instance_model.QRUnlinkCredential) error {
	pending := qrDeviceUnlinks(i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx), owner, jid, credential)
	return completeQRUnlinks(pending)
}

func completeQRUnlinks(pending *gorm.DB) error {
	return pending.Where("unlink_completed_at IS NOT NULL").
		Updates(map[string]any{"unlink_due_at": nil, "unlink_jid": nil, "unlink_proxy": nil, "unlink_credential_fingerprint": nil, "unlink_auth_store": nil}).Error
}

func (i *instanceRepository) IsQRDeviceAssigned(ctx context.Context, jid string) (bool, error) {
	var assigned bool
	err := i.db.WithContext(ctx).Raw("SELECT EXISTS (SELECT 1 FROM instances WHERE jid = ? OR pending_pairing_jid = ?)", jid, jid).Scan(&assigned).Error
	return assigned, err
}

var ErrQRDeviceUnlinkPending = errors.New("companion device unlink pending")

func lockQRDevice(tx *gorm.DB, jid string) error {
	return lockQRScope(tx, jid, 7808121, false)
}

func (i *instanceRepository) withQRDeviceAssignment(ctx context.Context, id, jid string, assign func(*gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return i.withQRDeviceAssignmentContext(ctx, id, jid, false, assign)
}

func (i *instanceRepository) withQRDeviceAssignmentContext(ctx context.Context, id, jid string, shared bool, assign func(*gorm.DB) error) error {
	return i.withQRInstanceLock(ctx, id, shared, func(tx *gorm.DB) error {
		if jid != "" {
			if err := lockQRScope(tx, jid, 7808121, shared); err != nil {
				return err
			}
			var pending bool
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM qr_instance_commands
				WHERE unlink_jid = ? AND unlink_due_at IS NOT NULL AND NOT unlink_reconciliation_required)`, jid).
				Scan(&pending).Error; err != nil {
				return err
			}
			if pending {
				return ErrQRDeviceUnlinkPending
			}
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM instances WHERE id <> ?
				AND (pending_pairing_jid = ? OR (jid = ? AND NOT (`+qrInstanceWithoutPromotedProof+`))))`, id, jid, jid).
				Scan(&pending).Error; err != nil {
				return err
			}
			if pending {
				return ErrQRCommandConflict
			}
		}
		return assign(tx)
	})
}
